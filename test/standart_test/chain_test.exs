defmodule SuperWorker.Supervisor.ChainTest do
  use ExUnit.Case, async: false

  require Logger
  alias SuperWorker.Supervisor, as: Sup
  alias SuperWorker.Supervisor.{Chain, Db}

  doctest Chain

  @moduletag :capture_log

  setup do
    # Use a unique supervisor ID per test to avoid state pollution
    sup_id = :"sup_chain_#{System.unique_integer([:positive])}"
    {:ok, _} = Sup.start_with_config(link: false, id: sup_id, num_partitions: 1)

    on_exit(fn ->
      if Sup.running?(sup_id) do
        Sup.stop(sup_id)
      end
    end)

    %{sup_id: sup_id}
  end

  @tag :chain_add_workers
  test "add workers to chain", %{sup_id: sup_id} do
    id = make_ref()
    {:ok, _} = Sup.add_chain(sup_id, id: id, restart_strategy: :one_for_one)

    for index <- 1..3 do
      {:ok, _} = Sup.add_chain_worker(sup_id, id, {MyTest, :loop, [index]}, id: index)
    end

    assert {:ok, 3} = Sup.count_workers_in_chain(sup_id, id)
  end

  @tag :chain_remove_worker
  test "remove worker in chain", %{sup_id: sup_id} do
    chain_id = make_ref()
    worker_id = 1
    {:ok, _} = Sup.add_chain(sup_id, id: chain_id, restart_strategy: :one_for_one)

    {:ok, _} =
      Sup.add_chain_worker(sup_id, chain_id, {MyTest, :loop, [worker_id]}, id: worker_id)

    {:ok, pid} = Sup.get_pid_chain_worker(sup_id, chain_id, worker_id)
    assert is_pid(pid)

    Sup.remove_chain_worker(sup_id, chain_id, worker_id)

    assert {:error, _} = Sup.get_pid_chain_worker(sup_id, chain_id, worker_id)
  end

  @tag :remove_chain
  test "remove chain", %{sup_id: sup_id} do
    chain_id = make_ref()
    worker_id = 1
    {:ok, _} = Sup.add_chain(sup_id, id: chain_id, restart_strategy: :one_for_one)

    {:ok, _} =
      Sup.add_chain_worker(sup_id, chain_id, {MyTest, :loop, [worker_id]}, id: worker_id)

    assert {:ok, 1} = Sup.count_workers_in_chain(sup_id, chain_id)

    Sup.remove_chain(sup_id, chain_id)

    assert {:error, _} = Sup.get_pid_chain_worker(sup_id, chain_id, worker_id)
  end

  @tag :chain_add_workers_2
  test "add workers to multiple chains", %{sup_id: sup_id} do
    ref = make_ref()
    num_chains = 5
    num_workers = 5

    for index <- 1..num_chains do
      chain_id = {ref, index}
      {:ok, _} = Sup.add_chain(sup_id, id: chain_id, restart_strategy: :one_for_one)

      for worker_index <- 1..num_workers do
        {:ok, _} =
          Sup.add_chain_worker(sup_id, chain_id, {MyTest, :loop, [worker_index]},
            id: worker_index
          )
      end
    end

    for index <- 1..num_chains do
      chain_id = {ref, index}
      assert {:ok, ^num_workers} = Sup.count_workers_in_chain(sup_id, chain_id)
    end
  end

  @tag :chain_add_workers_parallel
  test "add workers to chain parallel", %{sup_id: sup_id} do
    num_chains = 3
    num_workers = 20
    me = self()
    ref = make_ref()

    f = fn index ->
      chain_id = {ref, index}
      {:ok, _} = Sup.add_chain(sup_id, id: chain_id, restart_strategy: :one_for_one)

      for worker_index <- 1..num_workers do
        {:ok, _} =
          Sup.add_chain_worker(sup_id, chain_id, {MyTest, :loop, [worker_index]},
            id: worker_index
          )
      end

      send(me, {:ok, index})
    end

    for index <- 1..num_chains do
      spawn(fn -> f.(index) end)
    end

    for index <- 1..num_chains do
      assert_receive {:ok, ^index}, 10_000
    end

    for index <- 1..num_chains do
      chain_id = {ref, index}
      assert {:ok, ^num_workers} = Sup.count_workers_in_chain(sup_id, chain_id)
    end
  end

  @tag :chain_send_data
  test "send data to chain", %{sup_id: sup_id} do
    chain_id = make_ref()
    parent = self()

    fun = fn result ->
      send(parent, {:processed, result})
    end

    {:ok, _} =
      Sup.add_chain(sup_id,
        id: chain_id,
        restart_strategy: :one_for_one,
        finished_callback: {:fun, fun}
      )

    {:ok, _} = Sup.add_chain_worker(sup_id, chain_id, {MyTest, :task, [10]}, id: 1)

    Logger.debug("send data to chain: #{inspect(chain_id)}")
    {:ok, _} = Sup.send_to_chain(sup_id, chain_id, 3)

    assert_receive {:processed, result}, 5_000
    assert is_integer(result)
  end

  @tag :chain_send_data_multi_worker
  test "send data to chain with multiple workers", %{sup_id: sup_id} do
    chain_id = make_ref()
    parent = self()
    num_workers = 5

    fun = fn result ->
      send(parent, {:processed, result})
    end

    {:ok, _} =
      Sup.add_chain(sup_id,
        id: chain_id,
        restart_strategy: :one_for_one,
        finished_callback: {:fun, fun}
      )

    for i <- 1..num_workers do
      {:ok, _} = Sup.add_chain_worker(sup_id, chain_id, {MyTest, :task, [5]}, id: i)
    end

    Logger.debug("send data to chain: #{inspect(chain_id)}")
    {:ok, _} = Sup.send_to_chain(sup_id, chain_id, 3)

    assert_receive {:processed, result}, 5_000
    assert is_integer(result)
  end

  @tag :chain_result_protocol
  test "worker returning plain data passes it through the chain", %{sup_id: sup_id} do
    chain_id = make_ref()
    parent = self()

    {:ok, _} =
      Sup.add_chain(sup_id,
        id: chain_id,
        finished_callback: {:fun, fn data -> send(parent, {:finished, data}) end}
      )

    # Default branch forwards the raw return value to the next worker.
    {:ok, _} = Sup.add_chain_worker(sup_id, chain_id, fn _data -> :first_output end, id: 1)
    {:ok, _} = Sup.add_chain_worker(sup_id, chain_id, fn data -> {:next, data} end, id: 2)

    {:ok, _} = Sup.send_to_chain(sup_id, chain_id, :input)

    # The default branch wraps plain data as {msg_id, data}; the next worker
    # forwards it via {:next, ...}, so the callback receives the wrapped pair.
    assert_receive {:finished, {msg_id, :first_output}}, 5_000
    assert is_integer(msg_id)
  end

  test "plain return acknowledgments drain the queue without restarting workers", %{
    sup_id: sup_id
  } do
    chain_id = make_ref()
    parent = self()

    {:ok, _} =
      Sup.add_chain(sup_id,
        id: chain_id,
        queue_length: 1,
        finished_callback: {:fun, fn data -> send(parent, {:finished, data}) end}
      )

    {:ok, _} = Sup.add_chain_worker(sup_id, chain_id, fn data -> data end, id: 1)
    {:ok, _} = Sup.add_chain_worker(sup_id, chain_id, fn data -> {:next, data} end, id: 2)
    {:ok, upstream} = Sup.get_pid_chain_worker(sup_id, chain_id, 1)
    monitor = Process.monitor(upstream)

    for input <- 1..5 do
      assert {:ok, _} = Sup.send_to_chain(sup_id, chain_id, input)
      assert_receive {:finished, {^input, ^input}}, 1_000
    end

    refute_receive {:DOWN, ^monitor, :process, ^upstream, _}, 100
    assert {:ok, ^upstream} = Sup.get_pid_chain_worker(sup_id, chain_id, 1)
    Process.demonitor(monitor, [:flush])
  end

  @tag :chain_result_protocol_drop
  test "worker returning {:drop, reason} stops forwarding", %{sup_id: sup_id} do
    chain_id = make_ref()
    parent = self()

    {:ok, _} =
      Sup.add_chain(sup_id,
        id: chain_id,
        finished_callback: {:fun, fn data -> send(parent, {:finished, data}) end}
      )

    {:ok, _} = Sup.add_chain_worker(sup_id, chain_id, fn _data -> {:drop, :filtered} end, id: 1)

    {:ok, _} = Sup.send_to_chain(sup_id, chain_id, :input)

    refute_receive {:finished, _}, 500
  end

  @tag :chain_result_protocol_error
  test "worker returning {:error, reason} stops forwarding but keeps worker alive", %{
    sup_id: sup_id
  } do
    chain_id = make_ref()
    parent = self()

    {:ok, _} =
      Sup.add_chain(sup_id,
        id: chain_id,
        finished_callback: {:fun, fn data -> send(parent, {:finished, data}) end}
      )

    {:ok, _} =
      Sup.add_chain_worker(sup_id, chain_id, fn _data -> {:error, :bad_data} end, id: 1)

    {:ok, pid1} = Sup.get_pid_chain_worker(sup_id, chain_id, 1)

    {:ok, _} = Sup.send_to_chain(sup_id, chain_id, :input)
    refute_receive {:finished, _}, 500

    # Worker survived the error result.
    Process.sleep(50)
    assert {:ok, ^pid1} = Sup.get_pid_chain_worker(sup_id, chain_id, 1)
  end

  @tag :chain_mfa_callback
  test "mfa finished_callback receives final data", %{sup_id: sup_id} do
    chain_id = make_ref()
    parent = self()

    {:ok, _} =
      Sup.add_chain(sup_id,
        id: chain_id,
        finished_callback: {__MODULE__, :capture_callback, [parent]}
      )

    {:ok, _} = Sup.add_chain_worker(sup_id, chain_id, {MyTest, :task, [1]}, id: 1)

    {:ok, _} = Sup.send_to_chain(sup_id, chain_id, 7)

    assert_receive {:mfa_finished, _data}, 5_000
  end

  @doc "MFA callback target used by chain tests."
  def capture_callback(data, parent) do
    send(parent, {:mfa_finished, data})
    :ok
  end

  @tag :chain_unknown_message
  test "chain worker ignores unknown messages", %{sup_id: sup_id} do
    chain_id = make_ref()

    {:ok, _} = Sup.add_chain(sup_id, id: chain_id)
    {:ok, _} = Sup.add_chain_worker(sup_id, chain_id, {MyTest, :task, [1]}, id: 1)

    {:ok, pid} = Sup.get_pid_chain_worker(sup_id, chain_id, 1)
    send(pid, :some_unexpected_message)
    Process.sleep(50)

    assert Process.alive?(pid)
    assert {:ok, ^pid} = Sup.get_pid_chain_worker(sup_id, chain_id, 1)
  end

  @tag :chain_restart_on_crash
  test "one_for_one: killed chain worker is restarted", %{sup_id: sup_id} do
    chain_id = make_ref()
    parent = self()

    {:ok, _} =
      Sup.add_chain(sup_id,
        id: chain_id,
        restart_strategy: :one_for_one,
        finished_callback: {:fun, fn data -> send(parent, {:finished, data}) end}
      )

    {:ok, _} =
      Sup.add_chain_worker(sup_id, chain_id, fn data -> {:next, data} end, id: 1)

    {:ok, pid} = Sup.get_pid_chain_worker(sup_id, chain_id, 1)

    # Ask the chain worker to terminate; the supervisor sees an abnormal
    # exit (:restart is reserved for internal restart cycles) and restarts it.
    send(pid, {:kill, :simulated_crash})

    wait_until(fn ->
      match?({:ok, p} when p != pid, Sup.get_pid_chain_worker(sup_id, chain_id, 1))
    end)

    # The restarted worker still processes data.
    {:ok, _} = Sup.send_to_chain(sup_id, chain_id, :fine)
    assert_receive {:finished, :fine}, 5_000
  end

  @tag :chain_restart_worker_missing
  test "restart missing chain worker returns error", %{sup_id: sup_id} do
    chain_id = make_ref()
    {:ok, _} = Sup.add_chain(sup_id, id: chain_id)

    table = :sys.get_state(sup_id).supervisor.table
    {:ok, chain} = Db.get_chain(table, chain_id)

    assert {:error, :worker_not_found} = Chain.restart_worker(chain, :missing)
    assert {:error, :worker_not_found} = Chain.kill_worker(chain, :missing)
    assert false == Chain.worker_exists?(chain, :missing)
  end

  @tag :chain_restart_worker
  test "restart existing chain worker respawns it", %{sup_id: sup_id} do
    chain_id = make_ref()
    {:ok, _} = Sup.add_chain(sup_id, id: chain_id)
    {:ok, _} = Sup.add_chain_worker(sup_id, chain_id, fn data -> {:next, data} end, id: 1)

    table = :sys.get_state(sup_id).supervisor.table
    {:ok, chain} = Db.get_chain(table, chain_id)

    assert true == Chain.worker_exists?(chain, 1)
    {:ok, old_pid} = Sup.get_pid_chain_worker(sup_id, chain_id, 1)

    assert {:ok, _chain} = Chain.restart_worker(chain, 1)

    wait_until(fn ->
      match?({:ok, pid} when pid != old_pid, Sup.get_pid_chain_worker(sup_id, chain_id, 1))
    end)
  end

  @tag :chain_check_options_invalid
  test "check_options rejects invalid restart strategy, send type and callback" do
    assert {:error, {:invalid_options, {:invalid_restart_strategy, :bogus}}} =
             Chain.check_options(id: :c1, restart_strategy: :bogus)

    assert {:error, {:invalid_options, {:invalid_send_type, :smoke_signals}}} =
             Chain.check_options(id: :c1, send_type: :smoke_signals)

    assert {:error, {:invalid_options, {:invalid_callback, :not_a_callback}}} =
             Chain.check_options(id: :c1, finished_callback: :not_a_callback)

    assert {:error, {:invalid_options, {:invalid_queue_length, 0}}} =
             Chain.check_options(id: :c1, queue_length: 0)
  end

  @tag :chain_queue_full
  test "a full chain queue waits for downstream confirmation before forwarding", %{
    sup_id: sup_id
  } do
    chain_id = make_ref()
    parent = self()

    {:ok, _} =
      Sup.add_chain(sup_id,
        id: chain_id,
        queue_length: 1,
        finished_callback: {:fun, fn data -> send(parent, {:finished, data}) end}
      )

    # Worker 3 is slow, so worker 2's one-slot queue fills up and it has to
    # wait in loop_send/3 for the downstream {:processed, ...} confirmation.
    {:ok, _} = Sup.add_chain_worker(sup_id, chain_id, {MyTest, :task, []}, id: 1)
    {:ok, _} = Sup.add_chain_worker(sup_id, chain_id, {MyTest, :task, []}, id: 2)
    {:ok, _} = Sup.add_chain_worker(sup_id, chain_id, {MyTest, :task, [50]}, id: 3)

    for _ <- 1..5, do: Sup.send_to_chain(sup_id, chain_id, 1)

    # An unknown message while queue-blocked is logged and skipped.
    {:ok, w2} = Sup.get_pid_chain_worker(sup_id, chain_id, 2)
    send(w2, :garbage)

    assert_receive {:finished, _}, 10_000
    assert_receive {:finished, _}, 10_000
    assert_receive {:finished, _}, 10_000
    assert_receive {:finished, _}, 10_000
    assert_receive {:finished, _}, 10_000
  end

  @tag :chain_queue_full_kill
  test "a queue-blocked chain worker can be killed and comes back", %{sup_id: sup_id} do
    chain_id = make_ref()
    parent = self()

    {:ok, _} =
      Sup.add_chain(sup_id,
        id: chain_id,
        queue_length: 1,
        finished_callback: {:fun, fn data -> send(parent, {:finished, data}) end}
      )

    {:ok, _} = Sup.add_chain_worker(sup_id, chain_id, {MyTest, :task, []}, id: 1)
    {:ok, _} = Sup.add_chain_worker(sup_id, chain_id, {MyTest, :task, []}, id: 2)
    {:ok, _} = Sup.add_chain_worker(sup_id, chain_id, {MyTest, :task, [300]}, id: 3)

    for _ <- 1..3, do: Sup.send_to_chain(sup_id, chain_id, 1)

    # Worker 2 is blocked in loop_send waiting for the slow worker 3.
    Process.sleep(50)
    {:ok, w2} = Sup.get_pid_chain_worker(sup_id, chain_id, 2)
    send(w2, {:kill, :killed_while_queue_blocked})

    wait_until(fn ->
      match?({:ok, pid} when pid != w2, Sup.get_pid_chain_worker(sup_id, chain_id, 2))
    end)

    # The restarted worker still processes data.
    assert {:ok, _} = Sup.send_to_chain(sup_id, chain_id, 1)
    assert_receive {:finished, _}, 10_000
  end

  @tag :chain_queue_full_stop
  test "a stop message while queue-blocked exits the worker with :queue_full", %{sup_id: sup_id} do
    chain_id = make_ref()
    parent = self()

    {:ok, _} =
      Sup.add_chain(sup_id,
        id: chain_id,
        queue_length: 1,
        finished_callback: {:fun, fn data -> send(parent, {:finished, data}) end}
      )

    {:ok, _} = Sup.add_chain_worker(sup_id, chain_id, {MyTest, :task, []}, id: 1)
    {:ok, _} = Sup.add_chain_worker(sup_id, chain_id, {MyTest, :task, []}, id: 2)
    {:ok, _} = Sup.add_chain_worker(sup_id, chain_id, {MyTest, :task, [300]}, id: 3)

    for _ <- 1..3, do: Sup.send_to_chain(sup_id, chain_id, 1)

    Process.sleep(50)
    {:ok, w2} = Sup.get_pid_chain_worker(sup_id, chain_id, 2)

    # Wait until the worker is actually queue-blocked in loop_send/4
    # (a fixed sleep races under full-suite load: a stop consumed by the
    # normal loop exits :normal instead of :queue_full).
    wait_until(
      fn ->
        match?(
          {:current_function, {SuperWorker.Supervisor.Chain, :loop_send, _}},
          Process.info(w2, :current_function)
        )
      end,
      250
    )

    send(w2, {:stop, chain_id})

    wait_until(
      fn ->
        match?({:ok, pid} when pid != w2, Sup.get_pid_chain_worker(sup_id, chain_id, 2))
      end,
      250
    )

    assert {:ok, _} = Sup.send_to_chain(sup_id, chain_id, 1)
    assert_receive {:finished, _}, 10_000
  end

  @tag :chain_restart_all_on_crash
  test "one_for_all: killing one chain worker restarts all of them", %{sup_id: sup_id} do
    chain_id = make_ref()

    {:ok, _} = Sup.add_chain(sup_id, id: chain_id, restart_strategy: :one_for_all)
    {:ok, _} = Sup.add_chain_worker(sup_id, chain_id, fn data -> {:next, data} end, id: 1)
    {:ok, _} = Sup.add_chain_worker(sup_id, chain_id, fn data -> {:next, data} end, id: 2)

    {:ok, old_pid1} = Sup.get_pid_chain_worker(sup_id, chain_id, 1)
    {:ok, old_pid2} = Sup.get_pid_chain_worker(sup_id, chain_id, 2)

    send(old_pid1, {:kill, :simulated_crash})

    wait_until(fn ->
      match?({:ok, p1} when p1 != old_pid1, Sup.get_pid_chain_worker(sup_id, chain_id, 1)) and
        match?({:ok, p2} when p2 != old_pid2, Sup.get_pid_chain_worker(sup_id, chain_id, 2))
    end)
  end

  @tag :chain_multi_workers_per_node
  test "adding a chain node with num_workers > 1 spawns several workers" do
    table = Db.init(:"chain_unit_#{System.unique_integer([:positive])}")

    chain = %Chain{id: :chain_multi, table: table}

    worker = %SuperWorker.Supervisor.Worker{
      id: :multi,
      fun: {:fun, fn _data -> {:next, :ok} end},
      type: :chain,
      num_workers: 3
    }

    assert {:ok, chain} = Chain.add_worker(chain, worker)
    assert {:ok, workers} = Chain.get_all_workers(chain)
    assert length(workers) == 3

    assert Enum.all?(workers, &(&1.parent == :chain_multi))

    # All replicas of one node share a single order slot.
    assert Enum.count(Enum.uniq(Enum.map(workers, & &1.order))) == 1
    # The routing row holds every replica of the node.
    assert {:ok, replicas} = Db.get_chain_order(table, :chain_multi, hd(workers).order)
    assert length(replicas) == 3
  end

  @tag :chain_queue_full_timeout
  test "a chain worker stuck on a full queue gives up after the loop_send timeout", %{
    sup_id: sup_id
  } do
    chain_id = make_ref()
    parent = self()

    {:ok, _} =
      Sup.add_chain(sup_id,
        id: chain_id,
        queue_length: 1,
        finished_callback: {:fun, fn data -> send(parent, {:finished, data}) end}
      )

    {:ok, _} = Sup.add_chain_worker(sup_id, chain_id, {MyTest, :task, []}, id: 1)
    {:ok, _} = Sup.add_chain_worker(sup_id, chain_id, {MyTest, :task, []}, id: 2)
    {:ok, _} = Sup.add_chain_worker(sup_id, chain_id, {MyTest, :task, [6_000]}, id: 3)

    for _ <- 1..2, do: Sup.send_to_chain(sup_id, chain_id, 1)

    # Worker 2 blocks in loop_send (queue full) and times out after 5s,
    # exiting with :queue_full; the supervisor respawns it.
    {:ok, w2} = Sup.get_pid_chain_worker(sup_id, chain_id, 2)

    wait_until(
      fn ->
        match?({:ok, pid} when pid != w2, Sup.get_pid_chain_worker(sup_id, chain_id, 2))
      end,
      400
    )

    assert {:ok, _} = Sup.send_to_chain(sup_id, chain_id, 1)
    # Worker 3 may still be draining its 6s-task backlog from before the restart.
    assert_receive {:finished, _}, 20_000
  end

  describe "restart intensity parity" do
    test "chain worker stops restarting after the ceiling, other nodes unaffected", %{
      sup_id: sup_id
    } do
      chain_id = make_ref()
      {:ok, _} = Sup.add_chain(sup_id, id: chain_id, restart_strategy: :one_for_one)

      {:ok, _} =
        Sup.add_chain_worker(sup_id, chain_id, fn data -> {:next, data} end,
          id: :n1,
          restart_strategy: :permanent,
          max_restarts: 2,
          max_seconds: 10
        )

      {:ok, _} =
        Sup.add_chain_worker(sup_id, chain_id, fn data -> {:next, data} end,
          id: :n2,
          restart_strategy: :permanent
        )

      {:ok, n2_pid} = Sup.get_pid_chain_worker(sup_id, chain_id, :n2)

      # Two restarts are allowed; the third crash exhausts the budget.
      for _ <- 1..2 do
        {:ok, pid} = Sup.get_pid_chain_worker(sup_id, chain_id, :n1)
        send(pid, {:kill, :boom})

        wait_until(
          fn ->
            match?({:ok, p} when p != pid, Sup.get_pid_chain_worker(sup_id, chain_id, :n1))
          end,
          100
        )
      end

      {:ok, pid3} = Sup.get_pid_chain_worker(sup_id, chain_id, :n1)
      send(pid3, {:kill, :boom})

      wait_until(
        fn -> match?({:error, _}, Sup.get_pid_chain_worker(sup_id, chain_id, :n1)) end,
        100
      )

      Process.sleep(200)
      assert {:error, _} = Sup.get_pid_chain_worker(sup_id, chain_id, :n1)
      assert {:ok, ^n2_pid} = Sup.get_pid_chain_worker(sup_id, chain_id, :n2)
    end

    test "chain auto_restart_time resumes after the ceiling", %{sup_id: sup_id} do
      chain_id = make_ref()
      {:ok, _} = Sup.add_chain(sup_id, id: chain_id, restart_strategy: :one_for_one)

      {:ok, _} =
        Sup.add_chain_worker(sup_id, chain_id, fn data -> {:next, data} end,
          id: :n1,
          restart_strategy: :permanent,
          max_restarts: 1,
          max_seconds: 10,
          auto_restart_time: 150
        )

      {:ok, pid} = Sup.get_pid_chain_worker(sup_id, chain_id, :n1)
      send(pid, {:kill, :boom})

      wait_until(
        fn -> match?({:ok, p} when p != pid, Sup.get_pid_chain_worker(sup_id, chain_id, :n1)) end,
        100
      )

      {:ok, pid2} = Sup.get_pid_chain_worker(sup_id, chain_id, :n1)
      send(pid2, {:kill, :boom})

      wait_until(
        fn -> match?({:error, _}, Sup.get_pid_chain_worker(sup_id, chain_id, :n1)) end,
        100
      )

      # Cooldown resumes restarts with a fresh pid.
      wait_until(
        fn ->
          match?({:ok, p} when p != pid2, Sup.get_pid_chain_worker(sup_id, chain_id, :n1))
        end,
        150
      )
    end

    test "chain one_for_all respects per-worker budgets", %{sup_id: sup_id} do
      chain_id = make_ref()
      {:ok, _} = Sup.add_chain(sup_id, id: chain_id, restart_strategy: :one_for_all)

      {:ok, _} =
        Sup.add_chain_worker(sup_id, chain_id, fn data -> {:next, data} end,
          id: :bad,
          restart_strategy: :permanent,
          max_restarts: 1,
          max_seconds: 10
        )

      {:ok, _} =
        Sup.add_chain_worker(sup_id, chain_id, fn data -> {:next, data} end,
          id: :good,
          restart_strategy: :permanent
        )

      {:ok, pid} = Sup.get_pid_chain_worker(sup_id, chain_id, :bad)
      send(pid, {:kill, :boom})

      wait_until(
        fn ->
          match?({:ok, p} when p != pid, Sup.get_pid_chain_worker(sup_id, chain_id, :bad))
        end,
        100
      )

      {:ok, pid2} = Sup.get_pid_chain_worker(sup_id, chain_id, :bad)
      send(pid2, {:kill, :boom})

      wait_until(
        fn -> match?({:error, _}, Sup.get_pid_chain_worker(sup_id, chain_id, :bad)) end,
        100
      )

      assert {:ok, _good} = Sup.get_pid_chain_worker(sup_id, chain_id, :good)
    end

    test "chain crash and restart emit telemetry events", %{sup_id: sup_id} do
      test_pid = self()
      handler_id = "chain-events-#{System.unique_integer([:positive])}"

      :telemetry.attach_many(
        handler_id,
        [
          [:super_worker, :supervisor, :worker_crashed],
          [:super_worker, :supervisor, :worker_restarted]
        ],
        fn event, _meas, meta, _cfg -> send(test_pid, {:telemetry_event, event, meta}) end,
        %{}
      )

      on_exit(fn -> :telemetry.detach(handler_id) end)

      chain_id = make_ref()
      {:ok, _} = Sup.add_chain(sup_id, id: chain_id, restart_strategy: :one_for_one)

      {:ok, _} =
        Sup.add_chain_worker(sup_id, chain_id, fn data -> {:next, data} end, id: :ev1)

      {:ok, pid} = Sup.get_pid_chain_worker(sup_id, chain_id, :ev1)
      send(pid, {:kill, :boom})

      assert_receive {:telemetry_event, [:super_worker, :supervisor, :worker_crashed], meta},
                     2_000

      assert meta.worker_id == :ev1
      assert_receive {:telemetry_event, [:super_worker, :supervisor, :worker_restarted], _}, 2_000
    end
  end

  describe "graceful shutdown and removal" do
    test "graceful chain removal kills workers and cleans routing", %{sup_id: sup_id} do
      chain_id = make_ref()
      parent = self()

      {:ok, _} =
        Sup.add_chain(sup_id,
          id: chain_id,
          restart_strategy: :one_for_one,
          finished_callback: {:fun, fn data -> send(parent, {:finished, data}) end}
        )

      {:ok, _} = Sup.add_chain_worker(sup_id, chain_id, fn data -> {:next, data} end, id: :n1)
      {:ok, _} = Sup.add_chain_worker(sup_id, chain_id, fn data -> {:next, data} end, id: :n2)
      {:ok, pid1} = Sup.get_pid_chain_worker(sup_id, chain_id, :n1)
      {:ok, pid2} = Sup.get_pid_chain_worker(sup_id, chain_id, :n2)

      assert :ok = Sup.remove_chain(sup_id, chain_id, shutdown: :graceful, grace: 500)
      wait_until(fn -> not Process.alive?(pid1) and not Process.alive?(pid2) end, 100)
      assert {:error, _} = Sup.get_pid_chain_worker(sup_id, chain_id, :n1)
      assert {:error, _} = Sup.count_workers_in_chain(sup_id, chain_id)
    end

    test "graceful removal of a blocked chain worker does not hang the caller", %{
      sup_id: sup_id
    } do
      chain_id = make_ref()
      {:ok, _} = Sup.add_chain(sup_id, id: chain_id, restart_strategy: :one_for_one)

      blocking = fn _data ->
        Process.sleep(60_000)
        {:next, :never}
      end

      {:ok, _} = Sup.add_chain_worker(sup_id, chain_id, blocking, id: :blocker)
      {:ok, _} = Sup.add_chain_worker(sup_id, chain_id, fn data -> {:next, data} end, id: :n2)
      {:ok, pid} = Sup.get_pid_chain_worker(sup_id, chain_id, :blocker)

      {:ok, _} = Sup.send_to_chain(sup_id, chain_id, :x)
      Process.sleep(100)

      started = System.monotonic_time(:millisecond)

      assert :ok =
               Sup.remove_chain_worker(sup_id, chain_id, :blocker,
                 shutdown: :graceful,
                 grace: 150
               )

      assert System.monotonic_time(:millisecond) - started < 3_000
      wait_until(fn -> not Process.alive?(pid) end, 100)
      assert {:error, _} = Sup.get_pid_chain_worker(sup_id, chain_id, :blocker)
      assert {:ok, _n2} = Sup.get_pid_chain_worker(sup_id, chain_id, :n2)
    end
  end

  describe "bulk add, node scaling and replacement" do
    test "bulk add reports per-worker outcomes", %{sup_id: sup_id} do
      chain_id = make_ref()
      {:ok, _} = Sup.add_chain(sup_id, id: chain_id, restart_strategy: :one_for_one)
      identity = fn data -> {:next, data} end
      {:ok, _} = Sup.add_chain_worker(sup_id, chain_id, identity, id: :n1)

      assert {:ok, outcomes} =
               Sup.add_chain_workers(sup_id, chain_id, [
                 {identity, [id: :n2]},
                 {identity, [id: :n1]},
                 {identity, [id: :n3]}
               ])

      assert outcomes == [
               {:n2, {:ok, :n2}},
               {:n1, {:error, :worker_already_exists}},
               {:n3, {:ok, :n3}}
             ]

      assert {:ok, 3} = Sup.count_workers_in_chain(sup_id, chain_id)
    end

    test "chain node scale up/down preserves order, routing and forwarding", %{
      sup_id: sup_id
    } do
      test_pid = self()
      handler_id = "scale-#{System.unique_integer([:positive])}"

      :telemetry.attach_many(
        handler_id,
        [
          [:super_worker, :supervisor, :chain_scaled],
          [:super_worker, :supervisor, :worker_replaced]
        ],
        fn event, _m, meta, _c -> send(test_pid, {:telemetry_event, event, meta}) end,
        %{}
      )

      on_exit(fn -> :telemetry.detach(handler_id) end)

      chain_id = make_ref()
      parent = self()

      {:ok, _} =
        Sup.add_chain(sup_id,
          id: chain_id,
          restart_strategy: :one_for_one,
          finished_callback: {:fun, fn data -> send(parent, {:finished, data}) end}
        )

      identity = fn data -> {:next, data} end
      {:ok, _} = Sup.add_chain_worker(sup_id, chain_id, identity, id: :n1)
      {:ok, _} = Sup.add_chain_worker(sup_id, chain_id, identity, id: :n2)
      {:ok, n1_pid} = Sup.get_pid_chain_worker(sup_id, chain_id, :n1)
      {:ok, n2_pid} = Sup.get_pid_chain_worker(sup_id, chain_id, :n2)

      assert {:ok, 3} = Sup.scale_chain_worker(sup_id, chain_id, :n1, 3)
      assert {:ok, 4} = Sup.count_workers_in_chain(sup_id, chain_id)
      assert {:ok, _r2} = Sup.get_pid_chain_worker(sup_id, chain_id, {:multi_workers, :n1, 2})
      assert {:ok, _r3} = Sup.get_pid_chain_worker(sup_id, chain_id, {:multi_workers, :n1, 3})
      assert {:ok, ^n2_pid} = Sup.get_pid_chain_worker(sup_id, chain_id, :n2)
      assert_receive {:telemetry_event, [:super_worker, :supervisor, :chain_scaled], _}, 1_000

      {:ok, _} = Sup.send_to_chain(sup_id, chain_id, :hello)
      assert_receive {:finished, :hello}, 2_000

      assert {:ok, 1} = Sup.scale_chain_worker(sup_id, chain_id, :n1, 1)
      assert {:ok, 2} = Sup.count_workers_in_chain(sup_id, chain_id)
      assert {:ok, ^n1_pid} = Sup.get_pid_chain_worker(sup_id, chain_id, :n1)
      assert {:error, _} = Sup.get_pid_chain_worker(sup_id, chain_id, {:multi_workers, :n1, 3})
      assert {:ok, ^n2_pid} = Sup.get_pid_chain_worker(sup_id, chain_id, :n2)

      {:ok, _} = Sup.send_to_chain(sup_id, chain_id, :again)
      assert_receive {:finished, :again}, 2_000
    end

    test "scaling a missing chain node fails and leaves the chain unchanged", %{
      sup_id: sup_id
    } do
      chain_id = make_ref()
      {:ok, _} = Sup.add_chain(sup_id, id: chain_id, restart_strategy: :one_for_one)
      {:ok, _} = Sup.add_chain_worker(sup_id, chain_id, fn data -> {:next, data} end, id: :n1)

      assert {:error, :worker_not_found} = Sup.scale_chain_worker(sup_id, chain_id, :missing, 3)
      assert {:ok, 1} = Sup.count_workers_in_chain(sup_id, chain_id)
    end

    test "replaced middle chain node runs the new spec in place", %{sup_id: sup_id} do
      chain_id = make_ref()
      parent = self()

      {:ok, _} =
        Sup.add_chain(sup_id,
          id: chain_id,
          restart_strategy: :one_for_one,
          finished_callback: {:fun, fn data -> send(parent, {:finished, data}) end}
        )

      identity = fn data -> {:next, data} end
      {:ok, _} = Sup.add_chain_worker(sup_id, chain_id, identity, id: :n1)
      {:ok, _} = Sup.add_chain_worker(sup_id, chain_id, identity, id: :n2)
      {:ok, _} = Sup.add_chain_worker(sup_id, chain_id, identity, id: :n3)
      {:ok, old_pid} = Sup.get_pid_chain_worker(sup_id, chain_id, :n2)
      {:ok, n3_pid} = Sup.get_pid_chain_worker(sup_id, chain_id, :n3)

      replacement = fn data -> {:next, {:replaced, data}} end

      assert {:ok, :n2} = Sup.replace_chain_worker(sup_id, chain_id, :n2, replacement, [])
      wait_until(fn -> not Process.alive?(old_pid) end, 100)
      assert {:ok, new_pid} = Sup.get_pid_chain_worker(sup_id, chain_id, :n2)
      assert new_pid != old_pid
      assert {:ok, ^n3_pid} = Sup.get_pid_chain_worker(sup_id, chain_id, :n3)

      {:ok, _} = Sup.send_to_chain(sup_id, chain_id, :x)
      assert_receive {:finished, {:replaced, :x}}, 2_000

      assert {:error, :worker_not_found} =
               Sup.replace_chain_worker(sup_id, chain_id, :missing, replacement, [])

      assert {:ok, 3} = Sup.count_workers_in_chain(sup_id, chain_id)
    end
  end

  describe "chain auto-scaling" do
    test "backlog scales up within bounds, drained node scales down to the minimum", %{
      sup_id: sup_id
    } do
      chain_id = make_ref()
      parent = self()

      {:ok, _} =
        Sup.add_chain(sup_id,
          id: chain_id,
          restart_strategy: :one_for_one,
          send_type: :round_robin,
          queue_length: 50,
          finished_callback: {:fun, fn data -> send(parent, {:finished, data}) end},
          auto_scale: [%{node: :n1, min: 1, max: 3, queue_threshold: 2, cooldown_ms: 100}]
        )

      slow = fn data ->
        Process.sleep(150)
        {:next, data}
      end

      identity = fn data -> {:next, data} end
      {:ok, _} = Sup.add_chain_worker(sup_id, chain_id, slow, id: :n1)
      {:ok, _} = Sup.add_chain_worker(sup_id, chain_id, identity, id: :n2)

      replica_count = fn ->
        {:ok, chains} = Sup.list_chains(sup_id)
        ids = chains |> Enum.find(&(&1.id == chain_id)) |> Map.get(:worker_ids)

        Enum.count(ids, fn
          :n1 -> true
          {:multi_workers, :n1, _i} -> true
          _ -> false
        end)
      end

      for n <- 1..6, do: Sup.send_to_chain(sup_id, chain_id, n)

      wait_until(fn -> replica_count.() == 3 end, 250)

      finished =
        for _ <- 1..6 do
          assert_receive {:finished, result}, 10_000
          result
        end

      assert Enum.sort(finished) == [1, 2, 3, 4, 5, 6]

      # Drained past the cooldown, replicas are removed down to the minimum.
      wait_until(fn -> replica_count.() == 1 end, 300)
    end

    test "a bogus auto-scale signal does not break forwarding", %{sup_id: sup_id} do
      chain_id = make_ref()
      parent = self()

      {:ok, _} =
        Sup.add_chain(sup_id,
          id: chain_id,
          restart_strategy: :one_for_one,
          finished_callback: {:fun, fn data -> send(parent, {:finished, data}) end},
          auto_scale: [%{node: :n1, min: 1, max: 2, queue_threshold: 100, cooldown_ms: 100}]
        )

      {:ok, _} = Sup.add_chain_worker(sup_id, chain_id, fn data -> {:next, data} end, id: :n1)

      {:ok, info} = Sup.supervisor_info(sup_id)
      [%{pid: partition_pid} | _] = info.partitions
      send(partition_pid, {:chain_autoscale, :bogus_chain, :bogus_worker, 999})
      send(partition_pid, {:chain_autoscale, chain_id, :bogus_worker, 999})
      Process.sleep(150)

      {:ok, _} = Sup.send_to_chain(sup_id, chain_id, :still_works)
      assert_receive {:finished, :still_works}, 2_000
      assert {:ok, 1} = Sup.count_workers_in_chain(sup_id, chain_id)
    end
  end

  defp wait_until(fun, tries \\ 100) do
    if fun.() do
      :ok
    else
      if tries <= 0, do: flunk("wait_until timed out")
      Process.sleep(20)
      wait_until(fun, tries - 1)
    end
  end
end
