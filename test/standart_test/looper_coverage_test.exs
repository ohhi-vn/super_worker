defmodule SuperWorker.Supervisor.LooperCoverageTest do
  @moduledoc """
  Coverage tests for partition (Looper) and chain-worker branches that the
  happy-path suites miss: unsupported shutdown types, not-found errors for
  resize/replace/scale on missing parents, bare-id removal message forms,
  report_to target variants, auto-restart after intensity exhaustion,
  direct chain-autoscale signals (incl. malformed policies), exhausted
  one_for_all workers, and chain worker {:drop}/{:stop}/queue-full paths.
  """

  use ExUnit.Case, async: false

  alias SuperWorker.Supervisor, as: Sup
  alias SuperWorker.Supervisor.{Db, Message}

  @moduletag :capture_log

  setup do
    sup_id = :"sup_looper_cov_#{System.unique_integer([:positive])}"
    {:ok, _} = Sup.start_with_config(link: false, id: sup_id, num_partitions: 1)

    on_exit(fn ->
      if Sup.running?(sup_id) do
        try do
          Sup.stop(sup_id)
        catch
          :exit, _ -> :ok
        end
      end
    end)

    %{sup_id: sup_id}
  end

  defp partition_pid(sup_id) do
    sup_id |> :sys.get_state() |> Map.fetch!(:partitions) |> Map.values() |> hd()
  end

  # Partition processes are plain receive loops (no :sys support), so the
  # Db table is read from the master GenServer's state instead.
  defp partition_table(sup_id) do
    sup_id |> :sys.get_state() |> Map.fetch!(:supervisor) |> Map.fetch!(:table)
  end

  # Send a public-api message directly to the partition and await its reply
  # (used for the bare-id data forms the public API wrappers never send).
  defp call_partition(sup_id, type, data) do
    partition = partition_pid(sup_id)
    ref = make_ref()
    msg = %Message{id: ref, from: self(), to: partition, type: type, data: data}
    send(partition, {:public_api, msg})
    assert_receive {^ref, result}, 5_000
    result
  end

  test "stop with an unsupported shutdown type falls back to kill" do
    sup_id = :"sup_looper_cov_#{System.unique_integer([:positive])}"
    {:ok, _} = Sup.start_with_config(link: false, id: sup_id, num_partitions: 1)
    {:ok, _} = Sup.add_standalone_worker(sup_id, {MyTest, :loop, [1]}, id: :w)

    assert Sup.stop(sup_id, :banana) in [:ok, {:ok, sup_id}]
    WaitUntil.wait_until(fn -> not Sup.running?(sup_id) end, message: "supervisor stopped")
  end

  test "transient standalone worker exiting normally is not restarted", %{sup_id: sup_id} do
    {:ok, _} =
      Sup.add_standalone_worker(sup_id, fn -> :ok end,
        id: :transient_w,
        restart_strategy: :transient
      )

    WaitUntil.wait_until(
      fn -> match?({:error, _}, Sup.get_pid_standalone_worker(sup_id, :transient_w)) end,
      message: "transient worker gone"
    )

    Process.sleep(150)
    assert match?({:error, _}, Sup.get_pid_standalone_worker(sup_id, :transient_w))
  end

  test "duplicate standalone worker id is rejected", %{sup_id: sup_id} do
    assert {:ok, _} = Sup.add_standalone_worker(sup_id, {MyTest, :loop, [1]}, id: :dup)

    assert {:error, :worker_already_exists} =
             Sup.add_standalone_worker(sup_id, {MyTest, :loop, [2]}, id: :dup)
  end

  test "adds to missing parents and duplicate chain workers are rejected", %{sup_id: sup_id} do
    assert match?(
             {:error, _},
             Sup.add_group_worker(sup_id, :missing_group, {MyTest, :loop, [1]}, id: 1)
           )

    assert match?(
             {:error, _},
             Sup.add_chain_worker(sup_id, :missing_chain, fn d -> {:next, d} end, id: 1)
           )

    chain_id = make_ref()
    {:ok, _} = Sup.add_chain(sup_id, id: chain_id)
    {:ok, _} = Sup.add_chain_worker(sup_id, chain_id, fn d -> {:next, d} end, id: 1)

    assert {:error, :worker_already_exists} =
             Sup.add_chain_worker(sup_id, chain_id, fn d -> {:next, d} end, id: 1)
  end

  test "resize/replace/scale against missing parents return not-found errors", %{sup_id: sup_id} do
    assert {:error, _} = Sup.resize_group(sup_id, :missing_group, 3)
    assert {:error, _} = Sup.scale_chain_worker(sup_id, :missing_chain, 1, 2)

    assert {:error, _} =
             Sup.replace_group_worker(sup_id, :missing_group, 1, {MyTest, :loop, [1]})

    assert {:error, _} =
             Sup.replace_chain_worker(sup_id, :missing_chain, 1, fn d -> {:next, d} end)
  end

  test "resize_group to the current count is a no-op success", %{sup_id: sup_id} do
    group_id = make_ref()
    {:ok, _} = Sup.add_group(sup_id, id: group_id)
    {:ok, _} = Sup.add_group_worker(sup_id, group_id, {MyTest, :loop, [1]}, id: 1)
    {:ok, _} = Sup.add_group_worker(sup_id, group_id, {MyTest, :loop, [2]}, id: 2)

    assert {:ok, 2} = Sup.resize_group(sup_id, group_id, 2)
  end

  test "resize_group scale-up with a template that cannot spawn returns the error", %{
    sup_id: sup_id
  } do
    group_id = make_ref()
    {:ok, _} = Sup.add_group(sup_id, id: group_id)
    {:ok, _} = Sup.add_group_worker(sup_id, group_id, {MyTest, :loop, [1]}, id: 1)

    taken = :"looper_cov_taken_#{System.unique_integer([:positive])}"
    {:ok, _pid} = MyGenServer.start_link(name: taken)
    on_exit(fn -> if Process.whereis(taken), do: Process.exit(Process.whereis(taken), :kill) end)

    assert {:error, _} = Sup.resize_group(sup_id, group_id, 3, {MyGenServer, [name: taken]}, [])
    assert {:ok, 1} = Sup.count_workers_in_group(sup_id, group_id)
  end

  test "remove_standalone_worker with invalid shutdown opts leaves the worker alive", %{
    sup_id: sup_id
  } do
    {:ok, _} = Sup.add_standalone_worker(sup_id, {MyTest, :loop, [1]}, id: :keepme)
    {:ok, pid} = Sup.get_pid_standalone_worker(sup_id, :keepme)

    assert {:error, {:invalid_options, _}} =
             Sup.remove_standalone_worker(sup_id, :keepme, shutdown: :bogus)

    # The looper-level branch (invalid opts arriving in the message itself):
    assert {:error, {:invalid_options, _}} =
             call_partition(sup_id, :remove_standalone_worker, {:keepme, [shutdown: :bogus]})

    assert Process.alive?(pid)
  end

  test "bare-id removal message forms remove group, chain and standalone workers", %{
    sup_id: sup_id
  } do
    group_id = make_ref()
    chain_id = make_ref()

    {:ok, _} = Sup.add_group(sup_id, id: group_id)
    {:ok, _} = Sup.add_group_worker(sup_id, group_id, {MyTest, :loop, [1]}, id: 1)
    {:ok, _} = Sup.add_group_worker(sup_id, group_id, {MyTest, :loop, [2]}, id: 2)
    {:ok, _} = Sup.add_chain(sup_id, id: chain_id)
    {:ok, _} = Sup.add_chain_worker(sup_id, chain_id, fn d -> {:next, d} end, id: 1)
    {:ok, _} = Sup.add_chain_worker(sup_id, chain_id, fn d -> {:next, d} end, id: 2)
    {:ok, _} = Sup.add_standalone_worker(sup_id, {MyTest, :loop, [3]}, id: :solo)

    assert {:ok, _} = call_partition(sup_id, :remove_group_worker, {1, group_id})
    assert {:ok, 1} = Sup.count_workers_in_group(sup_id, group_id)

    assert :ok = call_partition(sup_id, :remove_chain_worker, {1, chain_id})
    assert {:ok, 1} = Sup.count_workers_in_chain(sup_id, chain_id)

    assert {:ok, :solo} = call_partition(sup_id, :remove_standalone_worker, :solo)
    assert match?({:error, _}, Sup.get_pid_standalone_worker(sup_id, :solo))

    assert :ok = call_partition(sup_id, :remove_chain, chain_id)
    assert {:error, _} = Sup.count_workers_in_chain(sup_id, chain_id)

    assert {:ok, :deleted} = call_partition(sup_id, :remove_group, group_id)
    assert {:error, _} = Sup.count_workers_in_group(sup_id, group_id)
  end

  test "get_worker_pid with an unrecognized parent shape returns the Db error as-is", %{
    sup_id: sup_id
  } do
    assert {:error, :not_found} = call_partition(sup_id, :get_worker_pid, {1, {:weird, :parent}})
  end

  test "worker DOWN with ref row present but worker info missing cleans the ref row", %{
    sup_id: sup_id
  } do
    {:ok, _} = Sup.add_standalone_worker(sup_id, {MyTest, :loop, [1]}, id: :orphan_info)
    {:ok, pid} = Sup.get_pid_standalone_worker(sup_id, :orphan_info)
    table = partition_table(sup_id)

    Db.delete_worker_info(table, :orphan_info, {:standalone, nil})
    Process.exit(pid, :kill)

    WaitUntil.wait_until(
      fn -> match?({:error, _}, Db.get_worker_by_id(table, :orphan_info, {:standalone, nil})) end,
      message: "ref row cleaned by DOWN handler"
    )

    assert Sup.running?(sup_id)
  end

  test "report_to variants (registered name, unknown name, bogus) do not crash the partition" do
    sup_id = :"sup_looper_cov_#{System.unique_integer([:positive])}"
    name = :"looper_cov_report_#{System.unique_integer([:positive])}"
    Process.register(self(), name)
    on_exit(fn -> if Process.whereis(name) == self(), do: Process.unregister(name) end)

    {:ok, _} =
      Sup.start_with_config(
        link: false,
        id: sup_id,
        num_partitions: 1,
        report_to: [
          self(),
          {name, self()},
          {:no_such_tuple_name_xyz, self()},
          name,
          :no_such_registered_name_xyz,
          "bogus",
          42
        ]
      )

    on_exit(fn -> if Sup.running?(sup_id), do: Sup.stop(sup_id) end)

    assert {:ok, _} = Sup.add_standalone_worker(sup_id, {MyTest, :loop, [1]}, id: :reported)
    assert_receive {:super_worker_event, :worker_added, _metadata}
    assert Sup.running?(sup_id)
  end

  test "standalone restart failure is logged and leaves the worker stopped", %{sup_id: sup_id} do
    {:ok, counter} = Agent.start_link(fn -> 0 end)

    {:ok, _} =
      Sup.add_standalone_worker(sup_id, {FlakyStart, [counter]}, id: :flaky)

    {:ok, pid} = Sup.get_pid_standalone_worker(sup_id, :flaky)
    Process.exit(pid, :kill)

    WaitUntil.wait_until(
      fn -> match?({:error, _}, Sup.get_pid_standalone_worker(sup_id, :flaky)) end,
      message: "flaky worker stays stopped after failed restart"
    )

    assert Sup.running?(sup_id)
  end

  test "auto-restart timer messages resume an intensity-exhausted standalone worker", %{
    sup_id: sup_id
  } do
    {:ok, mode} = Agent.start_link(fn -> :crash end)
    {:ok, crashes} = Agent.start_link(fn -> 0 end)

    fun = fn ->
      Agent.update(crashes, &(&1 + 1))

      if Agent.get(mode, & &1) == :crash do
        raise "always crash"
      else
        MyTest.loop(1)
      end
    end

    {:ok, _} =
      Sup.add_standalone_worker(sup_id, fun,
        id: :flaky_state,
        restart_strategy: :permanent,
        max_restarts: 1,
        max_seconds: 60
      )

    # Initial crash + one budgeted restart crash => intensity exhausted.
    WaitUntil.wait_until(fn -> Agent.get(crashes, & &1) >= 2 end, message: "worker exhausted")
    Process.sleep(200)
    assert match?({:error, _}, Sup.get_pid_standalone_worker(sup_id, :flaky_state))

    partition = partition_pid(sup_id)

    # Parent-keyed timer form: budget cleared, worker respawns and crashes again.
    send(partition, {:restart_worker, {:standalone, nil}, :flaky_state})
    WaitUntil.wait_until(fn -> Agent.get(crashes, & &1) >= 4 end, message: "second exhaustion")
    Process.sleep(200)
    assert match?({:error, _}, Sup.get_pid_standalone_worker(sup_id, :flaky_state))

    # Bare-id legacy timer form with a now-healthy worker spec.
    Agent.update(mode, fn _ -> :loop end)
    send(partition, {:restart_worker, :flaky_state})

    WaitUntil.wait_until(
      fn ->
        match?({:ok, pid} when is_pid(pid), Sup.get_pid_standalone_worker(sup_id, :flaky_state))
      end,
      message: "worker resumed by bare restart timer"
    )
  end

  test "direct chain-autoscale signals: bogus policy entry, replica scale-down, malformed policy rescue",
       %{sup_id: sup_id} do
    chain_id = make_ref()
    policy = %{node: :n1, min: 1, max: 2, queue_threshold: 1, cooldown_ms: 0}

    {:ok, _} =
      Sup.add_chain(sup_id,
        id: chain_id,
        queue_length: 100,
        auto_scale: [policy]
      )

    {:ok, _} = Sup.add_chain_worker(sup_id, chain_id, fn d -> {:next, d} end, id: :n1)
    partition = partition_pid(sup_id)
    table = partition_table(sup_id)
    {:ok, chain} = Db.get_chain(table, chain_id)

    # A non-map policy entry is skipped by the policy search (false clause).
    :ets.insert(table, {{:chain, chain_id}, %{chain | auto_scale: ["bogus", policy]}})
    send(partition, {:chain_autoscale, chain_id, :n1, 5})

    WaitUntil.wait_until(
      fn -> match?({:ok, 2}, Sup.count_workers_in_chain(sup_id, chain_id)) end,
      message: "node scaled up to 2"
    )

    # Scale-down signal attributed to a replica resolves to its base node.
    send(partition, {:chain_autoscale, chain_id, {:multi_workers, :n1, 2}, 0})

    WaitUntil.wait_until(
      fn -> match?({:ok, 1}, Sup.count_workers_in_chain(sup_id, chain_id)) end,
      message: "node scaled down to 1 via replica signal"
    )

    # Malformed policy (missing :max/:min/:cooldown_ms) raises inside the
    # handler and is rescued: partition survives, count unchanged.
    :ets.insert(
      table,
      {{:chain, chain_id}, %{chain | auto_scale: [%{node: :n1, queue_threshold: 1}]}}
    )

    send(partition, {:chain_autoscale, chain_id, :n1, 5})
    Process.sleep(250)

    assert {:ok, 1} = Sup.count_workers_in_chain(sup_id, chain_id)
    assert Sup.running?(sup_id)
  end

  test "one_for_all restart kills a sibling that exhausted its restart budget", %{
    sup_id: sup_id
  } do
    chain_id = make_ref()
    {:ok, _} = Sup.add_chain(sup_id, id: chain_id, restart_strategy: :one_for_all)
    {:ok, _} = Sup.add_chain_worker(sup_id, chain_id, fn d -> {:next, d} end, id: 1)

    {:ok, _} =
      Sup.add_chain_worker(sup_id, chain_id, fn d -> {:next, d} end,
        id: 2,
        max_restarts: 1,
        max_seconds: 60
      )

    {:ok, w1} = Sup.get_pid_chain_worker(sup_id, chain_id, 1)
    {:ok, w2} = Sup.get_pid_chain_worker(sup_id, chain_id, 2)

    Process.exit(w1, :kill)

    WaitUntil.wait_until(
      fn ->
        case Sup.get_pid_chain_worker(sup_id, chain_id, 1) do
          {:ok, pid} -> pid != w1
          _ -> false
        end
      end,
      message: "first crash restarted the pair"
    )

    {:ok, w1b} = Sup.get_pid_chain_worker(sup_id, chain_id, 1)
    {:ok, w2b} = Sup.get_pid_chain_worker(sup_id, chain_id, 2)
    Process.exit(w1b, :kill)

    WaitUntil.wait_until(
      fn -> match?({:error, _}, Sup.get_pid_chain_worker(sup_id, chain_id, 2)) end,
      message: "exhausted sibling removed"
    )

    refute Process.alive?(w2b)

    WaitUntil.wait_until(
      fn ->
        case Sup.get_pid_chain_worker(sup_id, chain_id, 1) do
          {:ok, pid} -> pid != w1b
          _ -> false
        end
      end,
      message: "crashing worker restarted again"
    )
  end

  test "chain worker returning {:drop, _} stays in its loop for the next message", %{
    sup_id: sup_id
  } do
    {:ok, calls} = Agent.start_link(fn -> 0 end)
    test_pid = self()

    fun = fn data ->
      if Agent.get_and_update(calls, fn c -> {c, c + 1} end) == 0 do
        {:drop, :not_now}
      else
        {:next, data}
      end
    end

    chain_id = make_ref()

    {:ok, _} =
      Sup.add_chain(sup_id,
        id: chain_id,
        finished_callback: {:fun, fn result -> send(test_pid, {:chain_finished, result}) end}
      )

    {:ok, _} = Sup.add_chain_worker(sup_id, chain_id, fun, id: 1)
    {:ok, pid_before} = Sup.get_pid_chain_worker(sup_id, chain_id, 1)

    _ = Sup.send_to_chain(sup_id, chain_id, 1)
    WaitUntil.wait_until(fn -> Agent.get(calls, & &1) >= 1 end, message: "first (dropped) call")

    _ = Sup.send_to_chain(sup_id, chain_id, 2)
    assert_receive {:chain_finished, 2}, 5_000
    assert {:ok, ^pid_before} = Sup.get_pid_chain_worker(sup_id, chain_id, 1)
  end

  test "chain worker returning {:stop, _} exits and is restarted by the looper", %{
    sup_id: sup_id
  } do
    {:ok, calls} = Agent.start_link(fn -> 0 end)
    test_pid = self()

    fun = fn data ->
      if Agent.get_and_update(calls, fn c -> {c, c + 1} end) == 0 do
        {:stop, :bye}
      else
        {:next, data}
      end
    end

    chain_id = make_ref()

    {:ok, _} =
      Sup.add_chain(sup_id,
        id: chain_id,
        restart_strategy: :one_for_one,
        finished_callback: {:fun, fn result -> send(test_pid, {:chain_finished, result}) end}
      )

    {:ok, _} = Sup.add_chain_worker(sup_id, chain_id, fun, id: 1)
    {:ok, pid_before} = Sup.get_pid_chain_worker(sup_id, chain_id, 1)

    _ = Sup.send_to_chain(sup_id, chain_id, 1)

    WaitUntil.wait_until(
      fn ->
        case Sup.get_pid_chain_worker(sup_id, chain_id, 1) do
          {:ok, pid} -> pid != pid_before
          _ -> false
        end
      end,
      message: "stopped worker restarted with a new pid"
    )

    _ = Sup.send_to_chain(sup_id, chain_id, 7)
    assert_receive {:chain_finished, 7}, 5_000
  end

  test "chain worker with its info row deleted still runs its fun but cannot forward", %{
    sup_id: sup_id
  } do
    {:ok, calls} = Agent.start_link(fn -> 0 end)

    fun = fn data ->
      Agent.update(calls, &(&1 + 1))
      {:next, data}
    end

    chain_id = make_ref()
    {:ok, _} = Sup.add_chain(sup_id, id: chain_id, queue_length: 100)
    {:ok, _} = Sup.add_chain_worker(sup_id, chain_id, fun, id: 1)
    {:ok, pid} = Sup.get_pid_chain_worker(sup_id, chain_id, 1)

    Db.delete_worker_info(partition_table(sup_id), 1, {:chain, chain_id})

    _ = Sup.send_to_chain(sup_id, chain_id, 1)

    WaitUntil.wait_until(fn -> Agent.get(calls, & &1) >= 1 end,
      message: "fun ran despite missing info"
    )

    Process.sleep(150)
    assert Process.alive?(pid)
    assert Sup.running?(sup_id)
  end

  test "queue-full chain worker exits on a cooperative shutdown while in loop_send", %{
    sup_id: sup_id
  } do
    chain_id = make_ref()

    {:ok, _} =
      Sup.add_chain(sup_id, id: chain_id, queue_length: 1, restart_strategy: :one_for_one)

    {:ok, _} = Sup.add_chain_worker(sup_id, chain_id, fn d -> {:next, d} end, id: 1)

    {:ok, _} =
      Sup.add_chain_worker(
        sup_id,
        chain_id,
        fn d ->
          Process.sleep(2_000)
          {:next, d}
        end,
        id: 2
      )

    {:ok, head_pid} = Sup.get_pid_chain_worker(sup_id, chain_id, 1)

    for data <- 1..6, do: Sup.send_to_chain(sup_id, chain_id, data)
    # Let the head fill its 1-deep queue and block in loop_send.
    Process.sleep(300)

    send(head_pid, {:super_worker_shutdown, make_ref()})

    WaitUntil.wait_until(
      fn ->
        not Process.alive?(head_pid) or
          case Sup.get_pid_chain_worker(sup_id, chain_id, 1) do
            {:ok, pid} -> pid != head_pid
            _ -> true
          end
      end,
      message: "head worker left loop_send via shutdown"
    )
  end

  test "graceful stop with a worker-info row missing still terminates the worker", %{
    sup_id: sup_id
  } do
    {:ok, _} = Sup.add_standalone_worker(sup_id, {MyTest, :loop, [1]}, id: :no_info)
    {:ok, pid} = Sup.get_pid_standalone_worker(sup_id, :no_info)
    Db.delete_worker_info(partition_table(sup_id), :no_info, {:standalone, nil})

    assert Sup.stop(sup_id, :normal) in [:ok, {:ok, sup_id}]
    WaitUntil.wait_until(fn -> not Sup.running?(sup_id) end, message: "supervisor stopped")
    refute Process.alive?(pid)
  end

  test "GenServer start returning a weird value is reported as spawn_failed", %{sup_id: sup_id} do
    assert {:error, {:spawn_failed, {:unexpected_start, :weird_return}}} =
             Sup.add_standalone_worker(sup_id, {WeirdStart, []}, id: :weird)
  end

  test "GenServer start raising is reported as spawn_failed with the kind", %{sup_id: sup_id} do
    assert {:error, {:spawn_failed, {:error, %RuntimeError{message: "start boom"}}}} =
             Sup.add_standalone_worker(sup_id, {RaisingStart, []}, id: :raising)
  end

  test "auto-restart timer for an unknown parent shape is a no-op fallthrough", %{
    sup_id: sup_id
  } do
    alias SuperWorker.Supervisor.Worker

    table = partition_table(sup_id)

    Db.put_worker_info(table, %Worker{
      id: :wid,
      type: :weird,
      parent: :parent,
      fun: {:fun, fn -> :ok end}
    })

    send(partition_pid(sup_id), {:restart_worker, {:weird, :parent}, :wid})
    Process.sleep(200)

    assert Sup.running?(sup_id)
    assert {:ok, %Worker{id: :wid}} = Db.get_worker_info(table, :wid, {:weird, :parent})
  end
end

defmodule FlakyStartServer do
  @moduledoc false
  use GenServer

  def start_link(_arg), do: GenServer.start_link(__MODULE__, :ok)

  @impl true
  def init(:ok), do: {:ok, %{}}

  @impl true
  def handle_call(:ping, _from, state), do: {:reply, :pong, state}
end

defmodule FlakyStart do
  @moduledoc false
  # Only for the default child_spec/1 the GenServer spec validator requires;
  # FlakyStart itself never runs as a GenServer (see FlakyStartServer).
  use GenServer, restart: :permanent

  # First start succeeds; every later start fails, simulating a worker
  # whose spec can no longer be started at restart time.
  def start_link([counter]) do
    call_number = Agent.get_and_update(counter, fn c -> {c, c + 1} end)

    if call_number == 0 do
      GenServer.start_link(FlakyStartServer, :ok)
    else
      {:error, :restart_start_failed}
    end
  end
end

defmodule WeirdStart do
  @moduledoc false
  use GenServer, restart: :permanent

  def start_link(_opts), do: :weird_return

  @impl true
  def init(:ok), do: {:ok, %{}}

  @impl true
  def handle_call(:ping, _from, state), do: {:reply, :pong, state}
end

defmodule RaisingStart do
  @moduledoc false
  use GenServer, restart: :permanent

  def start_link(_opts), do: raise("start boom")

  @impl true
  def init(:ok), do: {:ok, %{}}

  @impl true
  def handle_call(:ping, _from, state), do: {:reply, :pong, state}
end
