defmodule SuperWorker.Supervisor.ChainCoverageTest do
  @moduledoc """
  Direct Chain unit tests for branches the contract/integration suites do
  not reach: restart_workers by id (incl. unknown ids), graceful/invalid
  removal options, scale validation and failure rescue, replace_worker,
  and order-gap shifting against damaged Db rows.
  """

  use ExUnit.Case, async: false

  alias SuperWorker.Supervisor.{Chain, Db, Worker}

  @moduletag :capture_log

  setup do
    Process.flag(:trap_exit, true)
    table = Db.init(:"chain_coverage_#{System.unique_integer([:positive])}")
    %{chain: %Chain{id: make_ref(), table: table}}
  end

  defp chain_node(id, fun \\ fn d -> {:next, d} end) do
    %Worker{id: id, type: :chain, fun: {:fun, fun}}
  end

  defp add!(chain, id, fun \\ fn d -> {:next, d} end) do
    {:ok, chain} = Chain.add_worker(chain, chain_node(id, fun))
    chain
  end

  defp worker_pid(chain, id) do
    {:ok, worker} = Chain.get_worker(chain, id)
    {:ok, [{_, pid}]} = Db.get_chain_order(chain.table, chain.id, worker.order)
    pid
  end

  test "restart_workers/2 resolves ids, silently skipping unknown ones", %{chain: chain} do
    chain = chain |> add!(1) |> add!(2)
    pid1 = worker_pid(chain, 1)

    assert {:ok, _} = Chain.restart_workers(chain, [1, :missing, 2])
    assert worker_pid(chain, 1) != pid1
    assert Chain.count_workers(chain) == 2
  end

  test "remove_worker/3 graceful + unknown worker and invalid options", %{chain: chain} do
    chain = add!(chain, 1)

    assert {:error, :worker_not_found} =
             Chain.remove_worker(chain, :missing, shutdown: :graceful)

    assert {:error, {:invalid_options, {:shutdown, :bogus}}} =
             Chain.remove_worker(chain, 1, shutdown: :bogus)

    assert Chain.count_workers(chain) == 1

    assert :ok = Chain.remove_worker(chain, 1, shutdown: :graceful)
    assert Chain.count_workers(chain) == 0
  end

  test "remove_all_workers/2 rejects invalid options", %{chain: chain} do
    chain = add!(chain, 1)

    assert {:error, {:invalid_options, {:shutdown, :bogus}}} =
             Chain.remove_all_workers(chain, shutdown: :bogus)

    assert Chain.count_workers(chain) == 1
  end

  test "graceful remove with the ref row already deleted still removes the node", %{
    chain: chain
  } do
    chain = add!(chain, 1)
    pid = worker_pid(chain, 1)
    on_exit(fn -> if Process.alive?(pid), do: Process.exit(pid, :kill) end)

    {:ok, {ref, _pid}} = Db.get_worker_by_id(chain.table, 1, {:chain, chain.id})
    Db.delete_worker(chain.table, ref)

    assert :ok = Chain.remove_worker(chain, 1, shutdown: :graceful)
    assert Chain.count_workers(chain) == 0
  end

  test "scale_worker/4 validates the target and no-ops at the current count", %{chain: chain} do
    chain = add!(chain, 1)

    assert {:error, {:invalid_options, {:target, -1}}} = Chain.scale_worker(chain, 1, -1)
    assert {:error, {:invalid_options, {:target, "two"}}} = Chain.scale_worker(chain, 1, "two")
    assert {:ok, 1} = Chain.scale_worker(chain, 1, 1)
  end

  test "scale_worker/4 rescues Db failures as {:scale_failed, _}" do
    table = Db.init(:"chain_coverage_scale_#{System.unique_integer([:positive])}")
    chain = %Chain{id: make_ref(), table: table}
    :ets.delete(table)

    assert {:error, {:scale_failed, %ArgumentError{}}} = Chain.scale_worker(chain, 1, 2)
  end

  test "replace_worker/4 respawns under the same id and order", %{chain: chain} do
    chain = chain |> add!(1) |> add!(2)
    old_pid = worker_pid(chain, 1)

    replacement = chain_node(:ignored)
    assert {:ok, 1} = Chain.replace_worker(chain, 1, replacement)
    assert worker_pid(chain, 1) != old_pid
    assert {:ok, %Worker{id: 1, order: 1}} = Chain.get_worker(chain, 1)
    assert Chain.count_workers(chain) == 2
  end

  test "replace_worker/4 tolerates a missing ref row for the old worker", %{chain: chain} do
    chain = add!(chain, 1)
    old_pid = worker_pid(chain, 1)
    on_exit(fn -> if Process.alive?(old_pid), do: Process.exit(old_pid, :kill) end)

    {:ok, {ref, _pid}} = Db.get_worker_by_id(chain.table, 1, {:chain, chain.id})
    Db.delete_worker(chain.table, ref)

    assert {:ok, 1} = Chain.replace_worker(chain, 1, chain_node(:ignored))
    assert worker_pid(chain, 1) != old_pid
  end

  test "removing the head node shifts orders and survives a missing order row", %{
    chain: chain
  } do
    chain = chain |> add!(1) |> add!(2) |> add!(3)

    # Corrupt the routing row for order 3: shift_node(3) must log and move on.
    :ets.delete(chain.table, {:chain_order, chain.id, 3})

    assert :ok = Chain.remove_worker(chain, 1)
    assert {:ok, %Worker{id: 2, order: 1}} = Chain.get_worker(chain, 2)
    assert Chain.count_workers(chain) == 2
  end

  test "order shifting tolerates a missing worker-info row", %{chain: chain} do
    chain = chain |> add!(1) |> add!(2)

    Db.delete_worker_info(chain.table, 2, {:chain, chain.id})

    assert :ok = Chain.remove_worker(chain, 1)
  end

  test "autoscale policy search skips non-map entries and still signals at drain" do
    alias SuperWorker.Supervisor.Message

    table = Db.init(:"chain_coverage_autoscale_#{System.unique_integer([:positive])}")

    chain = %Chain{
      id: make_ref(),
      table: table,
      auto_scale: ["bogus", %{node: :n1, queue_threshold: 1, min: 1, max: 2, cooldown_ms: 0}]
    }

    chain = add!(chain, :n1)
    {:ok, [{:n1, pid}]} = Db.get_chain_order(table, chain.id, 1)
    on_exit(fn -> if Process.alive?(pid), do: Process.exit(pid, :kill) end)

    msg = %Message{id: 1, from: self(), to: pid, type: :new_data, data: 1}
    send(pid, {:new_data, msg})

    # The spawning partition pid is this test process (direct Chain unit
    # setup), so the drained-queue autoscale signal lands here.
    chain_id = chain.id
    assert_receive {:chain_autoscale, ^chain_id, :n1, 0}
  end
end
