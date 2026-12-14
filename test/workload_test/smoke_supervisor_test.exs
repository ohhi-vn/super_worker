defmodule SuperWorker.Supervisor.SmokeWorkloadTest do
  @moduledoc """
  Default-tier smoke workload for Supervisor primitives: small worker
  counts that run in plain `mix test`. The larger scale suites live in
  the `:workload`-tagged files beside this one.
  """

  use ExUnit.Case, async: false

  alias SuperWorker.Supervisor, as: Sup

  @moduletag :capture_log
  @tag timeout: 30_000

  setup do
    sup_id = :"sup_smoke_#{System.unique_integer([:positive])}"
    {:ok, _} = Sup.start_with_config(link: false, id: sup_id, num_partitions: 2)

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

  test "group of 20 workers registers and answers pings", %{sup_id: sup_id} do
    {:ok, :smoke_group} = Sup.add_group(sup_id, id: :smoke_group, restart_strategy: :one_for_one)

    for i <- 1..20 do
      {:ok, _} = Sup.add_group_worker(sup_id, :smoke_group, {MyTest, :loop, [i]}, id: :"gw_#{i}")
    end

    WaitUntil.wait_until(
      fn -> match?({:ok, 20}, Sup.count_workers_in_group(sup_id, :smoke_group)) end,
      message: "20 group workers registered"
    )

    for i <- 1..5 do
      assert :ok = Sup.send_to_group_worker(sup_id, :smoke_group, :"gw_#{i}", {:ping, self()})
      assert_receive {:pong, _pid}, 2_000
    end
  end

  test "standalone set of 20 workers registers and answers pings", %{sup_id: sup_id} do
    for i <- 1..20 do
      {:ok, _} = Sup.add_standalone_worker(sup_id, {MyTest, :loop, [:"sa_#{i}"]}, id: :"sa_#{i}")
    end

    WaitUntil.wait_until(
      fn ->
        case Sup.list_standalone_workers(sup_id) do
          {:ok, workers} -> length(workers) == 20
          _ -> false
        end
      end,
      message: "20 standalone workers listed"
    )

    for i <- 1..5 do
      assert :ok = Sup.send_to_standalone_worker(sup_id, :"sa_#{i}", {:ping, self()})
      assert_receive {:pong, _pid}, 2_000
    end
  end

  test "chain of 10 nodes forwards to the finished callback", %{sup_id: sup_id} do
    parent = self()

    {:ok, :smoke_chain} =
      Sup.add_chain(sup_id,
        id: :smoke_chain,
        finished_callback: {:fun, fn data -> send(parent, {:chain_done, data}) end}
      )

    for i <- 1..10 do
      {:ok, _} =
        Sup.add_chain_worker(
          sup_id,
          :smoke_chain,
          fn v -> {:next, v + 1} end,
          id: :"node_#{i}"
        )
    end

    WaitUntil.wait_until(
      fn -> match?({:ok, 10}, Sup.count_workers_in_chain(sup_id, :smoke_chain)) end,
      message: "10 chain workers registered"
    )

    assert {:ok, :sent_to_one} = Sup.send_to_chain(sup_id, :smoke_chain, 0)
    assert_receive {:chain_done, 10}, 5_000
  end
end
