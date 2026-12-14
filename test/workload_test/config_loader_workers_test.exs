defmodule SuperWorker.ConfigLoader.ConfigLoaderWorkloadTest do
  @moduledoc """
  Tagged (`:workload`) ConfigLoader workload: boot a large
  config-declared tree (10 groups x 10 workers), verify reachability,
  and shut down cleanly. Run with `mix test --only workload`.
  """

  use ExUnit.Case, async: false

  alias SuperWorker.ConfigLoader.Bootstrap
  alias SuperWorker.Supervisor, as: Sup

  @moduletag capture_log: true, workload: true

  @tag timeout: 60_000
  test "boots a 100-worker declared tree and shuts down cleanly" do
    sup_id = :"workload_boot_#{System.unique_integer([:positive])}"

    groups =
      for g <- 1..10 do
        workers =
          for w <- 1..10 do
            %{mfa: {MyTest, :loop, [:"bw_#{g}_#{w}"]}, options: [id: :"bw_#{g}_#{w}"]}
          end

        %{
          type: :group,
          id: :"boot_g#{g}",
          options: [restart_strategy: :one_for_one],
          workers: workers
        }
      end

    assert {:ok, pid} =
             Bootstrap.start_supervisor(%{
               options: [id: sup_id, link: false, num_partitions: 2],
               children: groups
             })

    assert is_pid(pid)

    WaitUntil.wait_until(
      fn ->
        Enum.all?(1..10, fn g ->
          match?({:ok, 10}, Sup.count_workers_in_group(sup_id, :"boot_g#{g}"))
        end)
      end,
      timeout: 30_000,
      message: "all 10 groups have 10 workers"
    )

    for g <- [1, 5, 10] do
      assert :ok = Sup.send_to_group_worker(sup_id, :"boot_g#{g}", :"bw_#{g}_1", {:ping, self()})
      assert_receive {:pong, _pid}, 2_000
    end

    assert :ok = Sup.stop(sup_id)

    WaitUntil.wait_until(fn -> not Sup.running?(sup_id) end,
      timeout: 30_000,
      message: "workload supervisor stopped"
    )
  end
end
