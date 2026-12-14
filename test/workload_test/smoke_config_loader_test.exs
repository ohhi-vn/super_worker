defmodule SuperWorker.ConfigLoader.SmokeWorkloadTest do
  @moduledoc """
  Default-tier smoke workload for ConfigLoader boot: a small
  config-declared tree that boots, serves, and shuts down cleanly.
  """

  use ExUnit.Case, async: false

  alias SuperWorker.ConfigLoader.Bootstrap
  alias SuperWorker.Supervisor, as: Sup

  @moduletag :capture_log

  @tag timeout: 30_000
  test "boots a small declared tree, reaches workers, shuts down" do
    sup_id = :"smoke_boot_#{System.unique_integer([:positive])}"

    groups =
      for g <- 1..2 do
        workers =
          for w <- 1..3 do
            %{mfa: {MyTest, :loop, [:"w_#{g}_#{w}"]}, options: [id: :"w_#{g}_#{w}"]}
          end

        %{
          type: :group,
          id: :"smoke_g#{g}",
          options: [restart_strategy: :one_for_one],
          workers: workers
        }
      end

    assert {:ok, pid} =
             Bootstrap.start_supervisor(%{
               options: [id: sup_id, link: false, num_partitions: 1],
               children: groups
             })

    assert is_pid(pid)

    WaitUntil.wait_until(
      fn ->
        match?({:ok, 3}, Sup.count_workers_in_group(sup_id, :smoke_g1)) and
          match?({:ok, 3}, Sup.count_workers_in_group(sup_id, :smoke_g2))
      end,
      message: "both smoke groups have 3 workers"
    )

    assert :ok = Sup.send_to_group_worker(sup_id, :smoke_g2, :w_2_1, {:ping, self()})
    assert_receive {:pong, _pid}, 2_000

    assert :ok = Sup.stop(sup_id)

    WaitUntil.wait_until(fn -> not Sup.running?(sup_id) end,
      message: "smoke supervisor stopped"
    )
  end
end
