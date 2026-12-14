defmodule SuperWorker.Pool.SmokeWorkloadTest do
  @moduledoc """
  Default-tier smoke workload for the Pool: small concurrent load that
  runs in plain `mix test`. Larger pool workload lives in
  `pool_workers_test.exs` under the `:workload` tag.
  """

  use ExUnit.Case, async: false

  alias SuperWorker.Pool

  @moduletag :capture_log

  setup do
    name = TestPool.unique_name()

    {:ok, _} =
      Pool.start_link(name: name, task: fn job -> {:done, job} end, size: 4, partitions: 2)

    %{name: name}
  end

  @tag timeout: 30_000
  test "20 concurrent jobs all complete", %{name: name} do
    results =
      1..20
      |> Task.async_stream(fn job -> Pool.run(name, job) end, max_concurrency: 10)
      |> Enum.map(fn {:ok, result} -> result end)

    assert Enum.sort(results) == Enum.map(1..20, &{:ok, {:done, &1}}) |> Enum.sort()
    assert :ok = Pool.stop(name)
  end
end
