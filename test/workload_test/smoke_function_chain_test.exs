defmodule SuperWorker.FunctionChain.SmokeWorkloadTest do
  @moduledoc """
  Default-tier smoke workload for FunctionChain at moderate step/branch
  counts; the tagged tier is covered by the supervisor workload suites.
  """

  use ExUnit.Case, async: true

  alias SuperWorker.FunctionChain, as: FC

  @tag timeout: 30_000
  test "a 100-step chain computes the folded result" do
    chain =
      Enum.reduce(1..100, FC.new(), fn i, acc ->
        FC.add(acc, :"step_#{i}", fn n -> {:ok, n + 1} end)
      end)

    assert {:ok, 100} = FC.run(chain, 0)
  end

  @tag timeout: 30_000
  test "20 parallel branches all contribute" do
    branches =
      for i <- 1..20 do
        sub = FC.new() |> FC.add(:"branch_#{i}", fn n -> {:ok, n + i} end)
        {:"branch_#{i}", sub}
      end

    chain = FC.new() |> FC.add_parallel(:fan, branches, join: :list)
    assert {:ok, results} = FC.run(chain, 0)
    assert Enum.sort(results) == Enum.to_list(1..20)
  end
end
