defmodule SuperWorker.FunctionChain.ExecutorTest do
  use ExUnit.Case, async: true

  alias SuperWorker.FunctionChain, as: FC
  alias SuperWorker.FunctionChain.Executor

  describe "run/3 exception normalization" do
    test "a raising step (rescue_exceptions: false) becomes {:error, {:exception, _}}" do
      chain =
        FC.new(rescue_exceptions: false)
        |> FC.add(:boom, fn _ -> raise "executor boom" end)

      assert {:error, {:exception, %RuntimeError{message: "executor boom"}}} =
               Executor.run(chain, [], 1)
    end

    test "an exiting step (rescue_exceptions: false) becomes {:error, {:exit, reason}}" do
      chain =
        FC.new(rescue_exceptions: false)
        |> FC.add(:bye, fn _ -> exit(:executor_bye) end)

      assert {:error, {:exit, :executor_bye}} = Executor.run(chain, [], 1)
    end

    test "runs fun/0 chain specs with fun/1 run-opts resolvers" do
      chain = FC.new() |> FC.add(:inc, fn n -> {:ok, n + 1} end)

      assert {:ok, 2} = Executor.run(fn -> chain end, fn _input -> [] end, 1)
    end
  end

  describe "drop_meta/1" do
    test "drops failure metadata while preserving the complete reason" do
      reason = {:failed, %{step: :save}}
      assert Executor.drop_meta({:error, reason, %{context: :private}}) === {:error, reason}
    end

    test "preserves plain errors" do
      result = {:error, {:failed, %{step: :save}}}
      assert Executor.drop_meta(result) === result
    end

    test "preserves successful values including nested error tuples" do
      result = {:ok, {:error, :value, %{context: :data}}}
      assert Executor.drop_meta(result) === result
    end

    test "preserves other values" do
      for value <- [nil, :ok, %{}, {:ok, :value, :metadata}, {:error, :reason, :meta, :extra}] do
        assert Executor.drop_meta(value) === value
      end
    end
  end
end
