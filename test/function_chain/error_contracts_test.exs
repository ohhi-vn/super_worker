defmodule SuperWorker.FunctionChain.ErrorContractsTest do
  # Regression tests for improve-error-handling-and-tests (function-chain findings).
  use ExUnit.Case, async: true

  alias SuperWorker.FunctionChain, as: FC

  describe "step throw/exit are normalized like raises by default" do
    test "a throwing step returns {:error, {:throw, reason}}" do
      chain = FC.new() |> FC.add(:t, fn _ -> throw(:thrown) end)
      assert {:error, {:throw, :thrown}} = FC.run(chain, 1)
    end

    test "an exiting step returns {:error, {:exit, reason}}" do
      chain = FC.new() |> FC.add(:t, fn _ -> exit(:boom_exit) end)
      assert {:error, {:exit, :boom_exit}} = FC.run(chain, 1)
    end

    test "throwing step honors return_context metadata" do
      chain = FC.new(return_context: true) |> FC.add(:t, fn _ -> throw(:thrown) end)

      assert {:error, {:throw, :thrown}, %{step: :t}} = FC.run(chain, 1)
    end

    test "rescue_exceptions: false still propagates throws and exits" do
      chain_throw =
        FC.new(rescue_exceptions: false) |> FC.add(:t, fn _ -> throw(:thrown) end)

      caught_throw =
        try do
          FC.run(chain_throw, 1)
          :no_throw
        catch
          :throw, value -> {:caught_throw, value}
        end

      assert caught_throw == {:caught_throw, :thrown}

      chain_exit =
        FC.new(rescue_exceptions: false) |> FC.add(:t, fn _ -> exit(:boom_exit) end)

      caught_exit =
        try do
          FC.run(chain_exit, 1)
          :no_exit
        catch
          :exit, value -> {:caught_exit, value}
        end

      assert caught_exit == {:caught_exit, :boom_exit}
    end
  end

  describe "predicate throw/exit" do
    test "a throwing when-predicate returns {:error, {:throw, reason}}" do
      chain =
        FC.new()
        |> FC.add(:s, fn v -> {:ok, v} end, when: fn _ -> throw(:pw) end)

      assert {:error, {:throw, :pw}} = FC.run(chain, 1)
    end

    test "an exiting unless-predicate returns {:error, {:exit, reason}}" do
      chain =
        FC.new()
        |> FC.add(:s, fn v -> {:ok, v} end, unless: fn _ -> exit(:uw) end)

      assert {:error, {:exit, :uw}} = FC.run(chain, 1)
    end

    test "a throwing on_skip replace fun returns the preserved kind" do
      chain =
        FC.new()
        |> FC.add(:s, fn v -> {:ok, v} end,
          when: fn _ -> false end,
          on_skip: {:replace, fn _ -> throw(:skip_throw) end}
        )

      assert {:error, {:throw, :skip_throw}} = FC.run(chain, 1)
    end
  end

  describe "parallel branches" do
    test "a throwing branch returns an error instead of killing the caller" do
      bad = FC.new() |> FC.add(:t, fn _ -> throw(:branch_throw) end)
      ok = FC.new() |> FC.add(:o, fn v -> {:ok, v} end)
      chain = FC.new() |> FC.add_parallel(:p, a: bad, b: ok)

      assert {:error, {:throw, :branch_throw}} = FC.run(chain, 1)
      assert Process.alive?(self())
    end

    test "an exiting branch returns an error instead of killing the caller" do
      bad = FC.new() |> FC.add(:t, fn _ -> exit(:branch_exit) end)
      ok = FC.new() |> FC.add(:o, fn v -> {:ok, v} end)
      chain = FC.new() |> FC.add_parallel(:p, a: bad, b: ok)

      assert {:error, {:exit, :branch_exit}} = FC.run(chain, 1)
    end

    test "a throwing join fun returns the preserved kind" do
      ok = FC.new() |> FC.add(:o, fn v -> {:ok, v} end)

      chain =
        FC.new()
        |> FC.add_parallel(:p, [a: ok], join: fn _results -> throw(:join_throw) end)

      assert {:error, {:throw, :join_throw}} = FC.run(chain, 1)
    end

    test "a raising join fun returns {:exception, _, _}" do
      ok = FC.new() |> FC.add(:o, fn v -> {:ok, v} end)

      chain =
        FC.new()
        |> FC.add_parallel(:p, [a: ok], join: fn _results -> raise "join boom" end)

      assert {:error, {:exception, %RuntimeError{message: "join boom"}, _}} = FC.run(chain, 1)
    end
  end

  describe "branch routing" do
    test "a throwing route predicate returns the preserved kind" do
      sub = FC.new() |> FC.add(:o, fn v -> {:ok, v} end)

      chain =
        FC.new()
        |> FC.add_branch(:b, [{fn _ -> throw(:route_throw) end, sub}])

      assert {:error, {:throw, :route_throw}} = FC.run(chain, 1)
    end
  end
end
