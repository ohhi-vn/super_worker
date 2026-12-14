defmodule SuperWorker.Pool.ErrorContractsTest do
  # Regression tests for improve-error-handling-and-tests (pool findings).
  use ExUnit.Case, async: false

  alias SuperWorker.Pool
  alias SuperWorker.Pool.FunctionChain, as: ChainWorker

  @moduletag :capture_log

  describe "Pool.validate/1 standardized shapes" do
    test "missing name" do
      assert {:error, {:invalid_options, {:missing, :name}}} = Pool.validate([])
    end

    test "invalid name" do
      assert {:error, {:invalid_options, {:name, "not-an-atom"}}} =
               Pool.validate(name: "not-an-atom", task: fn x -> x end)
    end

    test "invalid size" do
      assert {:error, {:invalid_options, {:size, 0}}} =
               Pool.validate(name: :p, task: fn x -> x end, size: 0)
    end

    test "both task and worker" do
      assert {:error, {:invalid_options, {:task, _}}} =
               Pool.validate(name: :p, task: fn x -> x end, worker: ChainWorker)
    end

    test "no task or worker" do
      assert {:error, {:invalid_options, {:task, nil}}} = Pool.validate(name: :p)
    end

    test "invalid routing" do
      assert {:error, {:invalid_options, {:routing, :bogus}}} =
               Pool.validate(name: :p, task: fn x -> x end, routing: :bogus)
    end

    test "invalid circuit breaker thresholds" do
      assert {:error, {:invalid_options, _}} =
               Pool.validate(
                 name: :p,
                 task: fn x -> x end,
                 circuit_breaker: [failure_threshold: 0]
               )

      assert {:error, {:invalid_options, _}} =
               Pool.validate(
                 name: :p,
                 task: fn x -> x end,
                 circuit_breaker: [reset_timeout: -1]
               )
    end

    test "invalid middleware" do
      assert {:error, {:invalid_options, {:middleware, [NotAModule]}}} =
               Pool.validate(name: :p, task: fn x -> x end, middleware: [NotAModule])
    end
  end

  describe "Pool.start_link/1 surfaces the standardized shape" do
    test "missing name starts nothing" do
      assert {:error, {:invalid_options, {:missing, :name}}} =
               Pool.start_link(task: fn x -> x end)
    end
  end

  describe "Pool.FunctionChain worker init shapes" do
    test "missing chain" do
      assert {:error, {:invalid_options, {:missing, :chain}}} = ChainWorker.init([])
    end

    test "invalid chain" do
      assert {:error, {:invalid_options, {:chain, :not_a_chain}}} =
               ChainWorker.init(chain: :not_a_chain)
    end

    test "invalid run_opts" do
      chain = SuperWorker.FunctionChain.new()

      assert {:error, {:invalid_options, {:run_opts, :bad}}} =
               ChainWorker.init(chain: chain, run_opts: :bad)
    end

    test "invalid on_error" do
      chain = SuperWorker.FunctionChain.new()

      assert {:error, {:invalid_options, {:on_error, :boom}}} =
               ChainWorker.init(chain: chain, on_error: :boom)
    end

    test "non-keyword opts" do
      assert {:error, {:invalid_options, {:invalid_worker_opts, "nope"}}} =
               ChainWorker.init("nope")
    end
  end

  describe "expected failures do not crash the caller" do
    test "run/info/stop on a missing pool return error tuples" do
      name = :"missing_pool_#{System.unique_integer([:positive])}"
      assert {:error, :pool_not_found} = Pool.run(name, :job)
      assert {:error, :pool_not_found} = Pool.info(name)
      assert {:error, :not_running} = Pool.stop(name)
    end
  end
end
