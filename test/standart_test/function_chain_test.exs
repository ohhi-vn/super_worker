defmodule SuperWorker.FunctionChainTest do
  use ExUnit.Case, async: true

  alias SuperWorker.FunctionChain, as: FC
  alias SuperWorker.FunctionChain.Store.ETS

  @moduletag :capture_log

  # ── Serial execution ──────────────────────────────────────────────────

  test "runs steps in order, threading results" do
    chain =
      FC.new()
      |> FC.add(:double, fn n -> {:ok, n * 2} end)
      |> FC.add(:inc, fn n -> {:ok, n + 1} end)

    assert {:ok, 11} = FC.run(chain, 5)
  end

  test "invokes MFA steps with value prepended to args" do
    chain = FC.new() |> FC.add(:sum, {__MODULE__, :add, [10]})

    assert {:ok, 15} = FC.run(chain, 5)
  end

  test "invokes fun with bound args" do
    chain = FC.new() |> FC.add(:sum, {&__MODULE__.add/2, [7]})

    assert {:ok, 12} = FC.run(chain, 5)
  end

  test "validates arity of fun_with_args at add time" do
    assert_raise ArgumentError, ~r/arity mismatch/, fn ->
      FC.new() |> FC.add(:bad, {&__MODULE__.add/2, [1, 2]})
    end
  end

  test "validates arity of exported MFA at add time" do
    assert_raise ArgumentError, ~r/arity mismatch/, fn ->
      FC.new() |> FC.add(:bad, {__MODULE__, :add, [1, 2]})
    end
  end

  test "raises on unrecognized fun_spec" do
    assert_raise ArgumentError, ~r/unrecognized fun_spec/, fn ->
      FC.new() |> FC.add(:bad, :not_a_fun_spec)
    end
  end

  test "unnamed steps get a generated id" do
    chain = FC.new() |> FC.add(fn n -> {:ok, n} end)

    assert [%{id: id}] = chain.steps
    assert is_reference(id)
  end

  test "3-argument named form without opts" do
    chain = FC.new() |> FC.add(:named, {__MODULE__, :add, [1]})

    assert [%{id: :named, args: [1]}] = chain.steps
    assert {:ok, 6} = FC.run(chain, 5)
  end

  # ── Error handling ────────────────────────────────────────────────────

  test ":halt stops the chain with {:error, reason}" do
    chain =
      FC.new()
      |> FC.add(:ok_step, fn n -> {:ok, n} end)
      |> FC.add(:fail, fn _ -> {:error, :boom} end)
      |> FC.add(:never, fn n -> {:ok, n} end)

    assert {:error, :boom} = FC.run(chain, 1)
  end

  test ":ignore forwards the previous value and continues" do
    chain =
      FC.new()
      |> FC.add(:first, fn n -> {:ok, n + 1} end)
      |> FC.add(:fail, fn _ -> {:error, :boom} end, on_error: :ignore)
      |> FC.add(:last, fn n -> {:ok, n * 10} end)

    assert {:ok, 20} = FC.run(chain, 1)
  end

  test ":ignore falls back to the chain default and can be overridden per step" do
    chain =
      FC.new(on_error: :ignore)
      |> FC.add(:fail, fn _ -> {:error, :boom} end)
      |> FC.add(:add, {__MODULE__, :add, [1]})

    assert {:ok, 2} = FC.run(chain, 1)
  end

  test "retry retries with the original input until success" do
    {:ok, counter} = Agent.start_link(fn -> 0 end)

    chain =
      FC.new()
      |> FC.add(
        :flaky,
        fn n ->
          Agent.update(counter, &(&1 + 1))

          if Agent.get(counter, & &1) < 3 do
            {:error, :transient}
          else
            {:ok, n + 100}
          end
        end,
        on_error: :retry,
        max_retries: 5,
        retry_delay: 0
      )

    assert {:ok, 101} = FC.run(chain, 1)
    assert 3 == Agent.get(counter, & &1)
  end

  test "retry exhaustion with on_retry_exhausted: :halt returns the error" do
    chain =
      FC.new()
      |> FC.add(:fail, fn _ -> {:error, :always} end, on_error: :retry, max_retries: 2)

    assert {:error, :always} = FC.run(chain, 1)
  end

  test "retry exhaustion with on_retry_exhausted: :ignore continues" do
    chain =
      FC.new()
      |> FC.add(:fail, fn _ -> {:error, :always} end,
        on_error: :retry,
        max_retries: 2,
        on_retry_exhausted: :ignore
      )
      |> FC.add(:add, {__MODULE__, :add, [1]})

    assert {:ok, 2} = FC.run(chain, 1)
  end

  test "invalid returns become {:error, {:invalid_return, value}}" do
    chain =
      FC.new(return_context: true)
      |> FC.add(:bad, fn _ -> :plain end)

    assert {:error, {:invalid_return, :plain}, %{step: :bad, attempts: 1}} = FC.run(chain, 1)
  end

  test "exceptions are rescued and normalized" do
    chain =
      FC.new(return_context: true)
      |> FC.add(:raise, fn _ -> raise "boom" end)

    assert {:error, {:exception, %RuntimeError{message: "boom"}, _stack}, %{step: :raise}} =
             FC.run(chain, 1)
  end

  test "exceptions can propagate with rescue_exceptions: false" do
    chain =
      FC.new(rescue_exceptions: false)
      |> FC.add(:raise, fn _ -> raise "boom" end)

    assert_raise RuntimeError, "boom", fn -> FC.run(chain, 1) end
  end

  test "return_context: false (default) returns 2-tuple errors" do
    chain = FC.new() |> FC.add(:fail, fn _ -> {:error, :boom} end)

    assert {:error, :boom} = FC.run(chain, 1)
  end

  test "return_context: true includes step context" do
    chain =
      FC.new(return_context: true)
      |> FC.add(:a, fn n -> {:ok, n} end)
      |> FC.add(:fail, fn _ -> {:error, :boom} end)

    assert {:error, :boom, %{step: :fail, index: 1, attempts: 1}} =
             FC.run(chain, 1)
  end

  # ── Conditional skipping ──────────────────────────────────────────────

  test "when: skips the step and passes the value through" do
    chain =
      FC.new()
      |> FC.add(:add, {__MODULE__, :add, [1]}, when: &(&1 > 0))
      |> FC.add(:double, fn n -> {:ok, n * 2} end)

    assert {:ok, 6} = FC.run(chain, 2)
    assert {:ok, 0} = FC.run(chain, 0)
  end

  test "unless: skips when predicate is truthy" do
    chain =
      FC.new()
      |> FC.add(:add, {__MODULE__, :add, [1]}, unless: &(&1 > 0))

    assert {:ok, 1} = FC.run(chain, 0)
    assert {:ok, 1} = FC.run(chain, 1)
  end

  test "on_skip: :replace substitutes the output" do
    chain =
      FC.new()
      |> FC.add(:add, {__MODULE__, :add, [1]},
        when: fn n -> n > 0 end,
        on_skip: {:replace, fn _ -> :replaced end}
      )

    assert {:ok, :replaced} = FC.run(chain, -1)
  end

  test "on_skip: :error flows through the normal on_error path" do
    chain =
      FC.new(return_context: true)
      |> FC.add(:add, {__MODULE__, :add, [1]}, when: fn n -> n > 0 end, on_skip: :error)

    assert {:error, {:step_skipped, :add}, %{step: :add}} = FC.run(chain, -1)
  end

  test "a raising predicate is rescued like a raising step" do
    chain =
      FC.new(return_context: true)
      |> FC.add(:add, {__MODULE__, :add, [1]}, when: fn _ -> raise "bad predicate" end)

    assert {:error, {:exception, %RuntimeError{message: "bad predicate"}, _}, %{step: :add}} =
             FC.run(chain, 1)
  end

  test "setting both :when and :unless raises at add time" do
    assert_raise ArgumentError, ~r/cannot define both/, fn ->
      FC.new()
      |> FC.add(:bad, fn n -> {:ok, n} end,
        when: fn _ -> true end,
        unless: fn _ -> false end
      )
    end
  end

  # ── Argument overrides ────────────────────────────────────────────────

  test "build-time override_args replaces args and keeps the original chain" do
    base = FC.new() |> FC.add(:add, {__MODULE__, :add, [1]})

    variant = FC.override_args(base, :add, [100])
    assert {:ok, 6} = FC.run(base, 5)
    assert {:ok, 105} = FC.run(variant, 5)
  end

  test "run-time arg_overrides do not mutate the chain" do
    chain = FC.new() |> FC.add(:add, {__MODULE__, :add, [1]})

    assert {:ok, 105} = FC.run(chain, 5, arg_overrides: %{add: {:replace, [100]}})
    assert {:ok, 6} = FC.run(chain, 5)
  end

  test "bare list override is shorthand for :replace" do
    chain = FC.new() |> FC.add(:add, {__MODULE__, :add, [1]})

    assert {:ok, 105} = FC.run(chain, 5, arg_overrides: %{add: [100]})
  end

  test ":merge strategy merges keyword args with override winning" do
    chain =
      FC.new()
      |> FC.add(:opts, {__MODULE__, :opts, [a: 1, b: 2]})

    assert {:ok, [a: 1, b: 3]} =
             FC.run(chain, 0, arg_overrides: %{opts: {:merge, [b: 3]}})
  end

  test ":merge falls back to :replace when either side is not a keyword list" do
    chain = FC.new() |> FC.add(:add, {__MODULE__, :add, [1]})

    assert {:ok, 105} = FC.run(chain, 5, arg_overrides: %{add: {:merge, [100]}})
  end

  test "unknown override keys are ignored, never raise" do
    chain = FC.new() |> FC.add(:add, {__MODULE__, :add, [1]})

    assert {:ok, 6} = FC.run(chain, 5, arg_overrides: %{unknown_step: [99], add: {:replace, [1]}})
  end

  test "dynamic markers: {:context, key} and {:call, fun}" do
    chain =
      FC.new()
      |> FC.add(
        :charge,
        {__MODULE__, :charge,
         [gateway: {:context, :gateway}, key: {:call, fn ctx -> ctx.request_id end}]}
      )

    assert {:ok, %{gateway: :stripe_test, key: "req-1", amount: 5}} =
             FC.run(chain, 5, context: %{gateway: :stripe_test, request_id: "req-1"})
  end

  test "dynamic marker {:from_step, step_id} resolves a prior step's result" do
    chain =
      FC.new()
      |> FC.add(:first, fn n -> {:ok, n * 2} end)
      |> FC.add(:second, {__MODULE__, :add, [{:from_step, :first}]})

    assert {:ok, 20} = FC.run(chain, 5)
  end

  test "dynamic markers resolve after runtime overrides" do
    chain =
      FC.new() |> FC.add(:charge2, {__MODULE__, :charge2, [gateway: {:context, :gateway}]})

    assert {:ok, %{gateway: :adyen, amount: 5}} =
             FC.run(chain, 5,
               context: %{gateway: :stripe_test},
               arg_overrides: %{charge2: {:merge, [gateway: :adyen]}}
             )
  end

  # ── Parallel execution ────────────────────────────────────────────────

  test "parallel fan-out joins as a list by default" do
    chain =
      FC.new()
      |> FC.add_parallel(:fanout, [
        {:double, FC.new() |> FC.add(:double, fn n -> {:ok, n * 2} end)},
        {:inc, FC.new() |> FC.add(:inc, fn n -> {:ok, n + 1} end)}
      ])

    assert {:ok, [10, 6]} = FC.run(chain, 5)
  end

  test "parallel join: :map keys results by branch id" do
    chain =
      FC.new()
      |> FC.add_parallel(
        :fanout,
        [
          {:double, FC.new() |> FC.add(:double, fn n -> {:ok, n * 2} end)},
          {:inc, FC.new() |> FC.add(:inc, fn n -> {:ok, n + 1} end)}
        ],
        join: :map
      )

    assert {:ok, %{double: 10, inc: 6}} = FC.run(chain, 5)
  end

  test "parallel join with a custom function" do
    chain =
      FC.new()
      |> FC.add_parallel(
        :fanout,
        [
          {:a, FC.new() |> FC.add(:a, fn n -> {:ok, n} end)},
          {:b, FC.new() |> FC.add(:b, fn n -> {:ok, n} end)}
        ],
        join: fn results -> Enum.reduce(results, 0, fn {_, {:ok, v}}, acc -> acc + v end) end
      )

    assert {:ok, 10} = FC.run(chain, 5)
  end

  test "parallel with on_branch_error: :halt_all stops on first branch error" do
    chain =
      FC.new()
      |> FC.add_parallel(:fanout, [
        {:ok_branch, FC.new() |> FC.add(:a, fn n -> {:ok, n} end)},
        {:bad_branch, FC.new() |> FC.add(:b, fn _ -> {:error, :branch_boom} end)}
      ])

    assert {:error, :branch_boom} = FC.run(chain, 5)
  end

  test "parallel with on_branch_error: :ignore_failed drops failed branches" do
    chain =
      FC.new()
      |> FC.add_parallel(
        :fanout,
        [
          {:ok_branch, FC.new() |> FC.add(:a, fn n -> {:ok, n} end)},
          {:bad_branch, FC.new() |> FC.add(:b, fn _ -> {:error, :branch_boom} end)}
        ],
        on_branch_error: :ignore_failed
      )

    assert {:ok, [5]} = FC.run(chain, 5)
  end

  test "parallel with on_branch_error: :collect_errors gathers all branch errors" do
    chain =
      FC.new()
      |> FC.add_parallel(
        :fanout,
        [
          {:bad1, FC.new() |> FC.add(:a, fn _ -> {:error, :e1} end)},
          {:bad2, FC.new() |> FC.add(:b, fn _ -> {:error, :e2} end)}
        ],
        on_branch_error: :collect_errors
      )

    assert {:error, {:branch_errors, %{bad1: :e1, bad2: :e2}}} = FC.run(chain, 5)
  end

  test "parallel step failures halt the chain with context" do
    chain =
      FC.new(return_context: true)
      |> FC.add_parallel(:fanout, [
        {:bad, FC.new() |> FC.add(:b, fn _ -> {:error, :boom} end)}
      ])
      |> FC.add(:never, fn n -> {:ok, n} end)

    assert {:error, :boom, %{step: :fanout, index: 0}} = FC.run(chain, 5)
  end

  # ── Branch execution ──────────────────────────────────────────────────

  test "branch routes exclusively on the first matching predicate" do
    big = FC.new() |> FC.add(:big, fn n -> {:ok, {:big, n}} end)
    small = FC.new() |> FC.add(:small, fn n -> {:ok, {:small, n}} end)

    chain =
      FC.new()
      |> FC.add_branch(:route, [
        {&(&1 > 10), big},
        {&(&1 > 0), small}
      ])

    assert {:ok, {:big, 100}} = FC.run(chain, 100)
    assert {:ok, {:small, 5}} = FC.run(chain, 5)
  end

  test "branch :default runs when no route matches" do
    default = FC.new() |> FC.add(:default, fn n -> {:ok, {:default, n}} end)

    chain =
      FC.new()
      |> FC.add_branch(:route, [{fn _ -> false end, FC.new()}], default: default)

    assert {:ok, {:default, 5}} = FC.run(chain, 5)
  end

  test "branch with no match and no default fails" do
    chain =
      FC.new(return_context: true)
      |> FC.add_branch(:route, [{fn _ -> false end, FC.new()}])

    assert {:error, {:no_matching_branch, 5}, %{step: :route}} = FC.run(chain, 5)
  end

  test "invalid add_branch routes raise at build time" do
    assert_raise ArgumentError, ~r/invalid branch route/, fn ->
      FC.new() |> FC.add_branch(:route, [:not_a_route])
    end
  end

  # ── Logging / Telemetry ───────────────────────────────────────────────

  test "emits telemetry events when enabled" do
    {:ok, collector} = Agent.start_link(fn -> [] end)
    ref = make_ref()

    :telemetry.attach(
      "fc-test-#{inspect(ref)}",
      [:function_chain, :run, :start],
      fn _event, _measurements, meta, _ ->
        Agent.update(collector, &[meta | &1])
      end,
      nil
    )

    on_exit(fn -> :telemetry.detach("fc-test-#{inspect(ref)}") end)

    chain =
      FC.new(telemetry: true)
      |> FC.add(:a, fn n -> {:ok, n} end)
      |> FC.add(:b, fn _ -> {:error, :boom} end)

    assert {:error, :boom} = FC.run(chain, 1)

    metas = Agent.get(collector, & &1)
    assert [%{chain_id: id, run_id: _} | _] = metas
    assert id == chain.id
  end

  test "telemetry can be enabled per step" do
    {:ok, collector} = Agent.start_link(fn -> [] end)
    ref = make_ref()

    :telemetry.attach(
      "fc-step-test-#{inspect(ref)}",
      [:function_chain, :step, :start],
      fn _event, _measurements, meta, _ ->
        Agent.update(collector, &[meta | &1])
      end,
      nil
    )

    on_exit(fn -> :telemetry.detach("fc-step-test-#{inspect(ref)}") end)

    chain =
      FC.new()
      |> FC.add(:a, fn n -> {:ok, n} end)
      |> FC.add(:b, fn n -> {:ok, n} end, telemetry: true)

    assert {:ok, _} = FC.run(chain, 1)

    assert [%{step_id: :b} | _] = Agent.get(collector, & &1)
  end

  test "disabled telemetry emits nothing" do
    {:ok, collector} = Agent.start_link(fn -> [] end)
    ref = make_ref()

    :telemetry.attach(
      "fc-off-test-#{inspect(ref)}",
      [:function_chain, :step, :start],
      fn _event, _measurements, _meta, _ -> Agent.update(collector, &[true | &1]) end,
      nil
    )

    on_exit(fn -> :telemetry.detach("fc-off-test-#{inspect(ref)}") end)

    chain = FC.new() |> FC.add(:a, fn n -> {:ok, n} end)
    assert {:ok, _} = FC.run(chain, 1)

    assert [] == Agent.get(collector, & &1)
  end

  # ── Persistence / resume ──────────────────────────────────────────────

  test "checkpoint written on halt, resume continues, deleted on success" do
    run_id = "resume-#{System.unique_integer([:positive])}"
    {:ok, gate} = Agent.start_link(fn -> :fail end)

    chain =
      FC.new()
      |> FC.add(:first, {__MODULE__, :add, [1]})
      |> FC.add(:guarded, {__MODULE__, :guarded, []}, on_error: :halt, args: [gate: gate])
      |> FC.add(:last, {__MODULE__, :mul10, []})

    assert {:error, :gate_closed} = FC.run(chain, 1, store: ETS, run_id: run_id)

    assert {:ok, %FC.Checkpoint{} = cp} = ETS.get(run_id)
    assert cp.step_index == 1
    assert cp.input_at_failure == 2
    assert cp.failed_reason == :gate_closed

    Agent.update(gate, fn _ -> :pass end)
    assert {:ok, 20} = FC.resume(chain, run_id: run_id, store: ETS)
    assert {:error, :not_found} = ETS.get(run_id)
  end

  test "resume mid-retry continues from the recorded attempt count" do
    run_id = "retry-resume-#{System.unique_integer([:positive])}"
    {:ok, counter} = Agent.start_link(fn -> 0 end)

    chain =
      FC.new()
      |> FC.add(:flaky, {__MODULE__, :flaky, [counter]},
        on_error: :retry,
        max_retries: 2
      )

    assert {:error, :still_failing} = FC.run(chain, 1, store: ETS, run_id: run_id)

    # 1 initial + 2 retries = 3 attempts, all failures so far.
    assert 3 == Agent.get(counter, & &1)
    assert {:ok, %FC.Checkpoint{attempt_count: 3}} = ETS.get(run_id)

    Agent.update(counter, fn _ -> 100 end)
    # Remaining budget is exhausted on resume, so the run still halts —
    # but no further invocation happens beyond the recorded attempts.
    assert {:error, :still_failing} = FC.resume(chain, run_id: run_id, store: ETS)
    assert 100 == Agent.get(counter, & &1)
    assert {:ok, %FC.Checkpoint{attempt_count: 3}} = ETS.get(run_id)
  end

  test "resume without a checkpoint returns an error" do
    chain = FC.new() |> FC.add(:a, fn n -> {:ok, n} end)

    assert {:error, {:no_checkpoint, :nope}} =
             FC.resume(chain, run_id: :nope, store: ETS)
  end

  test "resume raises for chains with non-MFA steps" do
    run_id = "closure-#{System.unique_integer([:positive])}"
    {:ok, gate} = Agent.start_link(fn -> :fail end)

    chain =
      FC.new()
      |> FC.add(:guarded, {__MODULE__, :guarded, []}, args: [gate: gate])
      |> FC.add(:closure, fn n -> {:ok, n} end)

    assert {:error, :gate_closed} = FC.run(chain, 1, store: ETS, run_id: run_id)

    assert_raise FC.NotResumableError, ~r/non-MFA steps/, fn ->
      FC.resume(chain, run_id: run_id, store: ETS)
    end
  end

  test "resume raises for nested non-MFA steps without a resolver" do
    run_id = "nested-closure-#{System.unique_integer([:positive])}"
    {:ok, gate} = Agent.start_link(fn -> :fail end)

    chain =
      FC.new()
      |> FC.add(:ok_mfa, {__MODULE__, :add, [1]})
      |> FC.add_parallel(:fanout, [
        {:branch, FC.new() |> FC.add(:closure, fn n -> {:ok, n} end)}
      ])
      |> FC.add(:guarded, {__MODULE__, :guarded, []}, args: [gate: gate])

    assert {:error, :gate_closed} = FC.run(chain, 1, store: ETS, run_id: run_id)

    assert_raise FC.NotResumableError, ~r/non-MFA steps \[:fanout, :closure\]/, fn ->
      FC.resume(chain, run_id: run_id, store: ETS)
    end
  end

  test "resume with :step_resolver rebuilds closure steps to MFA" do
    run_id = "resolver-#{System.unique_integer([:positive])}"
    {:ok, gate} = Agent.start_link(fn -> :fail end)

    chain =
      FC.new()
      |> FC.add(:first, {__MODULE__, :add, [1]})
      |> FC.add(:guarded, {__MODULE__, :guarded, []}, args: [gate: gate])
      |> FC.add(:closure, fn n -> {:ok, n + 100} end)

    assert {:error, :gate_closed} = FC.run(chain, 1, store: ETS, run_id: run_id)

    Agent.update(gate, fn _ -> :pass end)

    assert {:ok, 102} =
             FC.resume(chain,
               run_id: run_id,
               store: ETS,
               step_resolver: fn
                 :closure -> {__MODULE__, :add, [100]}
                 _ -> nil
               end
             )
  end

  test "resume with :step_resolver rebuilds nested parallel closures" do
    run_id = "nested-resolver-#{System.unique_integer([:positive])}"
    {:ok, gate} = Agent.start_link(fn -> :fail end)

    chain =
      FC.new()
      |> FC.add(:ok_mfa, {__MODULE__, :add, [1]})
      |> FC.add_parallel(:fanout, [
        {:closed, FC.new() |> FC.add(:closure, fn n -> {:ok, n * 3} end)},
        {:mfa, FC.new() |> FC.add(:inc, {__MODULE__, :add, [1]})}
      ])
      |> FC.add(:guarded, {__MODULE__, :guarded, []}, args: [gate: gate])

    assert {:error, :gate_closed} = FC.run(chain, 2, store: ETS, run_id: run_id)

    Agent.update(gate, fn _ -> :pass end)

    assert {:ok, [9, 4]} =
             FC.resume(chain,
               run_id: run_id,
               store: ETS,
               step_resolver: fn
                 :closure -> {__MODULE__, :triple, []}
                 _ -> nil
               end
             )
  end

  test "resume raises when :step_resolver returns an invalid fun_spec" do
    run_id = "bad-resolver-#{System.unique_integer([:positive])}"
    {:ok, gate} = Agent.start_link(fn -> :fail end)

    chain =
      FC.new()
      |> FC.add(:guarded, {__MODULE__, :guarded, []}, args: [gate: gate])
      |> FC.add(:closure, fn n -> {:ok, n} end)

    assert {:error, :gate_closed} = FC.run(chain, 1, store: ETS, run_id: run_id)

    assert_raise FC.NotResumableError, ~r/did not return a valid MFA/, fn ->
      FC.resume(chain, run_id: run_id, store: ETS, step_resolver: fn _ -> :not_an_mfa end)
    end
  end

  test "resume raises when :step_resolver is not a fun/1" do
    run_id = "fun-resolver-#{System.unique_integer([:positive])}"
    {:ok, gate} = Agent.start_link(fn -> :fail end)

    chain =
      FC.new()
      |> FC.add(:guarded, {__MODULE__, :guarded, []}, args: [gate: gate])
      |> FC.add(:closure, fn n -> {:ok, n} end)

    assert {:error, :gate_closed} = FC.run(chain, 1, store: ETS, run_id: run_id)

    assert_raise FC.NotResumableError, ~r/:step_resolver must be a fun\/1/, fn ->
      FC.resume(chain, run_id: run_id, store: ETS, step_resolver: :not_a_fun)
    end
  end

  test "no store configured means no checkpointing overhead" do
    chain = FC.new() |> FC.add(:fail, fn _ -> {:error, :boom} end)

    assert {:error, :boom} = FC.run(chain, 1, store: nil)
    assert {:error, :not_found} = ETS.get("never-written")
  end

  # ── Store.ETS ─────────────────────────────────────────────────────────

  test "ETS store put/get/delete" do
    ETS.ensure_table!()
    run_id = "ets-#{System.unique_integer([:positive])}"
    cp = %FC.Checkpoint{run_id: run_id, step_index: 2}

    assert :ok = ETS.put(cp)
    assert {:ok, ^cp} = ETS.get(run_id)
    assert :ok = ETS.delete(run_id)
    assert {:error, :not_found} = ETS.get(run_id)
  end

  # ── Coverage: build-time validation ─────────────────────────────────────

  test "add_parallel rejects a malformed branch entry" do
    assert_raise ArgumentError, ~r/invalid parallel branch/, fn ->
      FC.add_parallel(FC.new(), :fan, [:not_a_branch])
    end
  end

  test "add_parallel rejects an invalid join" do
    assert_raise ArgumentError, ~r/invalid join/, fn ->
      FC.add_parallel(FC.new(), :fan, [], join: :bogus)
    end
  end

  test "add_parallel rejects an invalid on_branch_error" do
    assert_raise ArgumentError, ~r/invalid on_branch_error/, fn ->
      FC.add_parallel(FC.new(), :fan, [], on_branch_error: :bogus)
    end
  end

  test "add rejects an invalid on_error strategy and on_skip policy" do
    assert_raise ArgumentError, ~r/invalid on_error strategy/, fn ->
      FC.add(FC.new(), :s, fn n -> {:ok, n} end, on_error: :bogus)
    end

    assert_raise ArgumentError, ~r/invalid on_skip policy/, fn ->
      FC.add(FC.new(), :s, fn n -> {:ok, n} end, on_skip: :bogus)
    end
  end

  test "named add with an unrecognized fun_spec raises from classify!" do
    assert_raise ArgumentError, ~r/unrecognized fun_spec: :bogus_spec/, fn ->
      FC.add(FC.new(), :s, :bogus_spec, [])
    end
  end

  test "MFA step naming a nonexistent function still builds (arity unverifiable)" do
    chain = FC.add(FC.new(), :s, {__MODULE__, :definitely_not_here, [1]})
    assert %FC{steps: [%FC.Step{id: :s}]} = chain
  end

  test "override_args leaves non-matching steps untouched" do
    base =
      FC.new()
      |> FC.add(:a, {__MODULE__, :add, [1]})
      |> FC.add(:b, {__MODULE__, :add, [10]})

    variant = FC.override_args(base, :b, [100])

    assert {:ok, 16} = FC.run(base, 5)
    assert {:ok, 106} = FC.run(variant, 5)
  end

  # ── Coverage: arg resolution failures ───────────────────────────────────

  test "retry counts a failing arg resolver as an attempt and then exhausts" do
    chain =
      FC.new(return_context: true)
      |> FC.add(:add, {__MODULE__, :add, [{:call, fn _ctx -> raise "ctx boom" end}]},
        on_error: :retry,
        max_retries: 1
      )

    assert {:error, {:exception, %RuntimeError{message: "ctx boom"}, _stack}, %{step: :add}} =
             FC.run(chain, 1)
  end

  test "a throwing arg resolver is normalized to {:throw, _}" do
    chain =
      FC.new(return_context: true)
      |> FC.add(:add, {__MODULE__, :add, [{:call, fn _ctx -> throw(:arg_ball) end}]})

    assert {:error, {:throw, :arg_ball}, %{step: :add}} = FC.run(chain, 1)
  end

  test "plain {:context, key} and {:call, fun/2} markers resolve" do
    context_chain =
      FC.new() |> FC.add(:add, {__MODULE__, :add, [{:context, :extra}]})

    assert {:ok, 5} = FC.run(context_chain, 2, context: %{extra: 3})

    call_chain =
      FC.new()
      |> FC.add(:add, {__MODULE__, :add, [{:call, fn value, ctx -> value + ctx.extra end}]})

    assert {:ok, 7} = FC.run(call_chain, 2, context: %{extra: 3})
  end

  test "keyword-pair {:from_step, _} and {:call, fun/2} markers resolve in place" do
    from_step_chain =
      FC.new()
      |> FC.add(:first, fn _ -> {:ok, :stripe} end)
      |> FC.add(:charge, {__MODULE__, :charge, [gateway: {:from_step, :first}, key: "k"]})

    assert {:ok, %{gateway: :stripe, key: "k", amount: :stripe}} =
             FC.run(from_step_chain, 5)

    call_chain =
      FC.new()
      |> FC.add(
        :charge2,
        {__MODULE__, :charge2, [gateway: {:call, fn value, ctx -> ctx.gw <> "-#{value}" end}]}
      )

    assert {:ok, %{gateway: "stripe-5", amount: 5}} =
             FC.run(call_chain, 5, context: %{gw: "stripe"})
  end

  test "an invalid runtime arg override keeps the base args and warns" do
    chain = FC.new() |> FC.add(:add, {__MODULE__, :add, [1]})

    log =
      ExUnit.CaptureLog.capture_log(fn ->
        assert {:ok, 6} = FC.run(chain, 5, arg_overrides: %{add: 12_345})
      end)

    assert log =~ "invalid arg override"
  end

  test "unmatched arg_overrides warn when chain logging is on" do
    chain = FC.new(log: true) |> FC.add(:add, {__MODULE__, :add, [1]})

    log =
      ExUnit.CaptureLog.capture_log(fn ->
        assert {:ok, 6} = FC.run(chain, 5, arg_overrides: %{unknown_step: [99]})
      end)

    assert log =~ "unmatched arg_overrides keys [:unknown_step]"
  end

  test "log: true runs steps through the debug logging path" do
    # Logger.debug lines execute (and are dropped at the test env's
    # :warning level unless captured); assert the run result only.
    chain = FC.new(log: true) |> FC.add(:inc, fn n -> {:ok, n + 1} end)

    assert {:ok, 6} = FC.run(chain, 5)
  end

  # ── Coverage: parallel joins and branch failures ────────────────────────

  test "parallel join :map with on_branch_error: :ignore_failed drops failures" do
    chain =
      FC.new()
      |> FC.add_parallel(
        :fanout,
        [
          {:ok_branch, FC.new() |> FC.add(:a, fn n -> {:ok, n} end)},
          {:bad_branch, FC.new() |> FC.add(:b, fn _ -> {:error, :boom} end)}
        ],
        join: :map,
        on_branch_error: :ignore_failed
      )

    assert {:ok, %{ok_branch: 5}} = FC.run(chain, 5)
  end

  test "parallel join :map with on_branch_error: :collect_errors reports per-branch errors" do
    chain =
      FC.new()
      |> FC.add_parallel(
        :fanout,
        [
          {:ok_branch, FC.new() |> FC.add(:a, fn n -> {:ok, n} end)},
          {:bad_branch, FC.new() |> FC.add(:b, fn _ -> {:error, :boom} end)}
        ],
        join: :map,
        on_branch_error: :collect_errors
      )

    assert {:ok, %{ok_branch: 5, bad_branch: {:error, :boom}}} = FC.run(chain, 5)
  end

  test "parallel join :map with :halt_all returns the first branch error" do
    chain =
      FC.new()
      |> FC.add_parallel(
        :fanout,
        [
          {:ok_branch, FC.new() |> FC.add(:a, fn n -> {:ok, n} end)},
          {:bad_branch, FC.new() |> FC.add(:b, fn _ -> {:error, :boom} end)}
        ],
        join: :map
      )

    assert {:error, :boom} = FC.run(chain, 5)
  end

  test "parallel join :list with :collect_errors succeeds when all branches succeed" do
    chain =
      FC.new()
      |> FC.add_parallel(
        :fanout,
        [
          {:a, FC.new() |> FC.add(:a, fn n -> {:ok, n} end)},
          {:b, FC.new() |> FC.add(:b, fn n -> {:ok, n * 2} end)}
        ],
        on_branch_error: :collect_errors
      )

    assert {:ok, [5, 10]} = FC.run(chain, 5)
  end

  test "custom parallel join returning {:error, _} fails the step with that reason" do
    chain =
      FC.new()
      |> FC.add_parallel(:fanout, [{:a, FC.new() |> FC.add(:a, fn n -> {:ok, n} end)}],
        join: fn _results -> {:error, :joined_bad} end
      )

    assert {:error, :joined_bad} = FC.run(chain, 5)
  end

  test "custom parallel join that raises or throws is normalized" do
    raising =
      FC.new()
      |> FC.add_parallel(:fan, [{:a, FC.new() |> FC.add(:a, fn n -> {:ok, n} end)}],
        join: fn _ -> raise "join boom" end
      )

    assert {:error, {:exception, %RuntimeError{message: "join boom"}, _stack}} =
             FC.run(raising, 5)

    throwing =
      FC.new()
      |> FC.add_parallel(:fan, [{:a, FC.new() |> FC.add(:a, fn n -> {:ok, n} end)}],
        join: fn _ -> throw(:join_ball) end
      )

    assert {:error, {:throw, :join_ball}} = FC.run(throwing, 5)
  end

  test "parallel branch that dies untrappably surfaces as {:branch_exit, reason}" do
    # Trap the killed task's exit signal so the stream yields {:exit, _}
    # instead of killing this linked test process.
    Process.flag(:trap_exit, true)

    chain =
      FC.new()
      |> FC.add_parallel(:fanout, [
        {:dying,
         FC.new()
         |> FC.add(:dying, fn _n ->
           Process.exit(self(), :kill)
           {:ok, :never}
         end)}
      ])

    assert {:error, {:branch_exit, :killed}} = FC.run(chain, 5)
  end

  test "parallel branch raising (sub-chain rescue off) is rescued per branch" do
    sub = FC.new(rescue_exceptions: false) |> FC.add(:boom, fn _ -> raise "branch boom" end)
    chain = FC.new() |> FC.add_parallel(:fanout, [{:bad, sub}])

    assert {:error, {:exception, %RuntimeError{message: "branch boom"}, _stack}} =
             FC.run(chain, 5)
  end

  test "parallel branch throwing (sub-chain rescue off) is caught per branch" do
    sub = FC.new(rescue_exceptions: false) |> FC.add(:ball, fn _ -> throw(:branch_ball) end)
    chain = FC.new() |> FC.add_parallel(:fanout, [{:bad, sub}])

    assert {:error, {:throw, :branch_ball}} = FC.run(chain, 5)
  end

  # ── Coverage: branch sub-run normalization ──────────────────────────────

  test "routed sub-chain failure (2-tuple and context 3-tuple) reaches the caller" do
    plain =
      FC.new()
      |> FC.add_branch(:route, [
        {fn _ -> true end, FC.new() |> FC.add(:bad, fn _ -> {:error, :sub_boom} end)}
      ])

    assert {:error, :sub_boom} = FC.run(plain, 5)

    contextual =
      FC.new()
      |> FC.add_branch(:route, [
        {fn _ -> true end,
         FC.new(return_context: true) |> FC.add(:bad, fn _ -> {:error, :sub_boom} end)}
      ])

    assert {:error, :sub_boom} = FC.run(contextual, 5)
  end

  test "routed sub-chain raise/throw is normalized by the parent's rescue setting" do
    raising_sub =
      FC.new(rescue_exceptions: false) |> FC.add(:boom, fn _ -> raise "route boom" end)

    chain = FC.new() |> FC.add_branch(:route, [{fn _ -> true end, raising_sub}])
    assert {:error, {:exception, %RuntimeError{message: "route boom"}, _stack}} = FC.run(chain, 5)

    throwing_sub =
      FC.new(rescue_exceptions: false) |> FC.add(:ball, fn _ -> throw(:route_ball) end)

    chain2 = FC.new() |> FC.add_branch(:route, [{fn _ -> true end, throwing_sub}])
    assert {:error, {:throw, :route_ball}} = FC.run(chain2, 5)
  end

  test "routed sub-chain raise/throw propagates when the parent does not rescue" do
    raising_sub =
      FC.new(rescue_exceptions: false) |> FC.add(:boom, fn _ -> raise "route boom" end)

    chain =
      FC.new(rescue_exceptions: false)
      |> FC.add_branch(:route, [{fn _ -> true end, raising_sub}])

    assert_raise RuntimeError, "route boom", fn -> FC.run(chain, 5) end

    throwing_sub =
      FC.new(rescue_exceptions: false) |> FC.add(:ball, fn _ -> throw(:route_ball) end)

    chain2 =
      FC.new(rescue_exceptions: false)
      |> FC.add_branch(:route, [{fn _ -> true end, throwing_sub}])

    result =
      try do
        FC.run(chain2, 5)
        :no_throw
      catch
        :throw, value -> {:thrown, value}
      end

    assert {:thrown, :route_ball} = result
  end

  # ── Coverage: on_skip {:replace, _} failures ───────────────────────────

  test "on_skip replace that raises flows through the error path" do
    chain =
      FC.new(return_context: true)
      |> FC.add(:add, {__MODULE__, :add, [1]},
        when: fn _ -> false end,
        on_skip: {:replace, fn _ -> raise "replace boom" end}
      )

    assert {:error, {:exception, %RuntimeError{message: "replace boom"}, _stack}, %{step: :add}} =
             FC.run(chain, 5)
  end

  test "on_skip replace that throws flows through the error path" do
    chain =
      FC.new(return_context: true)
      |> FC.add(:add, {__MODULE__, :add, [1]},
        when: fn _ -> false end,
        on_skip: {:replace, fn _ -> throw(:replace_ball) end}
      )

    assert {:error, {:throw, :replace_ball}, %{step: :add}} = FC.run(chain, 5)
  end

  # ── Coverage: tracing and checkpoint-store failure ──────────────────────

  test "tracing emits start/end spans for the run, steps and parallel fan-out" do
    recorder = SuperWorker.FunctionChainTest.SpanRecorder
    :persistent_term.put({__MODULE__, :span_recorder}, self())
    on_exit(fn -> :persistent_term.erase({__MODULE__, :span_recorder}) end)

    chain =
      FC.new(tracing: recorder)
      |> FC.add(:inc, fn n -> {:ok, n + 1} end)
      |> FC.add_parallel(:fan, [
        {:a, FC.new() |> FC.add(:a, fn n -> {:ok, n} end)}
      ])

    assert {:ok, [6]} = FC.run(chain, 5)

    assert_received {:fc_span, :start, "function_chain.run", _meta}
    assert_received {:fc_span, :start, "function_chain.step.:inc", _meta}
    assert_received {:fc_span, :start, "function_chain.parallel.:fan", _meta}
    assert_received {:fc_span, :end, "function_chain.step.:inc", %{result: :ok}}
  end

  test "a failing checkpoint store is logged and does not mask the run error" do
    chain = FC.new() |> FC.add(:fail, fn _ -> {:error, :boom} end)

    log =
      ExUnit.CaptureLog.capture_log(fn ->
        assert {:error, :boom} =
                 FC.run(chain, 1, store: SuperWorker.FunctionChainTest.FailingStore)
      end)

    assert log =~ "failed to store checkpoint"
  end

  test "resume through a branch step resolves closure sub-steps via :step_resolver" do
    {:ok, gate} = Agent.start_link(fn -> :fail end)
    run_id = "branch-resume-#{System.unique_integer([:positive])}"

    branch_sub = FC.new() |> FC.add(:closure_step, fn n -> {:ok, n + 1} end)

    chain =
      FC.new()
      |> FC.add(:guarded, {__MODULE__, :guarded, []}, on_error: :halt, args: [gate: gate])
      |> FC.add_branch(:route, [{fn _ -> true end, branch_sub}])
      |> FC.add(:last, {__MODULE__, :mul10, []})

    assert {:error, :gate_closed} = FC.run(chain, 1, store: ETS, run_id: run_id)

    assert_raise SuperWorker.FunctionChain.NotResumableError, ~r/:route/, fn ->
      FC.resume(chain, run_id: run_id, store: ETS)
    end

    Agent.update(gate, fn _ -> :pass end)

    resolver = fn
      :closure_step -> {__MODULE__, :add, [1]}
      other -> raise "unexpected resolver call for #{inspect(other)}"
    end

    assert {:ok, 20} = FC.resume(chain, run_id: run_id, store: ETS, step_resolver: resolver)
  end

  test "branch step ids (incl. routed/default sub-steps) are tracked in step_ids" do
    routed = FC.new() |> FC.add(:routed_step, {__MODULE__, :add, [1]})
    default = FC.new() |> FC.add(:default_step, {__MODULE__, :add, [2]})

    chain =
      FC.new(log: true)
      |> FC.add_branch(:route, [{fn _ -> true end, routed}], default: default)

    assert MapSet.member?(chain.step_ids, :route)
    assert MapSet.member?(chain.step_ids, :routed_step)
    assert MapSet.member?(chain.step_ids, :default_step)

    log =
      ExUnit.CaptureLog.capture_log(fn ->
        assert {:ok, 105} =
                 FC.run(chain, 5, arg_overrides: %{routed_step: {:replace, [100]}})
      end)

    refute log =~ "unmatched arg_overrides"
  end

  test "resume resumability check walks branch routes and a nil default" do
    {:ok, gate} = Agent.start_link(fn -> :fail end)
    run_id = "branch-resume-nil-#{System.unique_integer([:positive])}"

    mfa_sub = FC.new() |> FC.add(:mfa_routed, {__MODULE__, :add, [1]})

    chain =
      FC.new()
      |> FC.add(:guarded, {__MODULE__, :guarded, []}, on_error: :halt, args: [gate: gate])
      |> FC.add_branch(:route, [{fn _ -> true end, mfa_sub}])
      |> FC.add(:closure_tail, fn n -> {:ok, n} end)

    assert {:error, :gate_closed} = FC.run(chain, 1, store: ETS, run_id: run_id)

    # Routes are MFA-only and default is nil, so the branch itself is
    # resumable; the trailing closure step is what blocks resume.
    assert_raise SuperWorker.FunctionChain.NotResumableError, ~r/:closure_tail/, fn ->
      FC.resume(chain, run_id: run_id, store: ETS)
    end
  end

  # ── Test helpers ──────────────────────────────────────────────────────

  def add(value, extra), do: {:ok, value + extra}

  def opts(_value, {:a, a}, {:b, b}), do: {:ok, [a: a, b: b]}

  def charge(value, {:gateway, gateway}, {:key, key}) do
    {:ok, %{amount: value, gateway: gateway, key: key}}
  end

  def charge2(value, {:gateway, gateway}) do
    {:ok, %{gateway: gateway, amount: value}}
  end

  def guarded(value, {:gate, gate}) do
    case Agent.get(gate, & &1) do
      :pass -> {:ok, value}
      _ -> {:error, :gate_closed}
    end
  end

  def mul10(value), do: {:ok, value * 10}

  def triple(value), do: {:ok, value * 3}

  def flaky(_value, counter) do
    Agent.update(counter, &(&1 + 1))
    {:error, :still_failing}
  end
end
