#!/usr/bin/env elixir
# Reproducible performance benchmark suite for SuperWorker.
#
# Run (quick tier):  mix run benchmarks/perf_suite.exs
# Run (full tier):   mix run benchmarks/perf_suite.exs -- full
# Run one section:   mix run benchmarks/perf_suite.exs -- only supervisor
#                    sections: internal | supervisor | pool | function_chain | config_loader
# Optional Benchee cross-check for internal per-op scenarios:
#                    mix run benchmarks/perf_suite.exs -- only internal --benchee
#
# Protocol (see benchmarks/BASELINE.md): same-machine medians of repeated
# runs, completion-synchronized (no fixed sleeps before assertions), setup
# outside measured regions or named as its own scenario. Opt-in only:
# nothing here runs under `mix test`.

require Logger
Logger.configure(level: :warning)

alias SuperWorker.FunctionChain, as: FC
alias SuperWorker.FunctionChain.Store.ETS, as: CheckpointStore
alias SuperWorker.Pool
alias SuperWorker.Supervisor, as: Sup
alias SuperWorker.Supervisor.{Db, MapQueue}
alias SuperWorker.ConfigLoader.Bootstrap

defmodule PerfBenchWorkers do
  @moduledoc false

  # Loop worker used for group/standalone/config scenarios: answers pings so
  # scenarios can synchronize on drained replies instead of sleeping.
  def loop do
    receive do
      {:bench_ping, ref, from} ->
        send(from, {:bench_pong, ref, self()})
        loop()

      _other ->
        loop()
    end
  end

  def chain_task(data), do: {:next, data}

  # FunctionChain MFA steps (checkpoint/resume must be MFA to be resumable).
  def inc(value, extra), do: {:ok, value + extra}

  def guarded(value, {:gate, gate}) do
    if Agent.get(gate, & &1) == :pass, do: {:ok, value}, else: {:error, :gate_closed}
  end

  def mul10(value), do: {:ok, value * 10}
end

defmodule PerfBench do
  @moduledoc false

  @poll_interval_ms 10

  def unique_id(prefix) when is_atom(prefix) do
    :"#{prefix}_#{System.unique_integer([:positive])}"
  end

  def unique_name(prefix) when is_binary(prefix) do
    :"#{prefix}_#{System.unique_integer([:positive])}"
  end

  # Bounded deadline polling on observable state (workload-testing pattern).
  # Raises naming the condition and last observed value on timeout.
  def wait_until(fun, label, timeout_ms \\ 30_000) do
    deadline = System.monotonic_time(:millisecond) + timeout_ms
    poll(fun, label, deadline, timeout_ms)
  end

  defp poll(fun, label, deadline, timeout_ms) do
    case fun.() do
      value when value not in [nil, false] ->
        value

      last ->
        if System.monotonic_time(:millisecond) >= deadline do
          raise "wait_until timed out after #{timeout_ms}ms waiting for #{label}; " <>
                  "last observed value: #{inspect(last)}"
        end

        Process.sleep(@poll_interval_ms)
        poll(fun, label, deadline, timeout_ms)
    end
  end

  # Count `n` already-sent notifications ({tag, ref, _}) arriving in this
  # process mailbox. Completion synchronization without sleeps-as-guesses:
  # waits for real drained work, bounded by a deadline.
  def count_notifications(tag, ref, n, timeout_ms \\ 60_000) do
    deadline = System.monotonic_time(:millisecond) + timeout_ms
    count_loop(tag, ref, n, deadline)
  end

  defp count_loop(_tag, _ref, 0, _deadline), do: :ok

  defp count_loop(tag, ref, remaining, deadline) do
    left = deadline - System.monotonic_time(:millisecond)

    if left <= 0 do
      raise "timed out waiting for #{remaining} more #{inspect(tag)} notifications"
    end

    receive do
      {^tag, ^ref, _} -> count_loop(tag, ref, remaining - 1, deadline)
    after
      left -> raise "timed out waiting for #{remaining} more #{inspect(tag)} notifications"
    end
  end

  def flush_notifications(tag) do
    receive do
      {^tag, _, _} -> flush_notifications(tag)
    after
      0 -> :ok
    end
  end

  def median(values) do
    sorted = Enum.sort(values)
    Enum.at(sorted, div(length(sorted), 2))
  end

  # Time `fun` on each of `repeats` runs; print and return the median elapsed µs.
  def bench(label, scale, unit, repeats, fun) when is_function(fun, 0) do
    values =
      for _ <- 1..repeats do
        {elapsed_us, _result} = :timer.tc(fun)
        elapsed_us
      end

    report(label, scale, unit, repeats, median(values), values)
  end

  # Median of elapsed-µs values returned by `fun` itself — for scenarios
  # whose setup must happen before the timed region inside each repetition.
  def bench_value(label, scale, unit, repeats, fun) when is_function(fun, 0) do
    values = for _ <- 1..repeats, do: fun.()
    report(label, scale, unit, repeats, median(values), values)
  end

  defp report(label, scale, unit, repeats, median_us, values) do
    spread =
      case values do
        [] -> ""
        _ -> "min=#{Enum.min(values)} max=#{Enum.max(values)}"
      end

    IO.puts("| #{label} | #{scale} | #{median_us} | µs (#{unit}) | #{repeats} | #{spread} |")

    median_us
  end

  # Send APIs in this library return either `:ok` or `{:ok, :sent}`
  # depending on the path; accept both, fail loudly on anything else.
  def expect_sent!(:ok), do: :ok
  def expect_sent!({:ok, _sent}), do: :ok
  def expect_sent!(other), do: raise("expected a sent result, got: #{inspect(other)}")

  def stop_supervisor(sup_id) do
    if Sup.running?(sup_id) do
      try do
        Sup.stop(sup_id)
      catch
        :exit, _ -> :ok
      end
    end

    :ok
  end

  def env_header(tier) do
    otp = :erlang.system_info(:otp_release) |> List.to_string()

    commit =
      case System.cmd("git", ["rev-parse", "--short", "HEAD"], stderr_to_stdout: true) do
        {out, 0} -> String.trim(out)
        _ -> "unknown"
      end

    IO.puts("Tier: #{tier}")
    IO.puts("Machine: #{inspect(:os.type())} schedulers=#{System.schedulers_online()}")
    IO.puts("Elixir: #{System.version()} OTP: #{otp} commit: #{commit}")
    IO.puts("| Scenario | Scale | Median | Unit | Repeats | Spread |")
    IO.puts("|---|---|---|---|---|---|")
  end
end

# ---------------------------------------------------------------------------
# Tier / section selection
# ---------------------------------------------------------------------------

argv = System.argv()
full? = "full" in argv
tier = if full?, do: "full", else: "quick"
only = if idx = Enum.find_index(argv, &(&1 == "only")), do: Enum.at(argv, idx + 1)
benchee? = "--benchee" in argv

repeats = if full?, do: 5, else: 3

run_section = fn name -> is_nil(only) or only == name end

PerfBench.env_header(tier)
IO.puts("\n## Internal (Db / MapQueue)\n")

# ---------------------------------------------------------------------------
# Internal per-op scenarios (setup outside measured regions)
# ---------------------------------------------------------------------------

if run_section.("internal") do
  {db_sizes, lookup_batch} = if full?, do: {[1_000, 10_000], 20_000}, else: {[100, 1_000], 2_000}

  for size <- db_sizes do
    table = Db.init(PerfBench.unique_id(:perf_db))
    refs = for _ <- 1..size, do: make_ref()
    parent = {:group, :bench_group}

    Enum.zip(refs, 1..size)
    |> Enum.each(fn {ref, id} -> Db.put_new_worker(table, ref, id, parent, self()) end)

    PerfBench.bench(
      "db_get_worker_by_id",
      "table=#{size} batch=#{lookup_batch}",
      "batch",
      repeats,
      fn ->
        for k <- 1..lookup_batch do
          {:ok, _} = Db.get_worker_by_id(table, rem(k, size) + 1, parent)
        end

        :ok
      end
    )

    PerfBench.bench(
      "db_get_worker_by_ref",
      "table=#{size} batch=#{lookup_batch}",
      "batch",
      repeats,
      fn ->
        for ref <- refs, _ <- 1..div(lookup_batch, size) do
          {:ok, _} = Db.get_worker(table, ref)
        end

        :ok
      end
    )

    pids_batch = if full?, do: 200, else: 100

    PerfBench.bench(
      "db_get_worker_pids_by_parent",
      "table=#{size} batch=#{pids_batch}",
      "batch",
      repeats,
      fn ->
        for _ <- 1..pids_batch do
          {:ok, pids} = Db.get_worker_pids_by_parent(table, parent)
          ^size = length(pids)
        end

        :ok
      end
    )

    put_batch = if full?, do: 2_000, else: 500

    PerfBench.bench(
      "db_put_worker_restart_path",
      "table=#{size} batch=#{put_batch}",
      "batch",
      repeats,
      fn ->
        for _ <- 1..put_batch do
          true = Db.put_worker(table, make_ref(), 1, parent, self())
        end

        :ok
      end
    )

    if benchee? and size == hd(db_sizes) do
      # Cross-check with Benchee (memory/reductions) on the smaller table.
      IO.puts("\nBenchee cross-check (Db lookup, table=#{size}):")

      Benchee.run(
        %{
          "Db.get_worker_by_id x1000" => fn ->
            for k <- 1..1_000, do: Db.get_worker_by_id(table, rem(k, size) + 1, parent)
          end,
          "Db.get_worker x1000" => fn ->
            for ref <- Enum.take(refs, 1_000), do: Db.get_worker(table, ref)
          end
        },
        time: 2,
        memory_time: 1,
        reduction_time: 1
      )
    end

    :ets.delete(table)
  end

  queue_sizes = if full?, do: [1_000, 10_000], else: [100, 1_000]
  mq_batch = if full?, do: 10_000, else: 2_000

  for qsize <- queue_sizes do
    PerfBench.bench_value(
      "mapqueue_add",
      "prefill=#{qsize} batch=#{mq_batch}",
      "batch",
      repeats,
      fn ->
        queue = MapQueue.new(:bench_queue, queue_length: qsize + mq_batch)

        queue =
          Enum.reduce(1..qsize, queue, fn i, q ->
            {:ok, q, _id} = MapQueue.add(q, i)
            q
          end)

        {elapsed_us, _queue} =
          :timer.tc(fn ->
            Enum.reduce(1..mq_batch, queue, fn i, q ->
              {:ok, q, _id} = MapQueue.add(q, i)
              q
            end)
          end)

        elapsed_us
      end
    )

    PerfBench.bench_value(
      "mapqueue_remove",
      "prefill=#{qsize} batch=#{qsize}",
      "batch",
      repeats,
      fn ->
        queue = MapQueue.new(:bench_queue, queue_length: qsize + 1)

        {queue, ids} =
          Enum.reduce(1..qsize, {queue, []}, fn i, {q, ids} ->
            {:ok, q, id} = MapQueue.add(q, i)
            {q, [id | ids]}
          end)

        {elapsed_us, _queue} =
          :timer.tc(fn ->
            Enum.reduce(ids, queue, fn id, q ->
              {:ok, q} = MapQueue.remove(q, id)
              q
            end)
          end)

        elapsed_us
      end
    )
  end
end

# ---------------------------------------------------------------------------
# Supervisor scenarios
# ---------------------------------------------------------------------------

if run_section.("supervisor") do
  IO.puts("\n## Supervisor\n")

  for partitions <- if(full?, do: [1, 8], else: [1, 4]) do
    PerfBench.bench(
      "supervisor_start_stop",
      "partitions=#{partitions}",
      "start+stop",
      repeats,
      fn ->
        sup_id = PerfBench.unique_id(:perf_sup)
        {:ok, _} = Sup.start_with_config(link: false, id: sup_id, num_partitions: partitions)
        PerfBench.stop_supervisor(sup_id)
        :ok
      end
    )
  end

  for n_workers <- if(full?, do: [200, 1_000], else: [20, 200]) do
    PerfBench.bench_value(
      "supervisor_add_standalone_workers",
      "workers=#{n_workers}",
      "add all",
      repeats,
      fn ->
        sup_id = PerfBench.unique_id(:perf_sup)
        {:ok, _} = Sup.start_with_config(link: false, id: sup_id, num_partitions: 1)

        {elapsed_us, :ok} =
          :timer.tc(fn ->
            for i <- 1..n_workers do
              {:ok, _} =
                Sup.add_standalone_worker(sup_id, fn -> PerfBenchWorkers.loop() end, id: i)
            end

            :ok
          end)

        PerfBench.stop_supervisor(sup_id)
        elapsed_us
      end
    )
  end

  # Group scenarios: broadcast / direct / random at two worker scales.
  group_scales = if full?, do: [50, 500], else: [10, 100]
  group_burst = if full?, do: 100, else: 50

  for worker_count <- group_scales do
    sup_id = PerfBench.unique_id(:perf_sup)
    gid = :bench_group
    {:ok, _} = Sup.start_with_config(link: false, id: sup_id, num_partitions: 1)
    {:ok, _} = Sup.add_group(sup_id, id: gid, restart_strategy: :one_for_one)

    for i <- 1..worker_count do
      {:ok, _} =
        Sup.add_group_worker(sup_id, gid, fn -> PerfBenchWorkers.loop() end, id: i)
    end

    PerfBench.wait_until(
      fn -> match?({:ok, ^worker_count}, Sup.count_workers_in_group(sup_id, gid)) end,
      "group has #{worker_count} workers"
    )

    drain = fn ref, expected ->
      PerfBench.count_notifications(:bench_pong, ref, expected)
      PerfBench.flush_notifications(:bench_pong)
    end

    PerfBench.bench(
      "group_broadcast",
      "workers=#{worker_count} broadcasts=#{group_burst}",
      "burst",
      repeats,
      fn ->
        ref = make_ref()

        for _ <- 1..group_burst do
          PerfBench.expect_sent!(Sup.broadcast_to_group(sup_id, gid, {:bench_ping, ref, self()}))
        end

        drain.(ref, group_burst * worker_count)
        :ok
      end
    )

    PerfBench.bench(
      "group_direct_send",
      "workers=#{worker_count} sends=#{group_burst * 4}",
      "burst",
      repeats,
      fn ->
        ref = make_ref()

        for k <- 1..(group_burst * 4) do
          PerfBench.expect_sent!(
            Sup.send_to_group_worker(
              sup_id,
              gid,
              rem(k, worker_count) + 1,
              {:bench_ping, ref, self()}
            )
          )
        end

        drain.(ref, group_burst * 4)
        :ok
      end
    )

    PerfBench.bench(
      "group_random_send",
      "workers=#{worker_count} sends=#{group_burst * 4}",
      "burst",
      repeats,
      fn ->
        ref = make_ref()

        for _ <- 1..(group_burst * 4) do
          PerfBench.expect_sent!(
            Sup.send_to_group_random(sup_id, gid, {:bench_ping, ref, self()})
          )
        end

        drain.(ref, group_burst * 4)
        :ok
      end
    )

    PerfBench.stop_supervisor(sup_id)
  end

  # Standalone direct send at two worker scales.
  for worker_count <- group_scales do
    sup_id = PerfBench.unique_id(:perf_sup)
    {:ok, _} = Sup.start_with_config(link: false, id: sup_id, num_partitions: 1)

    for i <- 1..worker_count do
      {:ok, _} =
        Sup.add_standalone_worker(sup_id, fn -> PerfBenchWorkers.loop() end, id: i)
    end

    PerfBench.wait_until(
      fn -> match?({:ok, _pid}, Sup.get_pid_standalone_worker(sup_id, worker_count)) end,
      "last standalone worker registered"
    )

    sends = group_burst * 4

    PerfBench.bench(
      "standalone_direct_send",
      "workers=#{worker_count} sends=#{sends}",
      "burst",
      repeats,
      fn ->
        ref = make_ref()

        for k <- 1..sends do
          PerfBench.expect_sent!(
            Sup.send_to_standalone_worker(
              sup_id,
              rem(k, worker_count) + 1,
              {:bench_ping, ref, self()}
            )
          )
        end

        PerfBench.count_notifications(:bench_pong, ref, sends)
        PerfBench.flush_notifications(:bench_pong)
        :ok
      end
    )

    PerfBench.stop_supervisor(sup_id)
  end

  # Chain add-worker scaling (fresh chain per repetition, adds are the timed region).
  for n_nodes <- if(full?, do: [500, 1_000], else: [100, 500]) do
    PerfBench.bench_value("chain_add_workers", "nodes=#{n_nodes}", "add all", repeats, fn ->
      sup_id = PerfBench.unique_id(:perf_sup)
      {:ok, _} = Sup.start_with_config(link: false, id: sup_id, num_partitions: 1)
      chain_id = :bench_chain

      {:ok, _} =
        Sup.add_chain(sup_id, id: chain_id, restart_strategy: :one_for_one, queue_length: 100)

      {elapsed_us, :ok} =
        :timer.tc(fn ->
          for i <- 1..n_nodes do
            {:ok, _} =
              Sup.add_chain_worker(sup_id, chain_id, fn data -> {:next, data} end, id: i)
          end

          :ok
        end)

      PerfBench.stop_supervisor(sup_id)
      elapsed_us
    end)
  end

  # Chain drain throughput: time from first submit until the last
  # finished_callback notification arrives (no sleeps).
  for n_msgs <- if(full?, do: [10_000, 50_000], else: [2_000, 10_000]) do
    sup_id = PerfBench.unique_id(:perf_sup)
    {:ok, _} = Sup.start_with_config(link: false, id: sup_id, num_partitions: 1)
    chain_id = :bench_chain
    bench_pid = self()
    callback_ref = make_ref()

    done_fun = fn _result -> send(bench_pid, {:bench_chain_done, callback_ref, :done}) end

    {:ok, _} =
      Sup.add_chain(sup_id,
        id: chain_id,
        restart_strategy: :one_for_one,
        queue_length: 10_000,
        finished_callback: {:fun, done_fun}
      )

    for i <- 1..3 do
      {:ok, _} =
        Sup.add_chain_worker(sup_id, chain_id, fn data -> {:next, data + 1} end, id: i)
    end

    chain_repeats = if full?, do: 3, else: repeats

    PerfBench.bench(
      "chain_drain_throughput",
      "messages=#{n_msgs} nodes=3",
      "drain all",
      chain_repeats,
      fn ->
        for i <- 1..n_msgs, do: Sup.send_to_chain(sup_id, chain_id, i)
        PerfBench.count_notifications(:bench_chain_done, callback_ref, n_msgs, 120_000)
        :ok
      end
    )

    PerfBench.stop_supervisor(sup_id)
  end
end

# ---------------------------------------------------------------------------
# Pool scenarios
# ---------------------------------------------------------------------------

if run_section.("pool") do
  IO.puts("\n## Pool\n")

  pool_configs =
    if full?,
      do: [{200, 4, 16}, {2_000, 4, 16}, {2_000, 1, 4}],
      else: [{200, 2, 4}, {1_000, 2, 8}, {1_000, 1, 4}]

  for {jobs, partitions, size} <- pool_configs do
    name = PerfBench.unique_name("PerfPool")

    {:ok, _} =
      Pool.start_link(
        name: name,
        task: fn job -> {:done, job} end,
        size: size,
        partitions: partitions
      )

    PerfBench.bench(
      "pool_run_sequential",
      "jobs=#{jobs} partitions=#{partitions} size=#{size}",
      "batch",
      repeats,
      fn ->
        for job <- 1..jobs do
          {:ok, {:done, ^job}} = Pool.run(name, job)
        end

        :ok
      end
    )

    PerfBench.bench(
      "pool_run_async_submit_and_await",
      "jobs=#{jobs} partitions=#{partitions} size=#{size}",
      "batch",
      repeats,
      fn ->
        refs =
          for job <- 1..jobs do
            {:ok, ref} = Pool.run_async(name, job)
            ref
          end

        Enum.each(refs, fn ref -> {:ok, _} = Pool.await(ref) end)
        :ok
      end
    )

    Pool.stop(name)
  end

  # Cast throughput with on_result drain.
  for {jobs, partitions, size} <- Enum.take(pool_configs, 1) do
    name = PerfBench.unique_name("PerfPoolCast")
    bench_pid = self()
    cast_ref = make_ref()

    on_result = fn job, _outcome -> send(bench_pid, {:bench_pong, cast_ref, job}) end

    {:ok, _} =
      Pool.start_link(
        name: name,
        task: fn job -> {:done, job} end,
        size: size,
        partitions: partitions,
        on_result: on_result
      )

    PerfBench.bench(
      "pool_cast",
      "jobs=#{jobs} partitions=#{partitions} size=#{size}",
      "cast burst",
      repeats,
      fn ->
        for job <- 1..jobs, do: :ok = Pool.cast(name, job)
        PerfBench.count_notifications(:bench_pong, cast_ref, jobs)
        PerfBench.flush_notifications(:bench_pong)
        :ok
      end
    )

    Pool.stop(name)
  end

  # Overload rejection promptness: fresh pool per repetition.
  PerfBench.bench_value(
    "pool_overload_rejection",
    "size=1 partitions=1 max_queue=2",
    "one rejected submit",
    repeats,
    fn ->
      name = PerfBench.unique_name("PerfPoolOverload")
      {:ok, executed} = Agent.start_link(fn -> 0 end)

      task = fn _job ->
        Agent.update(executed, &(&1 + 1))
        Process.sleep(300)
        :done
      end

      {:ok, _} = Pool.start_link(name: name, task: task, size: 1, partitions: 1, max_queue: 2)

      # Fill deterministically: submit until the pool itself says overloaded.
      fill = fn ->
        Enum.reduce_while(1..50, :filled, fn _i, _acc ->
          case Pool.run_async(name, :filler) do
            {:ok, _ref} -> {:cont, :filled}
            {:error, :overloaded} -> {:halt, :filled}
          end
        end)
      end

      :filled = fill.()

      {elapsed_us, result} = :timer.tc(fn -> Pool.run_async(name, :extra) end)
      Pool.stop(name)
      Agent.stop(executed)

      if result != {:error, :overloaded} do
        raise "expected {:error, :overloaded}, got #{inspect(result)}"
      end

      elapsed_us
    end
  )
end

# ---------------------------------------------------------------------------
# FunctionChain scenarios
# ---------------------------------------------------------------------------

if run_section.("function_chain") do
  IO.puts("\n## FunctionChain\n")

  for steps <- if(full?, do: [100, 500], else: [10, 100]) do
    chain =
      Enum.reduce(1..steps, FC.new(), fn i, acc ->
        FC.add(acc, :"step_#{i}", fn n -> {:ok, n + 1} end)
      end)

    batch = if full?, do: 200, else: 1_000

    PerfBench.bench(
      "function_chain_sequential",
      "steps=#{steps} runs=#{batch}",
      "batch",
      repeats,
      fn ->
        for _ <- 1..batch do
          {:ok, ^steps} = FC.run(chain, 0)
        end

        :ok
      end
    )
  end

  for branches <- if(full?, do: [20, 100], else: [10, 50]) do
    branch_list =
      for i <- 1..branches do
        sub = FC.new() |> FC.add(:"branch_#{i}", fn n -> {:ok, n + i} end)
        {:"branch_#{i}", sub}
      end

    chain = FC.new() |> FC.add_parallel(:fan, branch_list, join: :list)
    batch = if full?, do: 100, else: 500

    PerfBench.bench(
      "function_chain_parallel",
      "branches=#{branches} runs=#{batch}",
      "batch",
      repeats,
      fn ->
        for _ <- 1..batch do
          {:ok, results} = FC.run(chain, 0)
          ^branches = length(results)
        end

        :ok
      end
    )
  end

  for sub_steps <- if(full?, do: [20, 100], else: [5, 50]) do
    big =
      Enum.reduce(1..sub_steps, FC.new(), fn i, acc ->
        FC.add(acc, :"big_#{i}", fn n -> {:ok, n + 1} end)
      end)

    small = FC.new() |> FC.add(:small, fn n -> {:ok, n} end)

    chain =
      FC.new()
      |> FC.add_branch(:route, [{&(&1 > 10), big}, {&(&1 > 0), small}])

    batch = if full?, do: 200, else: 1_000
    expected = 100 + sub_steps

    PerfBench.bench(
      "function_chain_branch",
      "sub_steps=#{sub_steps} runs=#{batch}",
      "batch",
      repeats,
      fn ->
        for _ <- 1..batch do
          {:ok, ^expected} = FC.run(chain, 100)
        end

        :ok
      end
    )
  end

  # Checkpoint/resume: setup (halted run) per repetition is outside the
  # timed region; only FC.resume/2 is timed.
  for steps <- if(full?, do: [20, 100], else: [10, 50]) do
    half = div(steps, 2)

    PerfBench.bench_value(
      "function_chain_checkpoint_resume",
      "steps=#{steps}",
      "one resume",
      repeats,
      fn ->
        {:ok, gate} = Agent.start_link(fn -> :fail end)
        run_id = "perf-resume-#{System.unique_integer([:positive])}"

        chain =
          FC.new()
          |> then(fn c ->
            Enum.reduce(1..half, c, fn i, acc ->
              FC.add(acc, :"pre_#{i}", {PerfBenchWorkers, :inc, [1]})
            end)
          end)
          |> FC.add(:guarded, {PerfBenchWorkers, :guarded, []},
            on_error: :halt,
            args: [gate: gate]
          )
          |> then(fn c ->
            Enum.reduce(1..half, c, fn i, acc ->
              FC.add(acc, :"post_#{i}", {PerfBenchWorkers, :inc, [1]})
            end)
          end)
          |> FC.add(:last, {PerfBenchWorkers, :mul10, []})

        {:error, :gate_closed} = FC.run(chain, 0, store: CheckpointStore, run_id: run_id)
        Agent.update(gate, fn _ -> :pass end)

        {elapsed_us, result} =
          :timer.tc(fn -> FC.resume(chain, run_id: run_id, store: CheckpointStore) end)

        Agent.stop(gate)
        {:ok, _} = result
        elapsed_us
      end
    )
  end
end

# ---------------------------------------------------------------------------
# ConfigLoader boot scenario
# ---------------------------------------------------------------------------

if run_section.("config_loader") do
  IO.puts("\n## ConfigLoader\n")

  configs =
    if full?,
      do: [{2, 10, 1}, {10, 50, 2}],
      else: [{2, 5, 1}, {5, 20, 1}]

  for {groups, workers_per_group, chains} <- configs do
    total_group_workers = groups * workers_per_group

    PerfBench.bench_value(
      "configloader_boot",
      "groups=#{groups}x#{workers_per_group} chains=#{chains}",
      "boot tree",
      repeats,
      fn ->
        sup_id = PerfBench.unique_id(:perf_boot)

        group_children =
          for g <- 1..groups do
            workers =
              for w <- 1..workers_per_group do
                %{
                  mfa: {PerfBenchWorkers, :loop, []},
                  options: [id: :"w_#{g}_#{w}"]
                }
              end

            %{
              type: :group,
              id: :"boot_g#{g}",
              options: [restart_strategy: :one_for_one],
              workers: workers
            }
          end

        chain_children =
          for c <- 1..chains do
            %{
              type: :chain,
              id: :"boot_c#{c}",
              options: [restart_strategy: :one_for_one, queue_length: 100],
              workers: [
                %{mfa: {PerfBenchWorkers, :chain_task, []}, options: [id: :"cw_#{c}"]}
              ]
            }
          end

        config = %{
          options: [id: sup_id, link: false, num_partitions: 1],
          children: group_children ++ chain_children
        }

        {elapsed_us, result} = :timer.tc(fn -> Bootstrap.start_supervisor(config) end)
        {:ok, _pid} = result

        # Reachability verification outside the timed region.
        PerfBench.wait_until(
          fn ->
            Enum.all?(1..groups, fn g ->
              match?({:ok, ^workers_per_group}, Sup.count_workers_in_group(sup_id, :"boot_g#{g}"))
            end)
          end,
          "all config groups at full worker count"
        )

        PerfBench.stop_supervisor(sup_id)

        if total_group_workers == 0, do: raise("empty config tree"), else: elapsed_us
      end
    )
  end
end

IO.puts("\nDone (tier=#{tier}). Record medians in benchmarks/BASELINE.md.")
