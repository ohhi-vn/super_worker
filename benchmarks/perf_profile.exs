#!/usr/bin/env elixir
# Stack-sampling profiler for SuperWorker hotspots.
#
# Method: every 5 ms, sample `:erlang.process_info(pid, :current_stacktrace)`
# for all processes; only count a frame when that process burned reductions
# since the previous tick (filters idle processes blocked in `receive`).
# Legacy `:fprof`/`:eprof` were evaluated on OTP 29 first: `:fprof.profile/1`
# raises ArgumentError and `:eprof.analyze/0` reports nothing-to-analyze for
# short workloads, and `:tprof.profile/1` tracing a callback-heavy workload
# did not finish within 120 s — hence this sampler (same top-frame idea,
# far lower distortion). See benchmarks/BASELINE.md hotspot report.
#
# Run: mix run benchmarks/perf_profile.exs
#      mix run benchmarks/perf_profile.exs -- only pool
# Sections: internal | supervisor | pool | function_chain | config_loader

require Logger
Logger.configure(level: :warning)

alias SuperWorker.FunctionChain, as: FC
alias SuperWorker.Pool
alias SuperWorker.Supervisor, as: Sup
alias SuperWorker.Supervisor.Db
alias SuperWorker.ConfigLoader.Bootstrap

defmodule PerfProfileWorkers do
  @moduledoc false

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
end

defmodule PerfProfile do
  @moduledoc false

  @interval_ms 5
  @min_reduction_delta 200

  def unique_id(prefix), do: :"#{prefix}_#{System.unique_integer([:positive])}"

  def wait_until(fun, label, timeout_ms \\ 60_000) do
    deadline = System.monotonic_time(:millisecond) + timeout_ms
    poll(fun, label, deadline, timeout_ms)
  end

  defp poll(fun, label, deadline, timeout_ms) do
    case fun.() do
      value when value not in [nil, false] ->
        value

      last ->
        if System.monotonic_time(:millisecond) >= deadline do
          raise "wait_until timed out after #{timeout_ms}ms waiting for #{label}; last: #{inspect(last)}"
        end

        Process.sleep(10)
        poll(fun, label, deadline, timeout_ms)
    end
  end

  def count_notifications(tag, ref, n, timeout_ms \\ 120_000) do
    deadline = System.monotonic_time(:millisecond) + timeout_ms
    count_loop(tag, ref, n, deadline)
  end

  defp count_loop(_tag, _ref, 0, _deadline), do: :ok

  defp count_loop(tag, ref, remaining, deadline) do
    left = deadline - System.monotonic_time(:millisecond)
    if left <= 0, do: raise("timed out waiting for #{remaining} #{inspect(tag)} notifications")

    receive do
      {^tag, ^ref, _} -> count_loop(tag, ref, remaining - 1, deadline)
    after
      left -> raise "timed out waiting for #{remaining} #{inspect(tag)} notifications"
    end
  end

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

  # Run `fun` while sampling busy-process stack tops; print top frames.
  def profile(label, workload_desc, fun) when is_function(fun, 0) do
    parent = self()
    sampler = spawn(fn -> sampler_loop(parent, %{}, %{}, 0) end)
    send(sampler, :start)

    {elapsed_us, _result} = :timer.tc(fun)
    send(sampler, :stop)

    counts =
      receive do
        {:profile_counts, sampler_pid, counts, busy} when sampler_pid == sampler -> {counts, busy}
      end

    {counts, busy} = counts

    IO.puts("\n### #{label}")

    IO.puts(
      "Workload: #{workload_desc}; elapsed=#{div(elapsed_us, 1_000)}ms; busy samples=#{busy}"
    )

    if busy == 0 do
      IO.puts("  (no busy samples — workload too short or sampler starved)")
    else
      counts
      |> Enum.sort_by(fn {_frame, count} -> -count end)
      |> Enum.take(10)
      |> Enum.each(fn {{mod, func, arity}, count} ->
        pct = Float.round(count * 100.0 / busy, 1)
        IO.puts("  #{inspect(mod)}.#{func}/#{arity} — #{count} (#{pct}%)")
      end)
    end

    :ok
  end

  defp sampler_loop(parent, prev, counts, busy) do
    receive do
      :start ->
        sampler_loop(parent, snapshot(), counts, busy)

      :stop ->
        send(parent, {:profile_counts, self(), counts, busy})
        :ok
    after
      @interval_ms ->
        {prev2, counts2, busy2} = tick(self(), prev, counts, busy)
        sampler_loop(parent, prev2, counts2, busy2)
    end
  end

  defp snapshot do
    Map.new(Process.list(), fn pid ->
      case Process.info(pid, :reductions) do
        {:reductions, n} -> {pid, n}
        _ -> {pid, 0}
      end
    end)
  end

  defp tick(sampler_pid, prev, counts, busy) do
    {new_prev, counts, busy} =
      Enum.reduce(Process.list(), {prev, counts, busy}, fn pid,
                                                           {prev_acc, counts_acc, busy_acc} ->
        if pid == sampler_pid do
          {prev_acc, counts_acc, busy_acc}
        else
          case Process.info(pid, [:reductions, :current_stacktrace]) do
            [reductions: red, current_stacktrace: [frame | _]] ->
              prev_red = Map.get(prev_acc, pid, red)
              prev_acc = Map.put(prev_acc, pid, red)

              if red - prev_red > @min_reduction_delta do
                frame3 =
                  case frame do
                    {mod, func, arity, _loc} when is_integer(arity) -> {mod, func, arity}
                    {mod, func, arity} when is_integer(arity) -> {mod, func, arity}
                    {mod, func, _args} -> {mod, func, :na}
                    other -> {inspect(other), :na, :na}
                  end

                {prev_acc, Map.update(counts_acc, frame3, 1, &(&1 + 1)), busy_acc + 1}
              else
                {prev_acc, counts_acc, busy_acc}
              end

            _ ->
              {prev_acc, counts_acc, busy_acc}
          end
        end
      end)

    # Drop pids that died to keep the prev map bounded.
    alive = MapSet.new(Process.list())
    prev = Map.filter(new_prev, fn {pid, _} -> MapSet.member?(alive, pid) end)
    {prev, counts, busy}
  end
end

argv = System.argv()
only = if idx = Enum.find_index(argv, &(&1 == "only")), do: Enum.at(argv, idx + 1)
run_section = fn name -> is_nil(only) or only == name end

IO.puts("Stack-sampling profiler, interval=5ms, min reduction delta=200/tick")
IO.puts("Elixir #{System.version()} OTP #{:erlang.system_info(:otp_release) |> List.to_string()}")

# ---------------------------------------------------------------------------
# Internal: Db by-id at scale
# ---------------------------------------------------------------------------

if run_section.("internal") do
  table = Db.init(PerfProfile.unique_id(:perf_prof_db))
  size = 10_000
  parent = {:group, :bench_group}
  refs = for _ <- 1..size, do: make_ref()

  Enum.zip(refs, 1..size)
  |> Enum.each(fn {ref, id} -> Db.put_new_worker(table, ref, id, parent, self()) end)

  PerfProfile.profile(
    "db_get_worker_by_id (table=10000)",
    "20_000 lookups by id in a 10_000-row table",
    fn ->
      for k <- 1..20_000, do: Db.get_worker_by_id(table, rem(k, size) + 1, parent)
    end
  )

  PerfProfile.profile(
    "db_get_worker (by ref, table=10000)",
    "20_000 lookups by ref in a 10_000-row table",
    fn ->
      Enum.each(refs, fn ref -> for _ <- 1..2, do: Db.get_worker(table, ref) end)
    end
  )

  PerfProfile.profile(
    "db_put_worker restart path (table=10000)",
    "2_000 put_worker calls for the same worker id",
    fn ->
      for _ <- 1..2_000, do: Db.put_worker(table, make_ref(), 1, parent, self())
    end
  )

  :ets.delete(table)
end

# ---------------------------------------------------------------------------
# Supervisor: direct/random sends, chain drain, add scaling
# ---------------------------------------------------------------------------

if run_section.("supervisor") do
  worker_count = 500
  sup_id = PerfProfile.unique_id(:perf_prof_sup)
  gid = :bench_group
  {:ok, _} = Sup.start_with_config(link: false, id: sup_id, num_partitions: 1)
  {:ok, _} = Sup.add_group(sup_id, id: gid, restart_strategy: :one_for_one)

  for i <- 1..worker_count do
    {:ok, _} = Sup.add_group_worker(sup_id, gid, fn -> PerfProfileWorkers.loop() end, id: i)
  end

  PerfProfile.wait_until(
    fn -> match?({:ok, ^worker_count}, Sup.count_workers_in_group(sup_id, gid)) end,
    "group at 500 workers"
  )

  sends = 400

  PerfProfile.profile(
    "group_direct_send (500 workers)",
    "#{sends} sends x3 bursts, rotating worker ids",
    fn ->
      for _round <- 1..3 do
        ref = make_ref()

        for k <- 1..sends,
            do:
              Sup.send_to_group_worker(
                sup_id,
                gid,
                rem(k, worker_count) + 1,
                {:bench_ping, ref, self()}
              )

        PerfProfile.count_notifications(:bench_pong, ref, sends)
      end
    end
  )

  PerfProfile.profile(
    "group_random_send (500 workers)",
    "#{sends} random sends x10 bursts",
    fn ->
      for _round <- 1..10 do
        ref = make_ref()
        for _k <- 1..sends, do: Sup.send_to_group_random(sup_id, gid, {:bench_ping, ref, self()})
        PerfProfile.count_notifications(:bench_pong, ref, sends)
      end
    end
  )

  PerfProfile.profile(
    "group_broadcast (500 workers)",
    "50 broadcasts x5 (each to all 500 workers)",
    fn ->
      for _round <- 1..5 do
        ref = make_ref()
        for _k <- 1..50, do: Sup.broadcast_to_group(sup_id, gid, {:bench_ping, ref, self()})
        PerfProfile.count_notifications(:bench_pong, ref, 50 * worker_count)
      end
    end
  )

  PerfProfile.stop_supervisor(sup_id)

  # Chain drain
  sup_id2 = PerfProfile.unique_id(:perf_prof_chain_sup)
  {:ok, _} = Sup.start_with_config(link: false, id: sup_id2, num_partitions: 1)
  chain_id = :bench_chain
  bench_pid = self()
  callback_ref = make_ref()
  done_fun = fn _result -> send(bench_pid, {:bench_chain_done, callback_ref, :done}) end

  {:ok, _} =
    Sup.add_chain(sup_id2,
      id: chain_id,
      restart_strategy: :one_for_one,
      queue_length: 10_000,
      finished_callback: {:fun, done_fun}
    )

  for i <- 1..3 do
    {:ok, _} = Sup.add_chain_worker(sup_id2, chain_id, fn data -> {:next, data + 1} end, id: i)
  end

  PerfProfile.profile(
    "chain_drain (3 nodes, queue=10000)",
    "10_000 messages submitted and drained to finished_callback",
    fn ->
      for i <- 1..10_000, do: Sup.send_to_chain(sup_id2, chain_id, i)
      PerfProfile.count_notifications(:bench_chain_done, callback_ref, 10_000)
    end
  )

  PerfProfile.stop_supervisor(sup_id2)
end

# ---------------------------------------------------------------------------
# Pool
# ---------------------------------------------------------------------------

if run_section.("pool") do
  name = PerfProfile.unique_id(:PerfProfPool)

  {:ok, _} =
    Pool.start_link(name: name, task: fn job -> {:done, job} end, size: 16, partitions: 4)

  PerfProfile.profile(
    "pool_run_async + await (4 partitions)",
    "2_000 async jobs x2 rounds",
    fn ->
      for _round <- 1..2 do
        refs =
          Enum.map(1..2_000, fn job ->
            {:ok, ref} = Pool.run_async(name, job)
            ref
          end)

        Enum.each(refs, fn ref -> Pool.await(ref) end)
      end
    end
  )

  PerfProfile.profile(
    "pool_run_sequential (4 partitions)",
    "20_000 sequential Pool.run calls",
    fn ->
      for job <- 1..20_000, do: Pool.run(name, job)
    end
  )

  Pool.stop(name)
end

# ---------------------------------------------------------------------------
# FunctionChain
# ---------------------------------------------------------------------------

if run_section.("function_chain") do
  sequential =
    Enum.reduce(1..100, FC.new(), fn i, acc -> FC.add(acc, :"s#{i}", fn n -> {:ok, n + 1} end) end)

  PerfProfile.profile(
    "function_chain_sequential (100 steps)",
    "2_000 runs of a 100-step chain",
    fn ->
      for _ <- 1..2_000, do: FC.run(sequential, 0)
    end
  )

  branches =
    for i <- 1..50 do
      sub = FC.new() |> FC.add(:"b#{i}", fn n -> {:ok, n + i} end)
      {:"b#{i}", sub}
    end

  parallel = FC.new() |> FC.add_parallel(:fan, branches, join: :list)

  PerfProfile.profile(
    "function_chain_parallel (50 branches)",
    "100 runs of a 50-branch parallel chain",
    fn ->
      for _ <- 1..100, do: FC.run(parallel, 0)
    end
  )
end

# ---------------------------------------------------------------------------
# ConfigLoader boot
# ---------------------------------------------------------------------------

if run_section.("config_loader") do
  PerfProfile.profile(
    "configloader_boot (10 groups x 50 workers, 2 chains)",
    "3 boots of a 502-worker declared tree (boot call only timed by sampler)",
    fn ->
      for _round <- 1..3 do
        sup_id = PerfProfile.unique_id(:perf_prof_boot)

        groups =
          for g <- 1..10 do
            workers =
              for w <- 1..50 do
                %{mfa: {PerfProfileWorkers, :loop, []}, options: [id: :"w_#{g}_#{w}"]}
              end

            %{
              type: :group,
              id: :"g#{g}",
              options: [restart_strategy: :one_for_one],
              workers: workers
            }
          end

        chains =
          for c <- 1..2 do
            %{
              type: :chain,
              id: :"c#{c}",
              options: [restart_strategy: :one_for_one, queue_length: 100],
              workers: [%{mfa: {PerfProfileWorkers, :chain_task, []}, options: [id: :"cw#{c}"]}]
            }
          end

        {:ok, _pid} =
          Bootstrap.start_supervisor(%{
            options: [id: sup_id, link: false, num_partitions: 1],
            children: groups ++ chains
          })

        PerfProfile.wait_until(
          fn ->
            Enum.all?(1..10, fn g ->
              match?({:ok, 50}, Sup.count_workers_in_group(sup_id, :"g#{g}"))
            end)
          end,
          "boot groups at 50 workers"
        )

        PerfProfile.stop_supervisor(sup_id)
      end
    end
  )
end

IO.puts("\nDone. Record summaries in benchmarks/BASELINE.md.")
