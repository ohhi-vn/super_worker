defmodule SuperWorker.Pool.PoolWorkloadTest do
  @moduledoc """
  Tagged (`:workload`) Pool workload: bursty concurrent submissions,
  prompt overload rejection under backlog, and crash storms. Run with
  `mix test --only workload`. Assertions use completion/counts, not
  absolute wall-clock thresholds.
  """

  use ExUnit.Case, async: false

  alias SuperWorker.Pool

  @moduletag capture_log: true, workload: true

  # Pools are start_link'ed from the test process, so they also die with
  # it; tests still stop explicitly at the end to exercise shutdown.
  defp start_pool(opts) do
    name = TestPool.unique_name()
    {:ok, _pid} = Pool.start_link([name: name] ++ opts)
    name
  end

  @tag timeout: 60_000
  test "bursty concurrent submissions all complete" do
    name = start_pool(task: fn job -> {:done, job} end, size: 8, partitions: 2, max_queue: 1_000)

    results =
      1..200
      |> Task.async_stream(fn job -> Pool.run(name, job, timeout: 30_000) end,
        max_concurrency: 25
      )
      |> Enum.map(fn {:ok, result} -> result end)

    assert length(results) == 200
    assert Enum.all?(results, &match?({:ok, {:done, job}} when is_integer(job), &1))
    assert Enum.sort(for {:ok, {:done, job}} <- results, do: job) == Enum.to_list(1..200)
    assert :ok = Pool.stop(name)
  end

  @tag timeout: 60_000
  test "overload rejections return promptly under a deep backlog" do
    name =
      start_pool(
        worker: TestPool.SlowWorker,
        worker_opts: [ms: 300],
        size: 1,
        partitions: 1,
        max_queue: 100
      )

    assert {:ok, :warmup} = Pool.run(name, :warmup)
    {:ok, running} = Pool.run_async(name, :running)
    for i <- 1..100, do: {:ok, _} = Pool.run_async(name, {:fill, i})

    rejections = for _ <- 1..20, do: Pool.run(name, :extra, timeout: 5_000)
    assert Enum.all?(rejections, &(&1 == {:error, :overloaded}))

    assert {:error, :overloaded} = Pool.run(name, :still_full, timeout: 5_000)
    assert Pool.await(running, 30_000) == {:ok, :running}
    assert :ok = Pool.stop(name)
  end

  @tag timeout: 60_000
  test "crash storm: poison jobs dead-letter and healthy jobs keep serving" do
    name = start_pool(worker: __MODULE__.FlakyWorker, worker_opts: [], size: 4, partitions: 2)

    jobs = List.duplicate(:good, 20) ++ List.duplicate(:poison, 5)

    results =
      jobs
      |> Task.async_stream(fn job -> Pool.run(name, job, timeout: 30_000) end,
        max_concurrency: 10
      )
      |> Enum.map(fn {:ok, result} -> result end)

    good = Enum.filter(results, &(&1 == {:ok, :good}))
    poison_errors = Enum.filter(results, &match?({:error, _}, &1))

    assert length(good) == 20
    assert length(poison_errors) == 5

    # The pool is still healthy after the storm.
    assert {:ok, :good} = Pool.run(name, :good)
    assert :ok = Pool.stop(name)
  end

  defmodule FlakyWorker do
    @moduledoc false
    @behaviour SuperWorker.Pool.Worker

    def init(_opts), do: {:ok, []}

    def handle_job(:poison, _state), do: raise("poison pill")

    def handle_job(job, state), do: {:ok, job, state}
  end
end
