defmodule SuperWorker.Supervisor.TerminationCoverageTest do
  @moduledoc """
  Direct tests for SuperWorker.Supervisor.Termination branches that the
  supervisor-level graceful-removal tests do not reach: map/invalid option
  normalization, the `:graceful` GenServer-stop timeout escalating to a
  force-kill, and the non-pid catch-all.
  """

  use ExUnit.Case, async: false

  alias SuperWorker.Supervisor.Termination
  alias SuperWorker.Supervisor.Worker

  defmodule BlockingTerminateGenServer do
    @moduledoc false
    use GenServer

    def start_link(_opts), do: GenServer.start_link(__MODULE__, :ok)

    @impl true
    def init(:ok), do: {:ok, %{}}

    @impl true
    def handle_call(:ping, _from, state), do: {:reply, :pong, state}

    @impl true
    def terminate(_reason, _state) do
      # Blocks far longer than the grace budget used in the test, so
      # GenServer.stop/3 times out and termination must escalate.
      Process.sleep(5_000)
      :ok
    end
  end

  defp sleeper do
    pid = spawn(fn -> Process.sleep(:infinity) end)
    on_exit(fn -> if Process.alive?(pid), do: Process.exit(pid, :kill) end)
    pid
  end

  describe "normalize_opts/1" do
    test "accepts a map of options" do
      assert {:ok, {:graceful, 50}} =
               Termination.normalize_opts(%{shutdown: :graceful, grace: 50})

      assert {:ok, {:kill, 1_000}} = Termination.normalize_opts(%{})
    end

    test "rejects non-list, non-map options" do
      assert {:error, {:invalid_options, :nope}} = Termination.normalize_opts(:nope)
      assert {:error, {:invalid_options, 42}} = Termination.normalize_opts(42)
    end
  end

  describe "terminate_worker/3" do
    test "invalid options return the error without touching the process" do
      pid = sleeper()

      assert {:error, {:invalid_options, {:shutdown, :bogus}}} =
               Termination.terminate_worker(pid, nil, shutdown: :bogus)

      assert Process.alive?(pid)
    end

    test "map options are normalized and delegated" do
      pid = sleeper()

      assert :ok = Termination.terminate_worker(pid, nil, %{shutdown: :kill, grace: 100})
      wait_until_dead(pid)
    end

    test "keyword kill options terminate the worker" do
      pid = sleeper()

      assert :ok = Termination.terminate_worker(pid, nil, shutdown: :kill, grace: 100)
      wait_until_dead(pid)
    end
  end

  describe "terminate_worker/4" do
    test "non-pid catch-all returns :ok" do
      assert :ok = Termination.terminate_worker(:not_a_pid, nil, :kill, 100)
      assert :ok = Termination.terminate_worker(nil, nil, :graceful, 100)
    end

    test "graceful GenServer stop that times out escalates to force-kill" do
      {:ok, pid} = BlockingTerminateGenServer.start_link([])
      # The force-kill must not propagate back through the start_link link.
      Process.unlink(pid)
      on_exit(fn -> if Process.alive?(pid), do: Process.exit(pid, :kill) end)
      worker = %Worker{id: :blocker, fun: {:gen_server, {BlockingTerminateGenServer, []}}}

      assert :ok = Termination.terminate_worker(pid, worker, :graceful, 100)
      wait_until_dead(pid)
    end

    test "graceful cooperative stop force-kills a stubborn fun worker" do
      pid = spawn(fn -> StubbornWorker.loop() end)
      on_exit(fn -> if Process.alive?(pid), do: Process.exit(pid, :kill) end)

      assert :ok = Termination.terminate_worker(pid, nil, :graceful, 90)
      wait_until_dead(pid)
    end

    test "already-dead pid is a no-op in both modes" do
      pid = spawn(fn -> :ok end)
      ref = Process.monitor(pid)
      assert_receive {:DOWN, ^ref, :process, ^pid, _}

      assert :ok = Termination.terminate_worker(pid, nil, :kill, 100)
      assert :ok = Termination.terminate_worker(pid, nil, :graceful, 100)
    end
  end

  defp wait_until_dead(pid, tries \\ 100)
  defp wait_until_dead(pid, 0), do: flunk("process #{inspect(pid)} still alive")

  defp wait_until_dead(pid, tries) do
    if Process.alive?(pid) do
      Process.sleep(10)
      wait_until_dead(pid, tries - 1)
    end
  end
end
