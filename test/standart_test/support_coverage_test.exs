defmodule SuperWorker.SupportCoverageTest do
  @moduledoc """
  Direct unit tests for the small test-support modules: GracefulGenServer,
  EchoWorker, StubbornWorker, WaitUntil, and the pool init-failure workers.
  These helpers are exercised indirectly all over the suite, but several
  callbacks/clauses were only reachable by calling them directly.
  """

  use ExUnit.Case, async: false

  describe "GracefulGenServer" do
    test "handle_call {:get, key} and :ping reply, handle_info ping replies, other messages ignored" do
      {:ok, pid} = GracefulGenServer.start_link(notify: self())
      on_exit(fn -> if Process.alive?(pid), do: GenServer.stop(pid) end)

      assert self() == GenServer.call(pid, {:get, :notify})
      assert {:pong, ^pid} = GenServer.call(pid, :ping)

      send(pid, {:ping, self()})
      assert_receive {:pong, ^pid}

      send(pid, :some_unknown_message)
      # Still responsive after the unknown message (catch-all handle_info).
      assert {:pong, ^pid} = GenServer.call(pid, :ping)
    end

    test "start_link/0 defaults and terminate/2 notifies the watcher" do
      {:ok, pid} = GracefulGenServer.start_link(notify: self())

      assert :ok = GenServer.stop(pid, :normal)
      assert_receive {:graceful_terminated, ^pid, :normal}

      {:ok, pid2} = GracefulGenServer.start_link()
      assert nil == GenServer.call(pid2, {:get, :notify})
      assert :ok = GenServer.stop(pid2)
    end
  end

  describe "EchoWorker" do
    test "unknown messages are ignored and the loop keeps echoing" do
      pid = spawn(fn -> EchoWorker.loop(:echo_tag) end)
      on_exit(fn -> Process.exit(pid, :kill) end)

      send(pid, :not_a_ping)
      send(pid, {:other, :stuff})
      send(pid, {:ping, self()})

      assert_receive {:echo_tag, ^pid}
    end
  end

  describe "StubbornWorker" do
    test "ignores shutdown signals, EXIT messages and unknown messages" do
      pid = spawn(fn -> StubbornWorker.loop() end)
      on_exit(fn -> Process.exit(pid, :kill) end)

      send(pid, {:super_worker_shutdown, make_ref()})
      send(pid, {:EXIT, self(), :normal})
      send(pid, :bogus_message)

      Process.sleep(50)
      assert Process.alive?(pid)
    end
  end

  describe "WaitUntil" do
    test "returns the truthy value once the condition holds" do
      assert WaitUntil.wait_until(fn -> :ready end, timeout: 1_000) == :ready
      assert WaitUntil.wait_until(fn -> :ready end) == :ready
    end

    test "flunks naming the condition when the deadline passes" do
      assert_raise ExUnit.AssertionError, ~r/timed out after 30ms waiting for never-true/, fn ->
        WaitUntil.wait_until(fn -> false end,
          timeout: 30,
          interval: 5,
          message: "never-true"
        )
      end
    end
  end

  describe "pool init-failure workers" do
    test "FailingInitWorker init fails and handle_job is unreachable in a pool" do
      assert {:error, :cannot_start} = TestPool.FailingInitWorker.init([])
      assert {:ok, :never, :some_state} = TestPool.FailingInitWorker.handle_job(:job, :some_state)
    end

    test "WeirdInitWorker init returns a weird tuple and handle_job is unreachable in a pool" do
      assert {:weird, :return} = TestPool.WeirdInitWorker.init([])
      assert {:ok, :never, :some_state} = TestPool.WeirdInitWorker.handle_job(:job, :some_state)
    end
  end
end
