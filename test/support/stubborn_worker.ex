defmodule StubbornWorker do
  @moduledoc false

  # A worker loop that traps exits and ignores cooperative shutdown, so
  # graceful termination must escalate to a force-kill after the grace period.
  def loop do
    Process.flag(:trap_exit, true)
    do_loop()
  end

  defp do_loop do
    receive do
      {:super_worker_shutdown, _ref} -> do_loop()
      {:EXIT, _pid, _reason} -> do_loop()
      _other -> do_loop()
    end
  end
end
