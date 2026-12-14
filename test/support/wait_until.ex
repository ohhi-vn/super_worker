defmodule WaitUntil do
  @moduledoc false

  # Bounded deadline polling for tests: repeatedly evaluate `fun` until it
  # returns a truthy value or the deadline passes, then flunk with the last
  # observed value. Preferred over fixed `Process.sleep/1` guesses before
  # assertions, which flake on loaded machines.

  import ExUnit.Assertions

  @default_timeout 5_000
  @default_interval 20

  def wait_until(fun, opts \\ []) when is_function(fun, 0) do
    timeout = Keyword.get(opts, :timeout, @default_timeout)
    interval = Keyword.get(opts, :interval, @default_interval)
    message = Keyword.get(opts, :message, "condition")
    deadline = System.monotonic_time(:millisecond) + timeout
    poll(fun, deadline, interval, message, timeout)
  end

  defp poll(fun, deadline, interval, message, timeout) do
    case fun.() do
      value when value not in [nil, false] ->
        value

      last ->
        if System.monotonic_time(:millisecond) >= deadline do
          flunk(
            "wait_until timed out after #{timeout}ms waiting for #{message}; " <>
              "last observed value: #{inspect(last)}"
          )
        else
          Process.sleep(interval)
          poll(fun, deadline, interval, message, timeout)
        end
    end
  end
end
