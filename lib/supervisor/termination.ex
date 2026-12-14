defmodule SuperWorker.Supervisor.Termination do
  @moduledoc false

  # Shared bounded worker termination used by the looper (supervisor stop /
  # removals), Group and Chain removal/replacement paths.
  #
  # Modes:
  #   * `:kill` - `Process.exit(pid, :kill)` and a bounded wait for death.
  #   * `:graceful` - GenServer workers are stopped with
  #     `GenServer.stop(pid, :shutdown, grace)` so `terminate/2` runs;
  #     fun/MFA workers receive a cooperative
  #     `{:super_worker_shutdown, ref}` message, then a `:shutdown` exit,
  #     then `:kill`. Every phase is bounded by the grace budget, so a
  #     graceful removal never hangs its caller (or partition) indefinitely.

  alias SuperWorker.Supervisor.Worker

  require Logger

  @default_grace_ms 1_000

  @spec normalize_opts(keyword() | map()) ::
          {:ok, {:kill | :graceful, pos_integer()}} | {:error, {:invalid_options, term()}}
  def normalize_opts(opts) when is_list(opts) do
    mode = Keyword.get(opts, :shutdown, :kill)
    grace = Keyword.get(opts, :grace, @default_grace_ms)

    cond do
      mode not in [:kill, :graceful] ->
        {:error, {:invalid_options, {:shutdown, mode}}}

      not (is_integer(grace) and grace > 0) ->
        {:error, {:invalid_options, {:grace, grace}}}

      true ->
        {:ok, {mode, grace}}
    end
  end

  def normalize_opts(opts) when is_map(opts), do: opts |> Map.to_list() |> normalize_opts()
  def normalize_opts(other), do: {:error, {:invalid_options, other}}

  @spec terminate_worker(pid(), Worker.t() | nil, keyword()) :: :ok | {:error, term()}
  def terminate_worker(pid, worker, opts) when is_pid(pid) do
    case normalize_opts(opts) do
      {:ok, {mode, grace}} -> terminate_worker(pid, worker, mode, grace)
      {:error, _} = error -> error
    end
  end

  @spec terminate_worker(pid(), Worker.t() | nil, :kill | :graceful, pos_integer()) ::
          :ok | {:error, term()}
  def terminate_worker(pid, _worker, :kill, grace) when is_pid(pid) do
    if Process.alive?(pid) do
      ref = Process.monitor(pid)
      Process.exit(pid, :kill)
      result = wait_for_death(ref, pid, grace)
      Process.demonitor(ref, [:flush])
      result
    else
      :ok
    end
  end

  def terminate_worker(pid, worker, :graceful, grace) when is_pid(pid) do
    if Process.alive?(pid) do
      if gen_server_worker?(worker) do
        stop_gen_server(pid, grace)
      else
        cooperative_stop(pid, grace)
      end
    else
      :ok
    end
  end

  def terminate_worker(_pid, _worker, _mode, _grace), do: :ok

  defp gen_server_worker?(%Worker{fun: {:gen_server, _mfa}}), do: true
  defp gen_server_worker?(_worker), do: false

  defp stop_gen_server(pid, grace) do
    try do
      GenServer.stop(pid, :shutdown, grace)
    catch
      :exit, reason ->
        Logger.warning(
          "SuperWorker, Termination, GenServer.stop for #{inspect(pid)} did not complete within #{grace}ms (#{inspect(reason)}), escalating to force-kill"
        )

        force_kill(pid, grace)
    end

    :ok
  end

  defp cooperative_stop(pid, grace) do
    ref = Process.monitor(pid)
    send(pid, {:super_worker_shutdown, make_ref()})

    cooperative_window = max(10, div(grace, 3))

    case wait_for_death(ref, pid, cooperative_window) do
      :ok ->
        :ok

      :timeout ->
        if Process.alive?(pid), do: Process.exit(pid, :shutdown)

        case wait_for_death(ref, pid, grace) do
          :ok -> :ok
          :timeout -> force_kill(pid, grace, ref)
        end
    end
    |> tap(fn _ -> Process.demonitor(ref, [:flush]) end)
  end

  defp force_kill(pid, grace, existing_ref \\ nil) do
    ref = existing_ref || Process.monitor(pid)

    if Process.alive?(pid) do
      Process.exit(pid, :kill)

      case wait_for_death(ref, pid, grace) do
        :ok -> :ok
        :timeout -> {:error, :timeout}
      end
    else
      :ok
    end
  end

  defp wait_for_death(ref, pid, timeout) do
    receive do
      {:DOWN, ^ref, :process, ^pid, _reason} -> :ok
    after
      timeout -> :timeout
    end
  end
end
