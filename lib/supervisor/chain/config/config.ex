defmodule SuperWorker.Supervisor.Chain.Config do
  @moduledoc """
  Handles the configuration and validation for a Chain.

  This module is responsible for taking a keyword list of options,
  validating them against predefined rules, and creating a
  `SuperWorker.Supervisor.Chain` struct.
  """

  alias SuperWorker.Supervisor.{Chain, ErrorHandler, Validator}
  alias SuperWorker.Supervisor.Constants.{Types, Validation}

  @chain_params Types.chain_params()

  @doc """
  Normalizes, validates, and creates a Chain struct from the given options.
  """
  @spec new(list()) :: {:ok, Chain.t()} | {:error, term()}
  def new(opts) do
    with {:ok, normalized_opts} <- Validator.normalize_options(opts, @chain_params),
         {:ok, normalized_opts} <- normalize_auto_scale_option(normalized_opts),
         chain_struct = struct(Chain, normalized_opts),
         :ok <- validate_opts(chain_struct) do
      {:ok, chain_struct}
    else
      {:error, reason} ->
        ErrorHandler.log_error(__MODULE__, "Failed to create chain config", reason: reason)
        {:error, reason}
    end
  end

  defp validate_opts(chain) do
    with :ok <- validate_restart_strategy(chain),
         :ok <- validate_send_type(chain),
         :ok <- validate_callback(chain),
         :ok <- validate_queue_length(chain),
         :ok <- validate_auto_scale(chain) do
      :ok
    else
      {:error, reason} -> {:error, reason}
    end
  end

  # Auto-scale policies are maps
  # `%{node: id, min: n, max: m, queue_threshold: q, cooldown_ms: c}`
  # (the `:cooldown` alias for `:cooldown_ms` is also accepted).
  # They are normalized to exactly those keys; absent means disabled.
  defp normalize_auto_scale_option(opts) do
    case Map.get(opts, :auto_scale, []) do
      policies when is_list(policies) ->
        case normalize_policies(policies) do
          {:ok, normalized} -> {:ok, Map.put(opts, :auto_scale, normalized)}
          {:error, _} = error -> error
        end

      other ->
        {:error, {:invalid_options, {:auto_scale, other}}}
    end
  end

  defp normalize_policies(policies) do
    policies
    |> Enum.reduce_while({:ok, []}, fn policy, {:ok, acc} ->
      case normalize_policy(policy) do
        {:ok, normalized} -> {:cont, {:ok, [normalized | acc]}}
        {:error, _} = error -> {:halt, error}
      end
    end)
    |> case do
      {:ok, normalized} -> {:ok, Enum.reverse(normalized)}
      {:error, _} = error -> error
    end
  end

  defp normalize_policy(policy) when is_list(policy) do
    if Keyword.keyword?(policy) do
      policy |> Map.new() |> normalize_policy()
    else
      invalid_policy(policy)
    end
  end

  defp normalize_policy(policy) when is_map(policy) do
    policy = normalize_cooldown_alias(policy)
    keys = Map.keys(policy)
    required = [:node, :min, :max, :queue_threshold, :cooldown_ms]

    cond do
      Enum.sort(keys) != Enum.sort(required) ->
        invalid_policy(policy)

      not valid_policy_values?(policy) ->
        invalid_policy(policy)

      true ->
        {:ok, Map.take(policy, required)}
    end
  end

  defp normalize_policy(policy), do: invalid_policy(policy)

  defp invalid_policy(policy),
    do: {:error, {:invalid_options, {:invalid_auto_scale_policy, policy}}}

  defp normalize_cooldown_alias(policy) do
    case policy do
      %{cooldown_ms: _} -> policy
      %{cooldown: cooldown} -> policy |> Map.delete(:cooldown) |> Map.put(:cooldown_ms, cooldown)
      _ -> policy
    end
  end

  defp valid_policy_values?(%{
         node: node,
         min: min,
         max: max,
         queue_threshold: threshold,
         cooldown_ms: cooldown
       }) do
    not is_nil(node) and is_integer(min) and min >= 1 and is_integer(max) and max >= min and
      is_integer(threshold) and threshold >= 1 and is_integer(cooldown) and cooldown >= 0
  end

  defp validate_auto_scale(%Chain{auto_scale: policies}) do
    case normalize_policies(policies) do
      {:ok, _} -> :ok
      {:error, _} = error -> error
    end
  end

  defp validate_restart_strategy(%Chain{restart_strategy: strategy}) do
    if Validation.valid_restart_strategy?(strategy, :chain) do
      :ok
    else
      {:error, {:invalid_options, {:invalid_restart_strategy, strategy}}}
    end
  end

  defp validate_send_type(%Chain{send_type: send_type}) do
    if Validation.valid_send_type?(send_type) do
      :ok
    else
      {:error, {:invalid_options, {:invalid_send_type, send_type}}}
    end
  end

  defp validate_callback(%Chain{finished_callback: callback}) do
    case callback do
      nil -> :ok
      {:fun, fun} when is_function(fun) -> :ok
      {m, f, a} when is_atom(m) and is_atom(f) and is_list(a) -> :ok
      _ -> {:error, {:invalid_options, {:invalid_callback, callback}}}
    end
  end

  defp validate_queue_length(%Chain{queue_length: length}) do
    if Validation.valid_queue_length?(length) do
      :ok
    else
      {:error, {:invalid_options, {:invalid_queue_length, length}}}
    end
  end
end
