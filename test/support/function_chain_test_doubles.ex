defmodule SuperWorker.FunctionChainTest.SpanRecorder do
  @moduledoc false
  @behaviour SuperWorker.FunctionChain.Tracer

  @impl true
  def start_span(name, meta) do
    report({:fc_span, :start, name, meta})
    name
  end

  @impl true
  def end_span(name, meta) do
    report({:fc_span, :end, name, meta})
    :ok
  end

  @impl true
  def current_context, do: nil

  defp report(message) do
    case :persistent_term.get({SuperWorker.FunctionChainTest, :span_recorder}, nil) do
      nil -> :ok
      pid -> send(pid, message)
    end

    :ok
  end
end

defmodule SuperWorker.FunctionChainTest.FailingStore do
  @moduledoc false
  @behaviour SuperWorker.FunctionChain.Store

  @impl true
  def put(_checkpoint), do: {:error, :disk_full}

  @impl true
  def get(_run_id), do: {:error, :not_found}

  @impl true
  def delete(_run_id), do: :ok
end
