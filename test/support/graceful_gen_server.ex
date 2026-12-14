defmodule GracefulGenServer do
  @moduledoc false
  use GenServer

  def start_link(opts \\ []) do
    GenServer.start_link(__MODULE__, opts, [])
  end

  @impl true
  def init(opts) do
    notify = if Keyword.keyword?(opts), do: Keyword.get(opts, :notify), else: nil
    {:ok, %{notify: notify}}
  end

  @impl true
  def handle_call({:get, key}, _from, state), do: {:reply, Map.get(state, key), state}
  def handle_call(:ping, _from, state), do: {:reply, {:pong, self()}, state}

  @impl true
  def handle_info({:ping, from}, state) do
    send(from, {:pong, self()})
    {:noreply, state}
  end

  def handle_info(_msg, state), do: {:noreply, state}

  @impl true
  def terminate(reason, state) do
    if is_pid(state.notify) and Process.alive?(state.notify) do
      send(state.notify, {:graceful_terminated, self(), reason})
    end

    :ok
  end
end
