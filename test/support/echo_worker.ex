defmodule EchoWorker do
  @moduledoc false

  def loop(tag) do
    receive do
      {:ping, from} -> send(from, {tag, self()})
      _other -> :ok
    end

    loop(tag)
  end
end
