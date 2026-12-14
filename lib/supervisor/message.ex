defmodule SuperWorker.Supervisor.Message do
  @moduledoc false

  alias __MODULE__

  defstruct [
    # Message id.
    :id,
    # Pid/alias of sender.
    :from,
    # Pid/alias of receiver.
    :to,
    # internal or api message
    :type,
    # Message to send.
    :data
  ]

  @type t :: %Message{
          id: reference,
          from: pid | atom | nil,
          to: pid | atom | nil,
          # API message type atom (e.g. :start_worker), set by new/3.
          type: atom(),
          data: any
        }

  @spec new(atom, atom | pid, any) :: t
  def new(type, to, data) when is_pid(to) or is_atom(to) or to == nil do
    %Message{
      id: make_ref(),
      from: self(),
      type: type,
      to: to,
      data: data
    }
  end
end
