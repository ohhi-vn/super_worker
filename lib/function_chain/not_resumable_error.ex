# Public exception module (suffix style, documented in guides); renaming
# it to the prefix style would be an unrelated breaking change.
# credo:disable-for-next-line Credo.Check.Consistency.ExceptionNames
defmodule SuperWorker.FunctionChain.NotResumableError do
  @moduledoc """
  Raised by `SuperWorker.FunctionChain.resume/2` when the chain is not
  resumable (contains non-MFA steps).
  """
  defexception [:message]
end
