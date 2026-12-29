defmodule Raft.Transport.Fault do
  @key {__MODULE__, :isolated}

  def isolated?, do: :persistent_term.get(@key, false)
  def isolate, do: :persistent_term.put(@key, true)

  def heal, do: :persistent_term.put(@key, false)
end
