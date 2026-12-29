defmodule Raft.Log do
  def last_index(log), do: length(log)

  def term_at(_log, 0), do: 0

  def term_at(log, index) when index > 0 do
    case Enum.at(log, index - 1) do
      nil -> nil
      {term, _command} -> term
    end
  end

  def entries_from(log, index, n) when index >= 1, do: Enum.slice(log, index - 1, n)

  def take(log, index), do: Enum.take(log, max(index, 0))

  def to_json(log), do: Enum.map(log, fn {t, c} -> [t, c] end)
end
