defmodule Raft.Fsm.Kvs do
  @moduledoc """
  - `PUT k v` -> `{"ok":true}`
  - `GET k` -> `{"ok":true,"value":"3"}`
  - `CAS k old new` 値が old なら new にして `{"ok":true}`、違えば `{"ok":false,"error":"mismatch"}`
  """

  def new, do: %{}

  def command?(line), do: match?({:ok, _}, parse(line))

  def apply(kv, command) do
    case parse(command) do
      {:ok, {:put, k, v}} ->
        {Map.put(kv, k, v), ~s({"ok":true})}

      {:ok, {:get, k}} ->
        {kv, JSON.encode!(%{ok: true, value: Map.get(kv, k, "0")})}

      {:ok, {:cas, k, old, new}} ->
        if Map.get(kv, k, "0") == old,
          do: {Map.put(kv, k, new), ~s({"ok":true})},
          else: {kv, ~s({"ok":false,"error":"mismatch"})}

      :error ->
        {kv, ~s({"error":"unknown command"})}
    end
  end

  defp parse(line) do
    case String.split(line, " ") do
      ["PUT", k, v] -> {:ok, {:put, k, v}}
      ["GET", k] -> {:ok, {:get, k}}
      ["CAS", k, old, new] -> {:ok, {:cas, k, old, new}}
      _ -> :error
    end
  end
end

