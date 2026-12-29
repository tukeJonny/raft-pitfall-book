defmodule Kvs.Node do
  use GenServer
  alias Kvs.{Kv, Storage}

  def start_link(args), do: GenServer.start_link(__MODULE__, args, name: __MODULE__)

  @impl true
  def init(args) do
    kv =
      for command <- Storage.load_log(args.data_dir), reduce: Kv.new() do
        kv -> kv |> Kv.apply(command) |> elem(0)
      end

    {:ok, %{args: args, kv: kv}}
  end

  @impl true
  def handle_call({:client, "STATUS"}, _from, data) do
    {:reply, JSON.encode!(%{name: data.args.name}), data}
  end

  def handle_call({:client, "GET " <> _ = line}, _from, data) do
    {_kv, reply} = Kv.apply(data.kv, line)
    {:reply, reply, data}
  end

  def handle_call({:client, line}, _from, data) do
    if Kv.command?(line) do
      Storage.append_log(data.args.data_dir, line)
    end

    {kv, reply} = Kv.apply(data.kv, line)
    {:reply, reply, %{data | kv: kv}}
  end
end

