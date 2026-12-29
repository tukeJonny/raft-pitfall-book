defmodule Raft.Application do
  # See https://hexdocs.pm/elixir/Application.html
  # for more information on OTP Applications
  @moduledoc false

  use Application

  @nodes ["n1", "n2", "n3"]

  @impl true
  def start(_type, _args) do
    children =
      case System.get_env("NODE") do
        nil -> []
        name -> children(name)
      end

    # See https://hexdocs.pm/elixir/Supervisor.html
    # for other strategies and supported options
    opts = [strategy: :one_for_one, name: Raft.Supervisor]
    Supervisor.start_link(children, opts)
  end

  defp children(name) do
    args = %{
      name: name,
      peer_port: peer_port(name),
      client_port: client_port(name),
      peers: for(n <- @nodes, n != name, do: {n, peer_port(n)}),
      data_dir: Path.join("data", name)
    }

    cluster_clients =
      for {peer, port} <- args.peers do
        Supervisor.child_spec(
          {
            Raft.Transport.ClusterClient,
            {args.name, peer, port}
          },
          id: {Raft.Transport.ClusterClient, peer}
        )
      end

    [
      {Raft.Node, args},
      {Raft.Transport.ClusterListener, args},
      {Raft.Transport.ClientListener, args}
    ] ++ cluster_clients
  end

  defp peer_port("n" <> i), do: 4000 + String.to_integer(i)
  defp client_port("n" <> i), do: 5000 + String.to_integer(i)
end

