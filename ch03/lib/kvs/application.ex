defmodule Kvs.Application do
  # See https://hexdocs.pm/elixir/Application.html
  # for more information on OTP Applications
  @moduledoc false

  use Application

  @impl true
  def start(_type, _args) do
    children =
      case System.get_env("NODE") do
        nil -> []
        name -> children(name)
      end

    # See https://hexdocs.pm/elixir/Supervisor.html
    # for other strategies and supported options
    opts = [strategy: :one_for_one, name: Kvs.Supervisor]
    Supervisor.start_link(children, opts)
  end

  defp children(name) do
    args = %{
      name: name,
      client_port: client_port(name),
      data_dir: Path.join("data", name)
    }

    [
      {Kvs.Node, args},
      {Kvs.ClientListener, args}
    ]
  end

  defp client_port("n" <> i), do: 5000 + String.to_integer(i)
end
