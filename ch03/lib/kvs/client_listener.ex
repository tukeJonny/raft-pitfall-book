defmodule Kvs.ClientListener do
  use Task, restart: :permanent

  def start_link(args), do: Task.start_link(__MODULE__, :run, [args])

  def run(args) do
    port = args.client_port

    {:ok, lis} =
      :gen_tcp.listen(port, [
        :binary,
        packet: :line,
        active: false,
        reuseaddr: true,
        ip: {127, 0, 0, 1}
      ])

    accept_loop(lis)
  end

  defp accept_loop(listen_socket) do
    {:ok, s} = :gen_tcp.accept(listen_socket)

    pid = spawn(fn -> serve(s) end)
    :ok = :gen_tcp.controlling_process(s, pid) # delegate

    accept_loop(listen_socket)
  end

  defp serve(socket) do
    case :gen_tcp.recv(socket, 0) do
      {:ok, line} ->
        # proxy
        cmd = String.trim_trailing(line)
        reply = GenServer.call(Kvs.Node, {:client, cmd})

        :ok = :gen_tcp.send(socket, reply <> "\n")

        serve(socket)

      {:error, _reason} ->
        :gen_tcp.close(socket)
    end
  end
end
