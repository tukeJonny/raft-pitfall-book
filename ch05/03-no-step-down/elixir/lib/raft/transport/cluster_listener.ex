defmodule Raft.Transport.ClusterListener do
  use Task, restart: :permanent

  def start_link(args), do: Task.start_link(__MODULE__, :run, [args])

  def run(args) do
    port = args.peer_port

    {:ok, lis} =
      :gen_tcp.listen(port, [
        :binary,
        # 4 bytes
        packet: 4,
        active: false,
        reuseaddr: true,
        ip: {127, 0, 0, 1}
      ])

    accept_loop(lis)
  end

  defp accept_loop(listen_socket) do
    {:ok, s} = :gen_tcp.accept(listen_socket)

    pid = spawn(fn -> recv_loop(s) end)
    # ソケットを渡す
    :ok = :gen_tcp.controlling_process(s, pid)

    accept_loop(listen_socket)
  end

  defp recv_loop(socket) do
    case :gen_tcp.recv(socket, 0) do
      {:ok, line} ->
        {name, msg} = :erlang.binary_to_term(line, [:safe])
        unless Raft.Transport.Fault.isolated?(), do: send(Raft.Node, {:peer, name, msg})
        recv_loop(socket)

      {:error, _reason} ->
        :gen_tcp.close(socket)
    end
  end
end
