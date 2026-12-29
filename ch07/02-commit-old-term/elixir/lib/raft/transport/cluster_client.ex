defmodule Raft.Transport.ClusterClient do
  use GenServer

  @retry_ms 500

  def start_link({_name, peer, _port} = arg),
    do: GenServer.start_link(__MODULE__, arg, name: name(peer))

  def send_msg(peer, msg), do: GenServer.cast(name(peer), {:send, msg})

  defp name(peer), do: String.to_atom("cluster_client_" <> peer)

  @impl true
  def init({name, peer, port}) do
    state = %{name: name, peer: peer, port: port, socket: nil}
    {:ok, state, {:continue, :connect}}
  end

  @impl true
  def handle_continue(:connect, state), do: {:noreply, connect(state)}

  @impl true
  def handle_cast({:send, _msg}, %{socket: nil} = state) do
    {:noreply, state}
  end

  @impl true
  def handle_cast({:send, msg}, state) do
    if Raft.Transport.Fault.isolated?() do
      {:noreply, state}
    else
      bin = :erlang.term_to_binary({state.name, msg})

      case :gen_tcp.send(state.socket, bin) do
        :ok ->
          {:noreply, state}

        {:error, _reason} ->
          :gen_tcp.close(state.socket)
          {:noreply, connect(%{state | socket: nil})}
      end
    end
  end

  @impl true
  def handle_info(:connect, state) do
    state = %{state | socket: nil}
    {:noreply, connect(state)}
  end

  @impl true
  def handle_info({:tcp_closed, socket}, %{socket: socket} = state) do
    {:noreply, connect(%{state | socket: nil})}
  end

  def handle_info(_other, state), do: {:noreply, state}

  defp connect(state) do
    case :gen_tcp.connect(~c"127.0.0.1", state.port, [:binary, packet: 4], @retry_ms) do
      {:ok, socket} ->
        %{state | socket: socket}

      {:error, _reason} ->
        Process.send_after(self(), :connect, @retry_ms)
        state
    end
  end
end

