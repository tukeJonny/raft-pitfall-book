defmodule Raft.Node do
  @behaviour :gen_statem

  # 200ms ~ 1000ms。散らばりを大きく取るほど、意図しないSplit Voteのリスクを下げられる
  @election_timeout_min_ms 200
  @election_timeout_max_ms 1_000

  def child_spec(args), do: %{id: __MODULE__, start: {__MODULE__, :start_link, [args]}}

  def start_link(args), do: :gen_statem.start_link({:local, __MODULE__}, __MODULE__, args, [])

  @impl true
  def callback_mode, do: [:handle_event_function, :state_enter]

  @impl true
  def init(args), do: {:ok, :follower, %{args: args, term: 0}}

  @impl true
  def handle_event(:enter, _old_state, :follower, _data) do
    timeout_ms = Enum.random(@election_timeout_min_ms..@election_timeout_max_ms)
    actions = [{:state_timeout, timeout_ms, :election_timeout}]
    {:keep_state_and_data, actions}
  end

  def handle_event(:enter, _old_state, :leader, _data) do
    :keep_state_and_data
  end

  def handle_event(:state_timeout, :election_timeout, :follower, data) do
    next_data = %{data | term: data.term + 1}
    {:next_state, :leader, next_data, []}
  end

  def handle_event(:info, {:peer, _from, _body}, _state, _data) do
    :keep_state_and_data
  end

  # Jepsenから問い合わせるときに使う処理

  def handle_event({:call, from}, {:client, "STATUS"}, state, data) do
    reply =
      JSON.encode!(%{
        name: data.args.name,
        term: data.term,
        role: state,
        leader: if(state == :leader, do: data.args.name)
      })

    {:keep_state_and_data, [{:reply, from, reply}]}
  end

  def handle_event({:call, from}, {:client, "ISOLATE"}, _state, _data) do
    Raft.Transport.Fault.isolate()
    {:keep_state_and_data, [{:reply, from, ~s({"ok":true})}]}
  end

  def handle_event({:call, from}, {:client, "HEAL"}, _state, _data) do
    Raft.Transport.Fault.heal()
    {:keep_state_and_data, [{:reply, from, ~s({"ok":true})}]}
  end

  def handle_event({:call, from}, {:client, _other}, _state, _data) do
    {:keep_state_and_data, [{:reply, from, ~s({"error":"unknown command"})}]}
  end
end

