defmodule Raft.Node do
  @behaviour :gen_statem

  alias Raft.Transport.ClusterClient

  # 200ms ~ 1000ms。散らばりを大きく取るほど、意図しないSplit Voteのリスクを下げられる
  @election_timeout_ms 200..1_000

  def child_spec(args), do: %{id: __MODULE__, start: {__MODULE__, :start_link, [args]}}

  def start_link(args), do: :gen_statem.start_link({:local, __MODULE__}, __MODULE__, args, [])

  @impl true
  def callback_mode, do: [:handle_event_function, :state_enter]

  @impl true
  def init(args) do
    data = %{
      args: args,
      term: 0,
      voted_for: nil,
      votes: MapSet.new()
    }

    {:ok, :follower, data}
  end

  @impl true
  def handle_event(:enter, _old_state, :follower, _data) do
    {:keep_state_and_data, [election_timer()]}
  end

  # 選挙を始める
  def handle_event(:enter, _old_state, :candidate, data) do
    data = %{
      data
      | term: data.term + 1,
        voted_for: data.args.name,
        votes: MapSet.new([data.args.name])
    }

    broadcast(data, {:request_vote, data.term})
    {:keep_state, data, [election_timer()]}
  end

  def handle_event(:enter, _old_state, :leader, _data) do
    :keep_state_and_data
  end

  def handle_event(:state_timeout, :election_timeout, :follower, data) do
    {:next_state, :candidate, data}
  end

  def handle_event(:state_timeout, :election_timeout, :candidate, _data) do
    :repeat_state_and_data
  end

  # 自分より大きいtermを見たら、followerに戻ってから同じメッセージを処理し直す
  def handle_event(:info, {:peer, _from, {:request_vote, term}} = event, _state, data)
      when term > data.term do
    {:next_state, :follower, enter_term(data, term), [{:next_event, :info, event}]}
  end

  def handle_event(:info, {:peer, from, {:request_vote, term}}, _state, data) do
    granted = term == data.term and data.voted_for in [nil, from]

    if granted do
      data = %{data | voted_for: from}
      ClusterClient.send_msg(from, {:vote, data.term, true})
      # 投票した候補者の邪魔をしないように、選挙タイマーを張り直す
      {:keep_state, data, [election_timer()]}
    else
      ClusterClient.send_msg(from, {:vote, data.term, false})
      :keep_state_and_data
    end
  end

  # 自分より大きいtermを見たら、followerに戻る
  def handle_event(:info, {:peer, _from, {:vote, term, _granted}}, _state, data)
      when term > data.term do
    {:next_state, :follower, enter_term(data, term)}
  end

  # 賛成票を数える。過半数に届いたらleaderになる
  def handle_event(:info, {:peer, from, {:vote, term, true}}, :candidate, data)
      when term == data.term do
    data = %{data | votes: MapSet.put(data.votes, from)}

    if majority?(MapSet.size(data.votes), data),
      do: {:next_state, :leader, data},
      else: {:keep_state, data}
  end

  # それ以外は捨てる
  def handle_event(:info, {:peer, _from, _body}, _state, _data) do
    :keep_state_and_data
  end

  # Jepsenから問い合わせるときに使う処理

  def handle_event({:call, from}, {:client, "STATUS"}, state, data) do
    reply(from, %{
      name: data.args.name,
      term: data.term,
      role: state,
      leader: if(state == :leader, do: data.args.name),
      voted_for: data.voted_for
    })
  end

  def handle_event({:call, from}, {:client, "ISOLATE"}, _state, _data) do
    Raft.Transport.Fault.isolate()
    reply(from, %{ok: true})
  end

  def handle_event({:call, from}, {:client, "HEAL"}, _state, _data) do
    Raft.Transport.Fault.heal()
    reply(from, %{ok: true})
  end

  def handle_event({:call, from}, {:client, _other}, _state, _data) do
    reply(from, %{error: "unknown command"})
  end

  defp enter_term(data, term), do: %{data | term: term, voted_for: nil}

  defp election_timer, do: {:state_timeout, Enum.random(@election_timeout_ms), :election_timeout}

  defp majority?(count, data), do: count * 2 > length(data.args.peers) + 1

  defp broadcast(data, msg) do
    for {peer, _port} <- data.args.peers, do: ClusterClient.send_msg(peer, msg)
  end

  defp reply(from, map), do: {:keep_state_and_data, [{:reply, from, JSON.encode!(map)}]}
end

