defmodule Raft.Node do
  @behaviour :gen_statem

  alias Raft.{Log, Transport.ClusterClient}

  # 200ms ~ 1000ms。散らばりを大きく取るほど、意図しないSplit Voteのリスクを下げられる
  @election_timeout_ms 200..1_000

  # ハートビートのインターバル (選挙タイマーより十分短くする (§5.6))
  @heartbeat_ms 50

  @max_entries_per_msg 16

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
      votes: MapSet.new(),
      leader: nil,
      log: [],
      next_index: %{}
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
        votes: MapSet.new([data.args.name]),
        leader: nil
    }

    broadcast(data, {:request_vote, data.term})
    {:keep_state, data, [election_timer()]}
  end

  def handle_event(:enter, _old_state, :leader, data) do
    next = Log.last_index(data.log) + 1

    data = %{
      data
      | leader: data.args.name,
        next_index: Map.new(data.args.peers, fn {peer, _port} -> {peer, next} end)
    }

    heartbeat_all(data)
    {:keep_state, data, [heartbeat_timer()]}
  end

  def handle_event(:state_timeout, :election_timeout, :follower, data) do
    {:next_state, :candidate, data}
  end

  def handle_event(:state_timeout, :election_timeout, :candidate, _data) do
    :repeat_state_and_data
  end

  def handle_event(:state_timeout, :heartbeat, :leader, data) do
    heartbeat_all(data)
    {:keep_state_and_data, [heartbeat_timer()]}
  end

  # 自分より大きいtermを見たら、followerに戻ってから同じメッセージを処理し直す
  def handle_event(:info, {:peer, _from, msg} = event, _state, data)
      when is_tuple(msg) and tuple_size(msg) >= 2 and is_integer(elem(msg, 1)) and
             elem(msg, 1) > data.term do
    {:next_state, :follower, enter_term(data, elem(msg, 1)), [{:next_event, :info, event}]}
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

  # 賛成票を数える。過半数に届いたらleaderになる
  def handle_event(:info, {:peer, from, {:vote, term, true}}, :candidate, data)
      when term == data.term do
    data = %{data | votes: MapSet.put(data.votes, from)}

    if majority?(MapSet.size(data.votes), data),
      do: {:next_state, :leader, data},
      else: {:keep_state, data}
  end

  # 古いtermのleaderから来た
  def handle_event(:info, {:peer, from, {:append_entries, term, _, _, _}}, _state, data)
      when term < data.term do
    ClusterClient.send_msg(from, {:append_entries_reply, data.term, false})
    :keep_state_and_data
  end

  # Election Safetyが守られていれば起きない
  def handle_event(:info, {:peer, _from, {:append_entries, _term, _, _, _}}, :leader, _data) do
    :keep_state_and_data
  end

  # このtermのleaderから来た。candidateだったならfollowerに戻る
  def handle_event(
        :info,
        {:peer, from, {:append_entries, _term, prev_index, prev_term, entries}},
        _state,
        data
      ) do
    matched = Log.term_at(data.log, prev_index) == prev_term
    log = if matched, do: merge(data.log, prev_index, entries), else: data.log
    data = %{data | leader: from, log: log}

    ClusterClient.send_msg(from, {:append_entries_reply, data.term, matched})
    {:next_state, :follower, data, [election_timer()]}
  end

  def handle_event(:info, {:peer, from, {:append_entries_reply, term, success}}, :leader, data)
      when term == data.term do
    if success do
      {:keep_state, put_in(data.next_index[from], Log.last_index(data.log) + 1)}
    else
      data = update_in(data.next_index[from], &max(1, &1 - 1))
      replicate(data, from)
      {:keep_state, data}
    end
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
      leader: data.leader,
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

  def handle_event({:call, from}, {:client, "LOG"}, state, data) do
    reply(from, %{
      name: data.args.name,
      term: data.term,
      role: state,
      log: Log.to_json(data.log)
    })
  end

  def handle_event({:call, from}, {:client, "APPEND " <> value}, :leader, data) do
    data = %{data | log: data.log ++ [{data.term, value}]}
    replicate_all(data)
    {:keep_state, data, [{:reply, from, ~s({"ok":true})}]}
  end

  def handle_event({:call, from}, {:client, "APPEND " <> _value}, _state, data) do
    reply(from, %{ok: false, error: "not_leader", leader: data.leader})
  end

  def handle_event({:call, from}, {:client, _other}, _state, _data) do
    reply(from, %{error: "unknown command"})
  end

  defp enter_term(data, term), do: %{data | term: term, voted_for: nil, leader: nil}

  defp election_timer, do: {:state_timeout, Enum.random(@election_timeout_ms), :election_timeout}

  defp heartbeat_timer, do: {:state_timeout, @heartbeat_ms, :heartbeat}

  defp majority?(count, data), do: count * 2 > length(data.args.peers) + 1

  defp heartbeat_all(data) do
    for {peer, _port} <- data.args.peers, do: send_append(data, peer, [])
  end

  defp replicate_all(data) do
    for {peer, _port} <- data.args.peers, do: replicate(data, peer)
  end

  defp replicate(data, peer) do
    entries = Log.entries_from(data.log, data.next_index[peer], @max_entries_per_msg)
    send_append(data, peer, entries)
  end

  defp send_append(data, peer, entries) do
    prev_index = data.next_index[peer] - 1
    prev_term = Log.term_at(data.log, prev_index)
    ClusterClient.send_msg(peer, {:append_entries, data.term, prev_index, prev_term, entries})
  end

  defp merge(log, _prev_index, []), do: log

  defp merge(log, prev_index, [{term, _command} | rest] = entries) do
    if Log.term_at(log, prev_index + 1) == term,
      do: merge(log, prev_index + 1, rest),
      else: Log.take(log, prev_index) ++ entries
  end

  defp broadcast(data, msg) do
    for {peer, _port} <- data.args.peers, do: ClusterClient.send_msg(peer, msg)
  end

  defp reply(from, map), do: {:keep_state_and_data, [{:reply, from, JSON.encode!(map)}]}
end

