defmodule Raft.Node do
  @behaviour :gen_statem

  alias Raft.{Fsm.Kvs, Log, Transport.ClusterClient}
  alias Raft.Storage.LocalFile, as: Storage

  # 200ms ~ 1000ms。散らばりを大きく取るほど、意図しないSplit Voteのリスクを下げられる
  @election_timeout_ms 200..1_000

  # ハートビートのインターバル (選挙タイマーより十分短くする (§5.6))
  @heartbeat_ms 50

  @max_entries_per_msg 16

  @fsync_interval_ms 100

  @client_timeout_ms 1_000

  def child_spec(args), do: %{id: __MODULE__, start: {__MODULE__, :start_link, [args]}}

  def start_link(args), do: :gen_statem.start_link({:local, __MODULE__}, __MODULE__, args, [])

  @impl true
  def callback_mode, do: [:handle_event_function, :state_enter]

  @impl true
  def init(args) do
    %{term: term, voted_for: voted_for} = Storage.load(args.data_dir)

    data = %{
      args: args,
      term: term,
      voted_for: voted_for,
      votes: MapSet.new(),
      leader: nil,
      log: Storage.load_log(args.data_dir),
      next_index: %{},
      match_index: %{},
      commit_index: 0,
      last_applied: 0,
      kv: Kvs.new(),
      pending: %{}
    }

    {:ok, :follower, data, [fsync_timer()]}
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

    save_vote(data)

    broadcast(
      data,
      {:request_vote, data.term, Log.last_index(data.log), Log.last_term(data.log)}
    )

    {:keep_state, data, [election_timer()]}
  end

  def handle_event(:enter, _old_state, :leader, data) do
    next = Log.last_index(data.log) + 1

    data = %{
      data
      | leader: data.args.name,
        next_index: Map.new(data.args.peers, fn {peer, _port} -> {peer, next} end),
        match_index: Map.new(data.args.peers, fn {peer, _port} -> {peer, 0} end)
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

  def handle_event({:timeout, :fsync}, _, _state, data) do
    Storage.sync(data.args.data_dir)
    {:keep_state_and_data, [fsync_timer()]}
  end

  # 自分より大きいtermを見たら、followerに戻ってから同じメッセージを処理し直す
  def handle_event(:info, {:peer, _from, msg} = event, _state, data)
      when is_tuple(msg) and tuple_size(msg) >= 2 and is_integer(elem(msg, 1)) and
             elem(msg, 1) > data.term do
    {:next_state, :follower, enter_term(data, elem(msg, 1)), [{:next_event, :info, event}]}
  end

  def handle_event(
        :info,
        {:peer, from, {:request_vote, term, last_index, last_term}},
        _state,
        data
      ) do
    granted =
      term == data.term and data.voted_for in [nil, from] and
        up_to_date?(last_index, last_term, data.log)

    if granted do
      data = %{data | voted_for: from}
      save_vote(data)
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
  def handle_event(:info, {:peer, from, {:append_entries, term, _, _, _, _}}, _state, data)
      when term < data.term do
    ClusterClient.send_msg(from, {:append_entries_reply, data.term, false, 0})
    :keep_state_and_data
  end

  # Election Safetyが守られていれば起きない
  def handle_event(:info, {:peer, _from, {:append_entries, _term, _, _, _, _}}, :leader, _data) do
    :keep_state_and_data
  end

  # このtermのleaderから来た。candidateだったならfollowerに戻る
  def handle_event(
        :info,
        {:peer, from, {:append_entries, _term, prev_index, prev_term, entries, leader_commit}},
        _state,
        data
      ) do
    matched = Log.term_at(data.log, prev_index) == prev_term
    data = %{data | leader: from}
    data = if matched, do: put_log(data, merge(data.log, prev_index, entries)), else: data

    match_index = if matched, do: prev_index + length(entries), else: 0

    ClusterClient.send_msg(from, {:append_entries_reply, data.term, matched, match_index})

    commit_index =
      if matched,
        do: max(data.commit_index, min(leader_commit, match_index)),
        else: data.commit_index

    {data, replies} = apply_committed(%{data | commit_index: commit_index})
    {:next_state, :follower, data, [election_timer() | replies]}
  end

  def handle_event(
        :info,
        {:peer, from, {:append_entries_reply, term, success, match_index}},
        :leader,
        data
      )
      when term == data.term do
    if success do
      match_index = max(match_index, data.match_index[from])
      data = put_in(data.match_index[from], match_index)
      data = put_in(data.next_index[from], match_index + 1)

      if match_index < Log.last_index(data.log), do: replicate(data, from)
      advance_commit(data)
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
      commit: data.commit_index,
      log: Log.to_json(data.log)
    })
  end

  def handle_event({:call, from}, {:client, line}, state, data) do
    cond do
      not Kvs.command?(line) ->
        reply(from, %{error: "unknown command"})

      state != :leader ->
        reply(from, %{ok: false, error: "not_leader", leader: data.leader})

      true ->
        data = put_log(data, data.log ++ [{data.term, line}])
        key = {Log.last_index(data.log), data.term}
        data = put_in(data.pending[key], from)
        replicate_all(data)
        {:keep_state, data, [{{:timeout, {:client, key}}, @client_timeout_ms, nil}]}
    end
  end

  def handle_event({:timeout, {:client, key}}, _, _state, data) do
    case pop_in(data.pending[key]) do
      {nil, _data} -> :keep_state_and_data
      {from, data} -> {:keep_state, data, [{:reply, from, ~s({"error":"timeout"})}]}
    end
  end

  defp advance_commit(data) do
    last = Log.last_index(data.log)
    matches = [last | Map.values(data.match_index)]

    n =
      Enum.find(last..(data.commit_index + 1)//-1, data.commit_index, fn n ->
        Log.term_at(data.log, n) == data.term and
          majority?(Enum.count(matches, &(&1 >= n)), data)
      end)

    {data, replies} = apply_committed(%{data | commit_index: n})
    {:keep_state, data, replies}
  end

  defp apply_committed(data) do
    range = (data.last_applied + 1)..data.commit_index//1

    Enum.reduce(range, {data, []}, fn i, {data, replies} ->
      {term, command} = Log.entry_at(data.log, i)
      {kv, result} = Kvs.apply(data.kv, command)

      case pop_in(%{data | kv: kv, last_applied: i}.pending[{i, term}]) do
        {nil, data} -> {data, replies}
        {from, data} -> {data, [{:reply, from, result} | replies]}
      end
    end)
  end

  defp save_vote(data) do
    Storage.persist!(data)
    Storage.sync(data.args.data_dir)
  end

  defp put_log(%{log: log} = data, log), do: data

  defp put_log(data, log) do
    Storage.save_log(data.args.data_dir, log)
    %{data | log: log}
  end

  defp fsync_timer, do: {{:timeout, :fsync}, @fsync_interval_ms, nil}

  defp up_to_date?(last_index, last_term, log),
    do: {last_term, last_index} >= {Log.last_term(log), Log.last_index(log)}

  defp enter_term(data, term) do
    data = %{data | term: term, voted_for: nil, leader: nil}
    save_vote(data)
    data
  end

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

    ClusterClient.send_msg(
      peer,
      {:append_entries, data.term, prev_index, prev_term, entries, data.commit_index}
    )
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

