defmodule Raft.Storage.LocalFile do
  @slot 64

  def load(dir), do: st(dir).meta

  def load_log(dir), do: st(dir).log

  def save_meta(dir, term, voted_for) do
    st = st(dir)
    seq = st.meta_seq + 1
    meta = %{term: term, voted_for: voted_for}
    payload = :erlang.term_to_binary(meta)
    body = <<seq::64, byte_size(payload)::16, payload::binary>>
    rec = <<:erlang.crc32(body)::32, body::binary>>
    true = byte_size(rec) <= @slot
    :ok = :file.pwrite(st.meta_fd, rem(seq, 2) * @slot, rec)
    put(dir, %{st | meta: meta, meta_seq: seq, dirty: true})
  end

  def persist!(%{args: %{data_dir: dir}, term: term, voted_for: voted_for}),
    do: save_meta(dir, term, voted_for)

  def save_log(dir, log) do
    st = st(dir)
    common = common_prefix(st.log, log, 0)
    st = if common < length(st.log), do: truncate(st, common), else: st
    st = append(st, Enum.drop(log, common))
    put(dir, %{st | log: log})
  end

  def sync(dir) do
    case st(dir) do
      %{dirty: false} ->
        :ok

      st ->
        :ok = :file.datasync(st.log_fd)
        :ok = :file.datasync(st.meta_fd)
        put(dir, %{st | dirty: false})
    end
  end

  def close(dir) do
    case Process.delete({__MODULE__, dir}) do
      nil ->
        :ok

      st ->
        :file.close(st.log_fd)
        :file.close(st.meta_fd)
        :ok
    end
  end

  defp st(dir), do: Process.get({__MODULE__, dir}) || open(dir)

  defp put(dir, st) do
    Process.put({__MODULE__, dir}, st)
    :ok
  end

  defp open(dir) do
    File.mkdir_p!(dir)
    {:ok, log_fd} = :file.open(Path.join(dir, "log"), [:read, :write, :binary, :raw])
    {:ok, meta_fd} = :file.open(Path.join(dir, "meta"), [:read, :write, :binary, :raw])
    {log, ends} = read_log(log_fd)
    {:ok, _} = :file.position(log_fd, List.last(ends, 0))
    :ok = :file.truncate(log_fd)
    {seq, meta} = read_meta(meta_fd)

    :ok = :file.sync(log_fd)
    :ok = :file.sync(meta_fd)
    :ok = sync_dir(dir)
    :ok = sync_dir(Path.dirname(Path.expand(dir)))

    st = %{
      log_fd: log_fd,
      meta_fd: meta_fd,
      ends: ends,
      log: log,
      meta: meta,
      meta_seq: seq,
      dirty: false
    }

    Process.put({__MODULE__, dir}, st)
    st
  end

  defp sync_dir(dir) do
    {:ok, fd} = :file.open(dir, [:read, :directory, :raw])

    try do
      :file.sync(fd)
    after
      :file.close(fd)
    end
  end

  defp append(st, []), do: st

  defp append(st, entries) do
    {bin, ends} =
      Enum.reduce(entries, {[], st.ends}, fn e, {acc, ends} ->
        payload = :erlang.term_to_binary(e)
        rec = <<byte_size(payload)::32, :erlang.crc32(payload)::32, payload::binary>>
        {[acc, rec], ends ++ [List.last(ends, 0) + byte_size(rec)]}
      end)

    :ok = :file.pwrite(st.log_fd, List.last(st.ends, 0), bin)
    %{st | ends: ends, dirty: true}
  end

  defp truncate(st, index) do
    ends = Enum.take(st.ends, index)
    {:ok, _} = :file.position(st.log_fd, List.last(ends, 0))
    :ok = :file.truncate(st.log_fd)
    %{st | ends: ends, dirty: true}
  end

  defp common_prefix([a | as], [a | bs], n), do: common_prefix(as, bs, n + 1)
  defp common_prefix(_, _, n), do: n

  defp read_log(fd) do
    {:ok, bin} = read_all(fd)
    parse_log(bin, 0, [], [])
  end

  defp parse_log(<<size::32, crc::32, payload::binary-size(size), rest::binary>>, pos, es, ends)
       when size > 0 do
    if :erlang.crc32(payload) == crc do
      pos = pos + 8 + size
      parse_log(rest, pos, [:erlang.binary_to_term(payload) | es], [pos | ends])
    else
      {Enum.reverse(es), Enum.reverse(ends)}
    end
  end

  defp parse_log(_torn_or_empty, _pos, es, ends), do: {Enum.reverse(es), Enum.reverse(ends)}

  defp read_meta(fd) do
    slots =
      for i <- 0..1,
          {:ok, <<crc::32, body::binary>>} <- [:file.pread(fd, i * @slot, @slot)],
          <<seq::64, len::16, payload::binary-size(len), _::binary>> <- [body],
          :erlang.crc32(binary_part(body, 0, 10 + len)) == crc,
          do: {seq, :erlang.binary_to_term(payload)}

    case Enum.max_by(slots, &elem(&1, 0), fn -> nil end) do
      nil -> {0, %{term: 0, voted_for: nil}}
      found -> found
    end
  end

  defp read_all(fd) do
    {:ok, _} = :file.position(fd, 0)

    case :file.read(fd, 64 * 1024 * 1024) do
      :eof -> {:ok, <<>>}
      other -> other
    end
  end
end
