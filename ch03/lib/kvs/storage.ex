defmodule Kvs.Storage do
  def load_log(dir) do
    case File.read(path(dir)) do
      {:ok, text} -> String.split(text, "\n", trim: true)
      {:error, :enoent} -> []
    end
  end

  def append_log(dir, command) do
    File.mkdir_p!(dir)
    File.write!(path(dir), command <> "\n", [:append])
  end

  defp path(dir), do: Path.join(dir, "log")
end
