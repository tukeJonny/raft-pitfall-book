# 正誤表

『実装して学ぶ分散合意』の正誤表です。

## 初版

### モジュールとファイルの名前

次のように読み替えてください。役割の説明は変わりません。

| 場所 | 誤 | 正 |
|---|---|---|
| 第4章 22ページの表 | `Raft.ClusterClient` | `Raft.Transport.ClusterClient` |
| 第4章 22ページの表 | `Raft.ClusterListener` | `Raft.Transport.ClusterListener` |
| 第4章 22ページの表 | `Raft.ClientListener` | `Raft.Transport.ClientListener` |
| 第4章 22ページの表 | `Raft.Kv` | `Raft.Fsm.Kvs` |
| 第6章 51ページの本文、53ページの図の題 | `Raft.Storage` | `Raft.Storage.LocalFile` |
| 第7章 60ページの本文 | `Raft.Storage` | `Raft.Storage.LocalFile` |
| 第7章 62ページの本文 | `storage.ex` | `storage/local_file.ex` |

本文のコードに出てくる `ClusterClient.send_msg` や `Storage.sync` は、そのままで動きます。`node.ex` の先頭で `alias` を書いているためです。

### ディレクトリの名前

`complete` ディレクトリはありません。次のように読み替えてください。

| 場所 | 誤 | 正 |
|---|---|---|
| 第6章 51ページの本文 | `complete` ディレクトリ | `ch06/04-forget-on-restart` ディレクトリ |
| 第7章 67ページの本文 | `complete` ディレクトリ | `ch07/04-log-fsync-late` ディレクトリ |

