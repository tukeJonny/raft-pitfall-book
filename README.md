# raft-pitfall-book
冬コミ2026 実装して学ぶ分散合意 の書籍で扱ったコード一式を置く予定のリポジトリ

## 動作確認について

Ubuntu 26.04.1 LTS (resolute) で動作確認をしております。
LazyFSは第７章の電源断シナリオにおいてのみ利用しますが、こちらについてはLinux環境を前提とします(FUSEのため)。

それ以外の章については、上記環境以外であっても、各種言語や各種ツールの対応範囲で利用可能かと思われますが、実際に動作確認できているわけではありません。

## 環境準備

### 共通で必要なもの

以下が必要です

* Elixir
* Java, Leiningen
* TLC

Nixをご利用の場合、当ディレクトリで以下を実行することで一式が揃います。

```shell
$ nix develop
```

flakesを有効にしていない場合は、以下のように実行します。

```shell
nix --extra-experimental-features 'nix-command flakes' develop
```

Nixをご利用にならない方は、以下のバージョンを目安に入れてください。

| ツール | バージョン |
|---|---|
| Elixir | 1.18 (Erlang/OTP 27) |
| Java | 21 |
| Leiningen | 2.12 |
| TLA+ tools | 1.7.4 |

### 第７章の電源断試験に必要なLazyFS

[LazyFSのInstallation](https://github.com/dsrhaslab/lazyfs#installation)に従ってビルドしてください。
`/etc/fuse.conf` の変更と、手動でのマウントは要りません。マウントの処理はJepsenテストが行います。

Revision: `3edad01aa936b81fed9bd64e47e725fc5ef6c977` 

ビルドしたら以下のように環境変数を指定します。

```shell
export LAZYFS_BIN="$HOME/lazyfs/lazyfs/build/lazyfs"
```

## 出力の差異に関すること

### TLCの出力

* 違反を検出したときの出力結果の順序は実行ごとに変動し得ます。例えば第２章の `LivenessWF.cfg` において、本書 `Back to state 4` が `Back to state 2` とかになる場合がありますが、実行結果として正常です。
## 正誤表

[正誤表](errata.md)にまとめています。

