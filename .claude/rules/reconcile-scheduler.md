---
paths:
  - "reconcile.go"
  - "consumer.go"
---

# reconcileScheduler が per-VM tick 所有をやめた理由

`docs/{ja,en}/design.md` の tick セクションは `reconcileScheduler` の**挙動**だけを説明する。ここには、この設計に至った理由と、退行させないための注意点を書く。

## 解決した事故: per-VM tick 所有だと孤児レコードが生まれる

`reconcileScheduler` が置き換えた旧 `localProbeScheduler`(削除済み)は、「その MicroVM を起動したプロセス」だけが goroutine で tick を保持するモデルだった。デプロイやスケールインでそのプロセスが死ぬと、tick を失った Idle レコードが台帳に孤児として残り、次に別プロセスが MicroVM Selection Tier 1 でそのレコードを claim しても実体の MicroVM は既に無く、プロキシ失敗としてユーザーに露出していた。`reconcileScheduler` は「誰が起動したか」を問わず毎ラウンド台帳全体を Scan して全レコードを reconcile することでこの問題自体を消している。per-VM の `Start`/`Stop` 呼び出しを復活させる変更(例: 特定のレコードだけ tick 対象から外す最適化)を入れる際は、死んだプロセスが所有していたレコードが孤児化しないことを確認すること。

## `TICK#ALL` リースは正しさの要件ではなく、コスト最適化

`ClaimTick`(store.go)が実装する `TICK#ALL` リースを外しても、正しさは壊れない。複数プロセスが同じラウンドで重複して Scan+`runProbeTick` を実行しても、`runProbeTick` 側の claim-before-act([[ledger-concurrency]] 参照)が単一の勝者に収束させるため、重複 tick は「probe 呼び出しと DynamoDB 読み取りがプロセス数倍になる」というコストの問題に過ぎない。リースはこのコストを避けるためだけに存在する。「リースが無いと壊れる」という前提でリース関連のコードを厚くしない。

## `probeScheduler` の `Start`/`Stop` は reconcile 系では no-op

`reconcileScheduler.Start` / `Stop` は何もしない — 台帳の全レコードが毎ラウンド対象になるため、per-VM の開始・停止という概念自体が無い。`eventBridgeProbeScheduler`(Lambda 用)と同じ interface を実装しているが、意味的には別物であることに注意する。
