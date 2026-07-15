---
paths:
  - "config.go"
---

# LifecycleConfig にフィールドを足すとき

`LifecycleConfig`(config.go)はこのアプリで最も変更頻度が高い構造体。per-image 設定は AWS リソースタグから読み、`ApplyTags` が reflection で各フィールドへマップする。この方式には**コンパイラが捕まえない罠が2つ**あり、`docs/ja/design.md` の「フィールド追加時にタグ配線を書き忘れることが起こり得ない」という記述はこの2点を打ち消していないことに注意する。

## 罠1: `lamvmgrtag` を書き忘れると黙ってタグ上書き不可になる

`lifecycleConfigTags()` はフィールド定義行の `lamvmgrtag:"..."` 構造体タグを reflection で読んで配線する。フィールドを足しても `lamvmgrtag` を付けなければ、そのフィールドは**コンパイルエラーも警告も出さずに** AWS タグ上書きの対象から外れる(CLI フラグ由来のデフォルト値のまま固定される)。新フィールドには必ず定義行に `lamvmgrtag:"<tag-name>"` を書く。

## 罠2: 対応していない型を足すと実行時に落ちる(コンパイルは通る)

`lifecycleConfigTagParser` の型 switch は `*string` / `*time.Duration` / `int32` の3種類だけを解釈する。これ以外の型(例: `bool`、`int`、`[]string`)のフィールドに `lamvmgrtag` を付けると、default 分岐が `no tag parser registered for type ...` エラーを返し、`lifecycleConfigTags()` の初期化 → `NewApp` / `ApplyTags` が**実行時に失敗**する。コンパイルは通ってしまうので、新しい型を足すときは `lifecycleConfigTagParser` に parser を追加すること。

## ポインタ型フィールドの非nil契約

`AuthTokenTTL` / `IdleTimeout` / `SuspendMax` の3つは、`NewApp` が nil を弾く(non-nil を保証する)。本番コードはこれらを `*cfg.IdleTimeout` のように nil チェックなしで直接デリファレンスするため、新しいポインタ型フィールドを「デリファレンス前提」で追加するなら `NewApp` に nil ガードを足す。`Probe` / `ExecutionRoleArn` は nil 許容(使う側が `cfg.X == nil` か `aws.ToString` でガード)。

## mirage型ピボットで撤去したフィールド(2026-07-15)

`MaxConcurrency`(同時実行数制限・429)と`DrainHeadroom`(アイドルVM再利用時の残り寿命ガード)は、配置(MicroVM Selection Tier 1/2)そのものが無くなったため撤去した。`Trigger`(HTTPトリガーの有無)も同じピボットで撤去済み。`DrainHeadroom`が担っていた「環境の最大寿命/AWSの8h上限へのプロアクティブな対応」という関心は、Phase 3(ライフサイクル反転)で改めて設計し直す想定(旧フィールド名・タグ名は引き継がない)。新フィールドを足すときにこれらの名前を復活させる場合は、意味が変わっている前提で設計すること。
