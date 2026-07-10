---
paths:
  - "*_test.go"
---

# このリポジトリのテストを走らせる/書くときの罠

一般的な Go テスト方針(table-driven、`t.Parallel()`、gomock)はグローバルの `~/.claude/rules/go.md` を参照。ここはこのリポジトリ固有の罠のみ。

## `go test ./...` は my-local/ サンドボックスを巻き込む

`my-local/` は git グローバル設定で除外済みのサンドボックスだが、ルートモジュール配下の Go パッケージとしてディスク上に存在する。そのため `go test ./...` / `go vet ./...` はローカルでこれを巻き込む(2026-07-10、review-static 実行時に確認)。CI は checkout したファイルしか見ないので影響なし。golangci-lint は `.golangci.yml` の `paths: [my-local]` で除外済みだが、`go test` / `go vet` には効かない。

ローカルで本体だけ検証するには `go list` で除外する:

```
go test $(go list ./... | grep -v my-local)
```

## 統合テストは dynamodb-local が必須(skip しない)

`store_integration_test.go` / `dynamodb_helper_test.go` は `newTestDynamoDB` 経由で **skip ガードなしに** dynamodb-local へ接続する。落ちていると skip ではなく**失敗**する。先に `docker compose up -d`(dynamodb-local を :8000、dynamodb-admin を :8001 で起動)しておくこと。

エンドポイントの env はテストと本番で**非対称**なので取り違えない:

- テストコード: `DYNAMODB_ENDPOINT`(未設定なら `http://localhost:8000`)
- 本番コード / `task local:run`: `AWS_ENDPOINT_URL_DYNAMODB`

## `&LifecycleConfig{...}` 直書きの nil デリファレンス panic

`*LifecycleConfig` を直接引数に取る関数(`acquireMicrovm` / `buildIdlePolicy` / `resolveTrigger` など)の単体テストで、`&LifecycleConfig{...}` をその場で組み立てると `NewApp` の非nil保証を経由しない。`NewApp` が nil を弾く4フィールド `AuthTokenTTL` / `IdleTimeout` / `DrainHeadroom` / `SuspendMax` を設定し忘れると、`*cfg.IdleTimeout` 等のデリファレンスで nil panic する(2026-07-08、`buildIdlePolicy` で実際に発生)。テストで直接構築するときはこの4つを必ず埋める(`durationPtr(...)` ヘルパーあり)。
