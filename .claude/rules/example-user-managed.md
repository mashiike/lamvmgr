---
paths:
  - "example/**"
---

# example/ はユーザー管理領域

`example/` 配下(terraform / lambroll デプロイ例 / Tasks.yaml / aqua / `example/microvm/` 等)は、**ユーザー自身が AI セッションとは別に、AWS 実機での検証準備のために構築している領域**(2026-07-08 本人確認済み)。

- ここの未追跡ファイルや staged 変更を「依頼外の余剰」「別の何かの混入」として報告しない
- AI 側から編集しない(明示的な依頼があった場合を除く)
- コードレビューのスコープ判定でも「ユーザー管理領域」として扱い、指摘対象から外す

ルート `Taskfile.yaml` が `example: taskfile: ./example/Tasks.yaml` で取り込んでいるが、この取り込み自体はユーザーが設定したもの。
