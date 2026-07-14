# CLAUDE.md — lamvmgr

## プロジェクトの現状

v0.1.0として公開済み。API・設定スキーマはまだ安定版を宣言していない(v0系)ため、破壊的変更があり得る前提。シグネチャ変更時は呼び出し元も同じ変更の中で直接書き換え、旧シグネチャとの並存実装(旧関数を残したままの新関数追加等)は作らない。

設計の全体像は `docs/ja/design.md`(日本語)/ `docs/en/design.md`(English) を参照。実装が変わったらこのファイルとdocsをコード側に合わせて直す(旧`spec.md`/`redesign.md`は現行コードと乖離しすぎたため削除済み)。

## 動機

[`mashiike/canyon`](https://github.com/mashiike/canyon)(WebhookをSQS経由で非同期ジョブに回す既存フレームワーク)はLambdaのフリーズ制約への対処だったが、フリーズしないLambda MicroVMsなら同じ問題をSQSなしで解ける。設計の血統は[`fujiwara/lamux`](https://github.com/fujiwara/lamux)で、データプレーン(玄関・ルーティング)はそのまま踏襲し、lamuxに無い「MicroVMのライフサイクル管理」がlamvmgr固有の役割。

## 中核の設計思想

- 一番の関心事は**MicroVMのライフサイクル管理**。Routingはその一部という位置づけで、独立した第一級概念として扱わない
- ライフサイクルの起点はAWS Lambda MicroVMs APIの`RunMicrovm`ペイロード。`Suspend`/`Resume`/`TerminateMicrovm`は`MicrovmIdentifier`(実行時に決まる値)しか持たないため、configスキーマの土台にはならない

## 決定済みで再検討不要な設計判断

- **per-image設定はAWSリソースタグから読む。** `LifecycleConfig`(CLIフラグ由来のデフォルト値)を各MicroVM imageのAWSタグで上書きする(`config.go`の`ApplyTags`)
- **`ApplyTags`のタグ↔フィールド対応はreflectionベースで実装する。** フィールド数が少ない(2026-07-13時点で8)ため「過剰工学では」という指摘をレビューで受けたが却下済み。理由: `LifecycleConfig`はこのアプリで最も変更頻度が高い箇所であり、直接if文方式だと「フィールド追加時にタグ対応を書き忘れる」という構造的なバグを招きやすい。`lamvmgrtag`構造体タグをフィールド定義と同じ行に書く現方式を維持する
- **DynamoDB Table 1つを必須依存とする(fail-hard)。** probeの有無で依存が変わる条件分岐は作らない。テーブルは起動時に自動作成(`--no-auto-ensure`でIaC管理に切替可、その場合も存在検証は行う)。同じ`--auto-ensure`/`--no-auto-ensure`は、Lambda実行時はEventBridge Schedulerのschedule groupのensure/検証も対象にする(ローカル実行はEventBridgeを使わないため対象外)
- **`LifecycleConfig.Trigger`(2026-07-08決定)。** `none`/`http`のstring enum(将来`sqs`等を追加できる余地を残す設計)。デフォルトは`none`で、`http`を明示した imageだけが`ServeHTTP`から到達可能になる(config確定直後・`acquireMicrovm`より前の早期404)。無効な値(タグのtypo等)は`resolveMaxConcurrency`の寛容なデフォルトへのフォールバックとは非対称に、安全側の`none`にフォールバックするfail-closed設計(`resolveTrigger`)。既存のSUSPENDED/RUNNINGなMicroVM自体は変化させない — あくまで「今来たHTTPリクエストを処理するか」の判定であり、probe等の他のライフサイクル管理には影響しない
- **probeスケジュール(EventBridge Schedule)はMicroVMがsuspend/terminateされた時点で必ずDELETEする(DISABLEでの温存はしない)。** 理由: DISABLEされたスケジュールは二度と発火せず、ネイティブterminateを検知してDELETEする経路が失われ孤児スケジュールが残るバグがあった。DISABLE→再有効化という最適化は、API呼び出し回数の実測(DISABLE方式4回 vs DELETE方式3回)で優位性が無いことが判明したため廃止(2026-07-08決定)

## 決定済みのライフサイクル方針(2026-07-07)

- **1 MicroVM = 同時接続1**(Lambdaの実行環境と同じモデル)。VMがBusyのとき新リクエストが来たら新VMをRunするのが想定挙動(デフォルト無制限)。RUNNING VMへの相乗り(warm再利用)はしない
- probeは「一度受けたリクエストの処理(レスポンス後のバックグラウンド継続分)がまだ続いているからBusy」を検知するための機構。warmプール用途ではない
- **probe-lessモード(Probe未設定)は正式な仕様。今後も消さない。** idle検知の方法が違うだけで、idle後の退場パイプライン自体はprobe駆動と共通: `idle-timeout: 0`ならレスポンス後に即terminate、`idle-timeout > 0`ならレスポンス後idle待機してTier 1再利用候補になり、経過後に退役(`suspend-max > 0`ならsuspend、それ以外はterminate)する
- `Max`のような台数上限パラメータは作らない。同時実行数制御を将来入れる場合はLambdaのReserved Concurrencyと同じ見た目・命名・挙動(上限到達で429、キューイングなし)に揃える
- ルーティングにワイルドカードが入る想定はない(過去に「未着手」と書かれていたのは旧世代の紛れ込み)

## 未確定・要確認

コード中に`仮:`とマークした箇所がある(`lamvmgr.go`の`Listen`/`Prefix`フラグ名)。

## PR / コミット規約

- **PR タイトルは英語のみ。** Description は英語を先に書き、続けて日本語訳を添える(`.github/PULL_REQUEST_TEMPLATE.md` の規約に従う)。
- **コミットメッセージは Conventional Commits 形式で英語を先に、続けて日本語。** 本文末尾に `Co-Authored-By:` トレーラーを付与する。
