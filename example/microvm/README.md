# microvm

lamvmgrのターゲットを[kayac/lamvms](https://github.com/kayac/lamvms)でデプロイする、動作確認用のダミーターゲットMicroVM。lamvmgrの管理対象になり得る最小のworkerを実機に立てるためのものです。

- `microvm.jsonnet` — `CreateMicrovmImage`に対応する定義。lamvmsを使う上で最低限必須なのはこのファイルだけ。`Tags`でlamvmgrのper-image設定を与えている。`lamvmgr:trigger: http`は必須(デフォルトは`none`で、明示しない限りHTTPリクエストは全て404 — imageがHTTPで到達可能になることへの明示的なopt-in)。この例では他に`lamvmgr:probe: /ping`(probe駆動のidle検知にopt-in。lamvmgr自体のデフォルトはprobe無し)/`lamvmgr:idle-timeout: 2m`/`lamvmgr:max-concurrency: 100`を与えている。`lamvmgr:suspend-max`は未指定(デフォルト0=suspendしない)なので、idleになったMicroVMはsuspendされずidle-timeout経過後にterminateされる
- `run.jsonnet` — `RunMicrovm`に対応する定義。省略するとネットワークコネクタなし(`ImageIdentifier`のみの最小構成)で起動され外から到達できなくなるため、ここでは`HTTP_INGRESS`/`SHELL_INGRESS`を有効にするために用意している。※lamvmgr経由で起動される場合の`IdlePolicy`はlamvmgrが自前の値を渡すため、ここの`IdlePolicy`はlamvms直接起動時のみ有効
- `Dockerfile` / `app.js` — probe動作確認用のダミー実装。`GET /ping`が[/ping契約](https://docs.aws.amazon.com/bedrock-agentcore/latest/devguide/runtime-http-protocol-contract.html)に従って`Healthy`/`HealthyBusy`を返し、それ以外のパスへのリクエストを受けると15〜75秒(ジッタ付き)`HealthyBusy`になる — 「レスポンスを返した後もバックグラウンド処理が続いている」ワークロードの再現。また`:9000`で[MicroVMライフサイクルフック](https://docs.aws.amazon.com/lambda/latest/dg/microvms-launching.html#microvms-launching-lifecycle-hooks)(`/aws/lambda-microvms/runtime/v1/{run,suspend,resume,terminate}`)を受け、内容をログ出力するだけの実装を用意している。`microvm.jsonnet`の`Hooks`で有効化している。`run`/`suspend`/`resume`/`terminate`のいずれかを有効化する場合、イメージビルド時にスナップショット取得の可否を判定する`/ready`フックの有効化がAWS側で必須になるため、`MicrovmImageHooks.Ready`も合わせて有効化している(`app.js`はサーバー起動完了を以て`ready`とみなす)。ランタイムフックは実機のMicroVM run/suspend/resume/terminateでのみ発火するため、`task microvm:local`(lamvmgr単体のローカル実行)では確認できない — CloudWatch Logsで見る

## 前提

- [aqua](https://aquaproj.github.io/)導入済み
- MicroVMイメージをビルドするS3バケット(環境変数`S3_BUCKET`)と`LambdaMicroVMBuildRole`(microvm.jsonnet中のMicroVMをビルドするときのロール)を用意済み
- `AWS_REGION=ap-northeast-1`(各ARNのリージョンをこれに合わせているため)

## デプロイ

```bash
export S3_BUCKET=<your-bucket>
task microvm:deploy   # = aqua exec -- lamvms deploy --microvm microvm.jsonnet
```

## ローカルからこのターゲットに繋いでみる

lamvmgrはDynamoDB Tableを必須依存とするため、ローカル実行にはdynamodb-localが必要(リポジトリルートで`docker compose up -d`)。`task microvm:local`は`AWS_ENDPOINT_URL_DYNAMODB`をdynamodb-localに向けた上でlamvmgrを起動する:

```bash
docker compose up -d   # リポジトリルートで(dynamodb-local + dynamodb-admin)
task microvm:local     # = go run ../../cmd/lamvmgr/main.go --log-level debug --domain-suffix lamvmgr.test
```

接続する(ローカルのnet/httpサーバーに直接届くので`Host`ヘッダ指定でよい):

```bash
curl -H "Host: sample.lamvmgr.test" http://localhost:8080/ -v
```

MicroVMごとの台帳レコード(SK=`VM#<microvm_id>`、`State`/`LastActivity`等)は[dynamodb-admin](http://localhost:8001)で覗ける。
