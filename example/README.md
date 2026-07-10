# example

lamvmgrをAWS Lambda上で動かす一連の動作確認環境。

- `microvm/` — lamvmgrの管理対象になるダミーMicroVM(`kayac/lamvms`でデプロイ)。詳細は`microvm/README.md`参照
- `lamvmgr/` — lamvmgr本体をAWS Lambda(`provided.al2023`カスタムランタイム)にデプロイする定義(`lambroll`)。Function URL(認証なし)も一緒にデプロイする
- `terraform/` — lamvmgr Lambda関数の実行ロールと、EventBridge SchedulerがlamvmgrのLambda関数を呼び出すためのロールを作成するTerraformコード
- `../aqua.yaml`(リポジトリトップレベル) — このexample全体で使うCLIツール(`kayac/lamvms`, `fujiwara/lambroll`, `go-task/task`, `hashicorp/terraform`)のバージョン管理
- `Taskfile.yaml` — `microvm/`・`lamvmgr/`・`terraform/`それぞれの`Tasks.yaml`を[includes](https://taskfile.dev/usage/#including-other-taskfiles)で束ねるだけのルート。実際のタスクは各ディレクトリの`Tasks.yaml`にある。サブディレクトリ側は`Taskfile.yaml`だとgo-taskのデフォルト探索対象になり、そのディレクトリで直接`task`を叩いたときに誤ってrootを経由せず単独実行されてしまうため、あえて非標準の`Tasks.yaml`という名前にしている

タスクは`<ディレクトリ名>:<タスク名>`で呼ぶ(例: `task lamvmgr:build`)。

## セットアップの流れ

### 1. IAMロールを作成する

tfstateはS3に置く前提。`TFSTATE_URL`(`s3://bucket/key`形式)を指定して初期化する:

```bash
export TFSTATE_URL=s3://<your-bucket>/lamvmgr-example/terraform.tfstate
task terraform:init
task terraform:plan
```

内容を確認の上、適用は各自の判断で実行してください(`cd terraform && terraform apply`)。

作成されるロール:
- `lamvmgr-example-function` — lamvmgr Lambda関数の実行ロール
- `lamvmgr-example-scheduler` — EventBridge Schedulerがlamvmgrを呼び出すためのロール

DynamoDB Table(`lamvmgr`)とEventBridge Schedulerのschedule group(`lamvmgr`)はterraformでは作らない。lamvmgrがデフォルト(`--auto-ensure`)で起動時に自分で作成するため、terraformはそのためのIAM権限(`dynamodb:CreateTable`/`scheduler:CreateScheduleGroup`等)を付与するだけにしている。IaC側で作りたい場合は`LAMVMGR_AUTO_ENSURE=false`にすれば存在検証のみになる。

`lamvmgr/function.jsonnet`はこの2つのロール名をアカウントID(`caller_identity`)と組み合わせて直接参照している。`terraform/variables.tf`のデフォルト値(`function_role_name`/`scheduler_role_name`)を変更する場合は、`function.jsonnet`側も揃えて変更すること。

MicroVMs系のAPI権限(`lambda:RunMicrovm`等)はリソースARNの形式が不明なため`Resource: "*"`にしている。実際の権限モデルが判明次第絞ることを推奨する。

### 2. ダミーMicroVMをデプロイする

```bash
export S3_BUCKET=<your-bucket>
task microvm:deploy
```

詳細は`microvm/README.md`を参照。

### 3. lamvmgr Lambdaをデプロイする

```bash
task lamvmgr:build   # bootstrapをビルド(linux/arm64)
task lamvmgr:deploy  # lambrollでデプロイ(Function URL込み)
task lamvmgr:status  # デプロイ状況を確認
```

### 4. 動作確認

`task lamvmgr:status`の出力に表示される`FunctionUrl`に対して、ダミーMicroVMのimage名(`microvm/microvm.jsonnet`の`Name`、既定では`sample`)を**X-Forwarded-Hostヘッダ**で指定してアクセスする(Function URLはHostヘッダで関数へのルーティングを行うためHostは上書きしない。lamvmgrはX-Forwarded-Hostを優先して読む):

```bash
curl -H "X-Forwarded-Host: sample.lamvmgr.test" <function-url> -v
```

**`-H "Host: ..."` で上書きしないこと**: Function URLのフロントエンドはTLS SNIで解決した実ドメイン(`*.lambda-url.<region>.on.aws`)とHTTPの`Host`ヘッダの一致を検証しており、不一致だと`403 AccessDeniedException`(`x-amzn-ErrorType`ヘッダ付き、CloudWatchログにも記録が残らない)でlamvmgrに到達する前に弾かれる。ヘッダ名を`X-Forwarded-Host`にすればHostは実ドメインのままで済み、lamvmgr側(`requestHost`)がそちらを優先して読む。

EventBridge Schedulerによるprobe tickはFunction URLを経由せず、Lambda関数を直接Invokeする(`terraform`で作成した`lamvmgr-example-scheduler`ロールを使用)。Function URLはあくまで外部からのプロキシアクセス確認用。

ローカルからダミーMicroVMに直接繋いで確認したい場合は`task microvm:local`(`microvm/README.md`参照)。

### probeライフサイクルの観測シナリオ

ダミーMicroVMは「リクエストを受けると15〜75秒`HealthyBusy`になる」ので、以下の順で probe → idle → terminate の一周を観測できる。ログ(`aws logs tail /aws/lambda/lamvmgr-example --follow`)と併走させると分かりやすい。この例のタグは`trigger=http`(必須。無いと全リクエストが404)/`probe=/ping`/`idle-timeout=2m`で、`suspend-max`は未指定(デフォルト0=suspendしない)。よってidleになったMicroVMはsuspendされず、idle-timeout経過後にterminateされる(suspend/resumeは経由しない)。

1. **プロキシ + probe開始**: 上記curlで200が返る。probeスケジュールが作られている:
   `aws scheduler list-schedules --group-name lamvmgr`(`lamvmgr-probe-<microvm_id>`がENABLED)
2. **busy保護**: リクエスト直後の数tickはappが`HealthyBusy`を返すため、台帳のレコードは`active`のまま。`aws dynamodb scan --table-name lamvmgr`でMicroVMのレコード(SK=`VM#<microvm_id>`)の`State`が`active`であることを確認
3. **idle追跡**: busyが明けると`State`が`idle`になり、`LastActivity`にidleストリークの起点時刻が入る
4. **terminate**: idle-timeout(2m)経過後のtickで`terminated idle microvm`(Infoログ)。MicroVMがterminateされ、probeスケジュールはDELETEされ、台帳レコードも消える
5. **偽装耐性(negative)**: `curl -X POST -H "X-Forwarded-Host: lamvmgr.test" <function-url>/internal/probe` → 404(内部トークンなしでは内部APIに到達できない)

## 前提

- [aqua](https://aquaproj.github.io/) 導入済み(`aqua.yaml`で`lamvms`/`lambroll`/`task`/`terraform`のバージョンを固定。`task`コマンド自体もaqua管理下にあるため、PATHが通っていなければ`aqua exec -- task ...`で実行する。`terraform`タスクは内部で`aqua exec -- terraform`を呼ぶので素の`terraform`は不要)
- `AWS_REGION=ap-northeast-1`(各リソースのリージョンをこれに合わせているため。S3 backendの`region`はこの環境変数から自動解決される)
