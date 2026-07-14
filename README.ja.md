# lamvmgr

[English](README.md)

lamvmgrは[AWS Lambda MicroVMs](https://docs.aws.amazon.com/lambda/latest/dg/lambda-microvms-guide.html)のライフサイクルマネージャです。HTTPリクエストを受け、リクエストのHostから対象MicroVM imageを解決し、必要に応じてMicroVMをRun/Resume/再利用してリバースプロキシする一方で、そのMicroVMのidle-timeout/suspend/terminateといったライフサイクルも管理します。

データプレーン(Hostベースのルーティング、domain-suffixの考え方)は[`fujiwara/lamux`](https://github.com/fujiwara/lamux)を踏襲しており、その上に載るMicroVMのライフサイクル管理がlamvmgr固有の役割です。設計の全体像は[docs/ja/design.md](docs/ja/design.md)を参照してください。

## インストール

### go install

```bash
go install github.com/mashiike/lamvmgr/cmd/lamvmgr@latest
```

### GitHub Releases

ビルド済みバイナリも[GitHub Releases](https://github.com/mashiike/lamvmgr/releases)から公開予定です。

## クイックスタート

### ローカルで動かす

lamvmgrは台帳としてDynamoDBテーブルを必要とします。ローカル開発では同梱の`docker-compose.yaml`でDynamoDB Local(と`http://localhost:8001`のdynamodb-admin)を起動できます:

```bash
docker compose up -d
export AWS_REGION=us-east-1  # 任意のリージョンで良いが、dynamodb-local相手でもAWS SDKが要求する
export AWS_ENDPOINT_URL_DYNAMODB=http://localhost:8000
go run ./cmd/lamvmgr --domain-suffix=lamvmgr.test --default-trigger=http
```

`RunMicrovm`/`SuspendMicrovm`/`ResumeMicrovm`/`TerminateMicrovm`はローカル起動でも実際のAWS Lambda MicroVMs APIを呼び出します(ローカル化されるのは台帳のみ)。上記の`--default-trigger=http`は全imageをデフォルトで到達可能にする設定で、本番では到達させたいimageだけに`lamvmgr:trigger=http`タグを付ける([Configuration](#configuration)参照)。対象image名をサブドメイン(または`X-Forwarded-Host`、[Production notes](#production-notes)参照)としてリクエストします:

```bash
curl -H "X-Forwarded-Host: <image>.lamvmgr.test" http://localhost:8080/
```

### Lambdaへデプロイする

一連のデプロイ例(TerraformによるIAM作成、`lambroll`/`kayac/lamvms`によるlamvmgr本体とサンプルMicroVM imageのデプロイ)は[example/](example/)を参照してください。

## Configuration

設定は2層構造です。CLIフラグ/環境変数がデプロイ全体のデフォルト値を決め、各MicroVM image自身のAWSタグがimageごとに個別のフィールドを上書きします(`config.go`の`ApplyTags`)。タグキーは下表のフラグ名から`--default-`を除いたものに、`--resource-tag-prefix`(デフォルト`lamvmgr:`)を付けたものです。例えば`--default-idle-timeout`はタグ`lamvmgr:idle-timeout`になります。

### CLIフラグ / 環境変数

| フラグ | 環境変数 | デフォルト | 説明 |
|---|---|---|---|
| `--color` | `LAMVMGR_COLOR` | `true` | ログのカラー出力を有効化 |
| `--log-format` | `LAMVMGR_LOG_FORMAT` | `text` | ログ形式(`text`または`json`) |
| `--log-level` | `LAMVMGR_LOG_LEVEL` | `info` | ログレベル(`debug`/`info`/`warn`/`error`) |
| `--[no-]auto-ensure` | `LAMVMGR_AUTO_ENSURE` | `true` | 起動時にDynamoDBテーブル(Lambda実行時はEventBridge Schedulerのschedule groupも)が無ければ作成する。`--no-auto-ensure`では存在検証のみ行う(IaC管理の場合向け) |
| `--domain-suffix` | `LAMVMGR_DOMAIN_SUFFIX` | *(必須)* | MicroVM image名を解決するために取り除くホスト名サフィックス。例: `example.com`なら`<image>.example.com`から解決 |
| `--default-trigger` | `LAMVMGR_DEFAULT_TRIGGER` | `none` | このimageのMicroVMを到達可能にするエントリポイント。`none`(HTTPリクエストは404)または`http`。per-image上書き: タグ`lamvmgr:trigger` |
| `--default-probe` | `LAMVMGR_DEFAULT_PROBE` | *(未設定)* | MicroVMがbusy/idleかを尋ねるprobeパス。未設定ならin-flightリクエストの有無のみでidleを判定。per-image上書き: タグ`lamvmgr:probe` |
| `--default-idle-timeout` | `LAMVMGR_DEFAULT_IDLE_TIMEOUT` | `2m` | MicroVMを退役(terminate。`suspend-max`も設定されていれば先にsuspend)させるまでのidle継続時間。`0`はidleになる瞬間に即退役。per-image上書き: タグ`lamvmgr:idle-timeout` |
| `--default-auth-token-ttl` | `LAMVMGR_DEFAULT_AUTH_TOKEN_TTL` | `15m` | MicroVM認証トークンの有効期間(1分〜60分)。per-image上書き: タグ`lamvmgr:auth-token-ttl` |
| `--default-execution-role-arn` | `LAMVMGR_DEFAULT_EXECUTION_ROLE_ARN` | *(未設定)* | MicroVM実行時に引き受けるIAMロールARN。未設定ならimage自身のデフォルト実行ロールを使用。per-image上書き: タグ`lamvmgr:execution-role-arn` |
| `--default-max-concurrency` | `LAMVMGR_DEFAULT_MAX_CONCURRENCY` | `10000` | このimageで同時にリクエストを実行するMicroVMの最大数。超過時は429(キューイングなし)。per-image上書き: タグ`lamvmgr:max-concurrency` |
| `--default-drain-headroom` | `LAMVMGR_DEFAULT_DRAIN_HEADROOM` | `10m` | idleなMicroVMが再利用されるために必要な、プラットフォームの8時間上限までの最小残り寿命。per-image上書き: タグ`lamvmgr:drain-headroom` |
| `--default-suspend-max` | `LAMVMGR_DEFAULT_SUSPEND_MAX` | `0` | idleなMicroVMがSuspended状態に留まれる最大時間。`0`はSuspendedステージ自体を無効化。per-image上書き: タグ`lamvmgr:suspend-max` |
| `--resource-tag-prefix` | `LAMVMGR_RESOURCE_TAG_PREFIX` | `lamvmgr:` | 各per-imageタグキーに付与するプレフィクス |
| `--config-cache-ttl` | `LAMVMGR_CONFIG_CACHE_TTL` | `5m` | AWSタグから解決したper-imageの`LifecycleConfig`を再解決までキャッシュする時間 |
| `--not-found-cache-ttl` | `LAMVMGR_NOT_FOUND_CACHE_TTL` | `10s` | 見つからなかったimage名を再解決までキャッシュする時間 |
| `--probe-interval` | `LAMVMGR_PROBE_INTERVAL` | `1m` | probe設定されたMicroVMをprobeする間隔。Lambda実行時はEventBridge Schedulerが扱える最も近い値に調整される |
| `--scheduler-group-name` | `LAMVMGR_SCHEDULER_GROUP_NAME` | `lamvmgr` | probeスケジュールを作成するEventBridge Schedulerのschedule group |
| `--scheduler-role-arn` | `LAMVMGR_SCHEDULER_ROLE_ARN` | *(未設定)* | EventBridge Schedulerがprobe tickのためにこの関数を呼び出す際に引き受けるIAMロールARN。`probe`を使うimageがある場合のみ必須 |
| `--dynamodb-table` | `LAMVMGR_DYNAMODB_TABLE` | `lamvmgr` | lamvmgr自身の台帳用DynamoDBテーブル |
| `--listen` | `LAMVMGR_LISTEN` | `:8080` | ローカル実行(非Lambda)時のリスンアドレス |
| `--prefix` | `LAMVMGR_PREFIX` | *(空)* | HTTPハンドラのパスプレフィクス |

最新かつ正確な一覧は`lamvmgr --help`で確認してください。

### per-image AWSタグ

各MicroVM imageは、上記の対応する`--default-*`フラグ(意味は各フラグの説明を参照)をAWSリソースタグで上書きできます。タグキーには`--resource-tag-prefix`(デフォルト`lamvmgr:`)が付きます:

| タグ(デフォルトプレフィクス付き) | 型 | 上書き対象 |
|---|---|---|
| `lamvmgr:trigger` | `none` \| `http` | `--default-trigger` |
| `lamvmgr:probe` | 文字列(パス) | `--default-probe` |
| `lamvmgr:idle-timeout` | duration | `--default-idle-timeout` |
| `lamvmgr:auth-token-ttl` | duration | `--default-auth-token-ttl` |
| `lamvmgr:execution-role-arn` | 文字列(IAMロールARN) | `--default-execution-role-arn` |
| `lamvmgr:max-concurrency` | 整数 | `--default-max-concurrency` |
| `lamvmgr:drain-headroom` | duration | `--default-drain-headroom` |
| `lamvmgr:suspend-max` | duration | `--default-suspend-max` |

`lamvmgr:trigger`に不正な値(タグのtypo等)が入っている場合、CLIデフォルトへは戻らず安全側の`none`にフォールバックします。

## Lifecycle

- **1 MicroVM = 同時接続1**。Lambdaの実行環境と同じモデルで、Busyな MicroVMが他のリクエストと相乗りすることはありません。Busy中に新しいリクエストが来ると新しいMicroVMがRunされます。
- Placementは順に **MicroVM Selection Tier 1**: idleなMicroVMの再利用(~0秒) → **MicroVM Selection Tier 2**: suspendされたMicroVMのresume(~1秒、`suspend-max > 0`のimageのみ) → **MicroVM Selection Tier 3**: 新規Run(~2秒)、の順で試みます。
- **probe-drivenとprobe-lessの違い**: `probe`が設定されている場合、lamvmgrは定期的にそのパスを呼んでBusy/Healthy(idle)を判定します。未設定(probe-less)の場合、レスポンスを返した時点で即idleと判断します — これはフォールバックではなく正式にサポートされた恒久的なモードです。idleになった後どうなるかは、probeの有無ではなく`idle-timeout`/`suspend-max`だけで決まります:
  - `idle-timeout: 0`: 即座に退役(terminate)します — 一度きりのMicroVM(再利用されません)
  - `idle-timeout`を設定・`suspend-max: 0`(デフォルト): `idle-timeout`が経過するまでidleのまま再利用可能(MicroVM Selection Tier 1)で、経過後terminateします
  - `idle-timeout`・`suspend-max`両方を設定: `idle-timeout`が経過するまでidleのまま再利用可能で、経過後suspendし(MicroVM Selection Tier 2でresume可能)、`suspend-max`が経過するとterminateします
- **`trigger`**(デフォルト`none`)は、来たHTTPリクエストがそのimageに到達できるかどうかを決めるゲートです。明示的に`trigger=http`をタグ付けしたimageだけがプロキシから到達可能になり、未設定・不正な値は安全側の`none`(404)にフォールバックします。

ライフサイクルモデル・台帳スキーマ・並行性設計の詳細は[docs/ja/design.md](docs/ja/design.md)を参照してください。

## Production notes

- **lamvmgr自体は認証機構を持ちません。** 前段(Function URLの`AuthType`、CloudFront、WAF等)またはMicroVMアプリケーション側で認証を担保してください。
- **lamvmgrは`X-Forwarded-Host`ヘッダを信頼して対象imageを解決します**([Configuration](#configuration)参照)。lamvmgrの前段に立つリバースプロキシは、このヘッダを自身で正規化・設定する必要があります。外部からの値を未検証のまま素通りさせないこと。
- **`--default-max-concurrency`(デフォルト`10000`)はソフトな、best-effortの上限です。** 厳密な入場制御ではなく、並行バースト時には瞬間的に超過し得ます。imageのウォーム/suspend済みの容量を超えるリクエストは新規MicroVMの起動(=課金)に直結するため、本番ではデフォルトより十分に絞ることを推奨します。
- **未知のサブドメイン(正しい形式だが実在しないimage名)へのリクエストは、解決のため`ListMicrovmImages`(アカウント全体で共有されるレート上限を持つLambdaのコントロールプレーンAPI)呼び出しを誘発します。** 解決結果(not-found含む)はキャッシュされますが、キャッシュ容量(1024エントリ)を超える数の異なる名前を循環させられるとキャッシュが無効化され、リクエストごとにAPIを叩かせられます。この解決は`trigger`の判定より前に行われるため、`trigger=none`では防げません。前段(CloudFront + WAF、Function URLの`AuthType`等)には認証だけでなくレート制限も設定してください。

## 必要なAWSリソース

- **DynamoDBテーブル**(デフォルト名`lamvmgr`): lamvmgr自身の台帳。`--no-auto-ensure`を指定しない限り起動時に自動作成される。指定した場合は事前に(例えばIaCで)存在している必要がある。
- **EventBridge Schedulerのschedule group**(デフォルト名`lamvmgr`): Lambda実行時のみ使用。DynamoDBテーブルと同じ`--auto-ensure`/`--no-auto-ensure`の挙動に従う。非Lambda実行時は使用しない。
- **IAM権限**: Lambda MicroVMs API・DynamoDB・EventBridge Schedulerに対する権限。参考ポリシーは[example/terraform/iam.tf](example/terraform/iam.tf)を参照。

## License

MIT。[LICENSE](LICENSE)を参照。
