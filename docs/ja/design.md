# lamvmgr 設計ドキュメント

lamvmgr は [AWS Lambda MicroVMs](https://docs.aws.amazon.com/lambda/latest/dg/lambda-microvms-guide.html) 向けのリバースプロキシ兼ライフサイクルマネージャです。単一バイナリが HTTP リクエストを受け、対象 image を実行する MicroVM へ各リクエストをプロキシしつつ、その MicroVM のライフサイクル全体 — 起動・再利用・idle standby・停止 — を管理します。動機と設計思想は `CLAUDE.md` を参照してください。データプレーン(ルーティング、domain-suffix 規約)は [`fujiwara/lamux`](https://github.com/fujiwara/lamux) を踏襲し、ライフサイクル管理が lamvmgr 固有の役割です。

同一バイナリが [`fujiwara/ridge`](https://github.com/fujiwara/ridge) で Lambda / 非 Lambda 両環境で動きます。

## 中核のアイデア

Lambda MicroVM は **suspend**(メモリとディスクをスナップショットし、最大 8 時間まで課金を停止)して後で **resume** できます。suspend を idle 時のデフォルト挙動にしたくなりますが、計測はそれを否定します: このプラットフォームでの suspend/resume は無料でも瞬時でもなく、suspend 中の MicroVM も 8 時間の寿命を消費し続けます。そこで lamvmgr のデフォルトは **suspend しない** ことです。リクエストを終えた MicroVM はしばらく *running のまま idle* で待機し — 再利用が安価で即座に warm — idle が続いた分だけ経過したら単に terminate されます。suspend は、明示的に望む image だけがオプトインする段階になります。

lamvmgr が保つ観測可能な契約は「warm な MicroVM は速く応答する」であり、それを suspend/resume サイクルではなく running-idle standby で実現します。

## ライフサイクルモデル

各 MicroVM は小さな状態機械を辿り、その状態は DynamoDB の台帳(ledger、[台帳](#台帳)参照)に記録されます:

| 状態 | AWS 状態 | ルーティング可? | 意味 |
|---|---|---|---|
| Provisioning | PENDING | 不可 | 起動直後(`RunMicrovm`)、まだ RUNNING でない |
| Active | RUNNING | 不可(1 リクエスト = 1 MicroVM) | リクエスト処理中、または probe が busy と報告 |
| Idle | RUNNING | **可(MicroVM Selection Tier 1)** | warm standby。起動コストゼロで再利用可能 |
| Suspended | SUSPENDED | **可(MicroVM Selection Tier 2)** | スナップショット済み。`suspend-max > 0` の image でのみ存在 |
| Terminating | RUNNING(退役処理中) | 不可 | termination claim 済み。`TerminateMicrovm` の完了待ち |
| Terminated | TERMINATED | 不可 | 消滅。台帳レコードは削除される |

lamvmgr は Lambda 実行環境の類推を保ちます: **1 つの MicroVM は同時に 1 つの in-flight リクエストだけを処理する。** ある image の唯一の MicroVM が busy のときに別のリクエストが来たら、Lambda が sandbox を増やすのと全く同じく新しい MicroVM を起動します — busy な MicroVM への相乗りはありません。次のリクエストで *idle* な MicroVM を再利用するのが warm-start に相当し、推奨されます。*busy* なものの再利用はしません。

### 退役パイプラインと 3 つのつまみ

MicroVM は Idle になると、Terminated へ向かう退役パイプラインを進みます。どこまで進むかは strategy enum ではなく、各段階にどれだけ留まってよいかで宣言します — `0` はその段階をスキップします:

```
Active ──(idle-timeout)──▶ Idle ──(idle-timeout 経過)──▶ [Suspended ──(suspend-max)──▶] Terminated
```

- **`idle-timeout`**(デフォルト `2m`): MicroVM が Idle standby を離れるまで待機する時間。`0` は standby に入らない — idle になろうとした瞬間に terminate される(one-shot MicroVM)。
- **`suspend-max`**(デフォルト `0`): MicroVM が Suspended に留まってよい時間。`0` はこの image に Suspended 段階が存在しないことを意味し、Idle を離れると直接 Terminated へ向かう。正の値は Suspended 段階を挿入し、`suspend-max` 経過後の回収は AWS ネイティブの idle policy に委譲される([tick](#tick)参照)。
- **`drain-headroom`**(デフォルト `10m`): 残り寿命のガード。残り寿命(8h − 経過時間)がこれを下回った MicroVM は新規リクエストを渡されず早期に退役する。これにより再利用された MicroVM は、プラットフォームの 8 時間上限で回収される前に必ずリクエストを完了できる。

この 3 つが組み合わさって、見覚えのある運用レシピになります — レシピ名はこのドキュメントと README にあり、config の enum にはありません:

| レシピ | 設定 | 挙動 |
|---|---|---|
| One-shot | `idle-timeout: 0` | 再利用しない。リクエストごとに fresh な MicroVM |
| Warm standby(デフォルト) | `idle-timeout: 2m` | running-idle で待機し、再利用し、その後 terminate |
| Full | `idle-timeout: 2m, suspend-max: 30m` | idle な MicroVM を snapshot し、要求時に resume もする |

## 配置(Placement)

各リクエストで、対象 image の `LifecycleConfig` を確定し `Trigger` が `http` であることを確認した後([設定](#設定)参照)、`acquireMicrovm` は次の順で running な MicroVM を確保します:

1. **同時実行ゲート(全 MicroVM Selection Tier の前)。** image の in-flight な MicroVM 数を数える(台帳の `List` 1 回から導出した Provisioning または Active のレコード数)。既に `MaxConcurrency` に達していれば、キューイングせず 429 の sentinel を返す。MicroVM Selection Tier 1 の idle→active claim も in-flight を増やすため、このゲートは全 MicroVM Selection Tier に先行する。
2. **MicroVM Selection Tier 1 — idle な MicroVM を再利用(~0秒)。** Idle レコードを列挙し、`drain-headroom` ガードを満たさないものを除き、残り寿命が *最も少ない* ものから試す(古い MicroVM から先に使い切る)。獲得は条件付きの idle→active 更新であり、競合に負けたら次の候補へフォールスルーする。`idle-timeout: 0` のときは丸ごとスキップ。
3. **MicroVM Selection Tier 2 — suspended な MicroVM を resume(~1秒)。** `suspend-max > 0` の image のみ。候補選択とガードは MicroVM Selection Tier 1 と同じ。`ResumeMicrovm` を発行する前に、排他的な suspended→active claim が勝たなければならない。resume に失敗した候補(ネイティブが既に回収済み、または RUNNING に到達しない)は、陳腐化したレコードを削除して次へフォールスルーする。
4. **MicroVM Selection Tier 3 — 新規起動(~2秒)。** `RunMicrovm` し、台帳レコードを登録し、RUNNING を待ち、Active にマークし、その tick を開始する。

MicroVM Selection Tier 1・2 の獲得はいずれも台帳レコードへの条件付き書き込みで決着します: 勝った側だけが実際に MicroVM に触れます。リクエストと tick が同じ MicroVM を同時に狙っても、進むのは常にどちらか一方だけです。

## 台帳(ledger)

lamvmgr は DynamoDB テーブル **1 つ**(デフォルト名 `lamvmgr`)を必須依存とします。起動時、`--auto-ensure`(デフォルト `true`)はテーブルを作成し `ExpiresAt` 属性に TTL を有効化します。`--no-auto-ensure` は存在検証のみ行います。いずれの場合も、テーブルが無ければ Run は即座に失敗します(fail-hard)。Lambda ランタイムでは `--auto-ensure` は EventBridge Scheduler の schedule group も同様に ensure します。Lambda 外では group に一切触れません。ローカル開発では `docker compose up -d` が dynamodb-local(`AWS_ENDPOINT_URL_DYNAMODB` で lamvmgr の向き先を切り替え)と dynamodb-admin(`http://localhost:8001`)を起動します。

台帳は **MicroVM 1 台につき 1 item**(`vmRecord`)を保持し、ある image の全 MicroVM が同一パーティションを共有するようキーを構成します:

| 属性 | 目的 |
|---|---|
| `PK = IMAGE#<imageArn>` / `SK = VM#<microvmID>` | image ごとのパーティション、MicroVM 1 台につき 1 item |
| `State` | provisioning / active / idle / suspended(terminated = item 削除) |
| `Endpoint` | MicroVM のプロキシ先 |
| `CreatedAt` | 残り寿命(8h − 経過時間)の基準 |
| `LastActivity` | 最後の状態遷移時刻: Idle レコードでは idle ストリークの起点、Active レコードでは stale 回収の起点 |
| `Version` | 楽観的並行制御トークン — 書き込みのたびに新規 ULID([並行制御](#並行制御)参照) |
| `ExpiresAt` | DynamoDB TTL: 多くのレコードは `CreatedAt` + 8h、Suspended レコードは suspend 窓まで短縮(MicroVM Selection Tier 2 resume 時に `CreatedAt` + 8h へ復元)。レコード漏れに対する自己回復のバックストップ |

論理状態は *AWS 状態 × 台帳レコード* として再構成されます: 台帳は AWS が持たないもの(論理的な `State`、各タイムスタンプ)だけを保持し、AWS 状態は tick ごとにコントロールプレーンから読みます。`vmLedger` interface は配置経路と tick 経路が必要とする操作だけを公開し、書き込みの規律は一律ではなく各操作の契約に合わせています:

- **`Register`** — Provisioning レコードを作成。`attribute_not_exists` でガード(作成時に version を比較する対象が無い)。
- **`SetState`** — 呼び出し側が既に所有するレコード(登録直後 or claim 直後)を遷移させる。楽観的 version チェックでガードし、競合時はリトライする。レコードが既に存在しなければ no-op — 消えたレコードを再生成することはない。
- **`TransitionState`** — tick の観測条件付き遷移(active↔idle): version 不一致時はリトライせず *諦める* 条件付き更新。tick が並行 claim の移動済み状態を上書きしないようにする。
- **`AcquireIdle` / `AcquireSuspended`** — MicroVM Selection Tier 1 / MicroVM Selection Tier 2 の claim: 条件付きの idle→active / suspended→active 更新。`AcquireSuspended` は suspend 時に短縮された `ExpiresAt` を `CreatedAt` + 8h へ復元する。
- **`ClaimForTermination` / `ClaimIdleForSuspend`** — tick の退役 claim: 条件付きで Terminating へ遷移(still-idle *または* stale-active レコードに対して) / 条件付き suspend(still-idle レコードに対して)。`ClaimForTermination` は削除ではなく遷移なので、claim 後の `TerminateMicrovm` が失敗しても Terminating レコードはそのまま残り、次の tick が同じ claim を再アファームしてリトライできる。台帳レコードの削除は `TerminateMicrovm` 成功後(または対象 MicroVM が既に消えている場合)にのみ行う。
- **`List`** — image の全レコードを強整合 Query 1 回で返す。同時実行ゲートの in-flight 数(Provisioning + Active)と配置 MicroVM Selection Tier の候補(Idle / Suspended)は、呼び出し側がこの 1 スナップショットから導出する。

in-flight 数は単に Provisioning または Active のレコード数です。Idle と Suspended のレコードは warm/待機中として数えません — Lambda が warm sandbox を数えないのと同じ意味論です。

### 並行制御

台帳は MicroVM の論理状態の唯一の真実源であり、あらゆる変更は台帳への条件付き書き込みを経てから AWS リソースに触れます。これにより、配置(MicroVM Selection Tier 1/2)と tick の退役処理が同じ MicroVM を同時に奪い合っても、一方が他方をプロキシ中に畳んでしまう・畳んでいる最中にプロキシを開始してしまう、といったことは起こりません。

**Auto-release。** claim は勝ち取った後にクラッシュで失われることがあります — レコードを Active にマークした後、リクエストを終える前にプロセスが死ぬ場合です。状態遷移のないまま `autoReleaseTimeout`(デフォルト 20 分)を経過した Active レコードは stale とみなされ、次の tick が回収するため、漏れたロックが永続的に残ることはありません。

## tick

idle になりうる MicroVM(`idle-timeout > 0`)に対し、lamvmgr は Producer/Consumer に分割された周期 tick を駆動します:

- **Producer — `probeScheduler`。** Lambda では `eventBridgeProbeScheduler` が MicroVM ごとに 1 つの EventBridge Schedule を作成し、稼働中の Lambda を invoke する。その invocation は lamvmgr 自身の内部 API(`/internal/probe`)へのリクエストとして解釈され、プロセスごとのトークン(`X-Lamvmgr-Internal-Token`)で認証される。schedule は MicroVM が Active に到達した後に作成され(tick が provisioning→active 遷移と競合しないように)、MicroVM が running-idle の世界を離れる(terminate または suspend)ときに削除される。Lambda 外(ローカル開発、および将来の ECS Fargate + ALB 常駐運用)では `reconcileScheduler` が per-VM の tick 所有権を持たない: 1 プロセスにつき 1 本のループが `--probe-interval` ごとに台帳全体を Scan し、見つけたレコードすべてに対して `runProbeTick` を回す。複数プロセスが同時に動いていても、各ラウンドは同じテーブル上のリース item を条件付き書き込みで奪い合い、勝者だけがそのラウンドの Scan+reconcile を実行する(敗者はスキップ)。
- **Consumer — `App.runProbeTick`。** 各 tick はまず MicroVM の AWS 状態を読み、reconcile する: TERMINATED または消失は陳腐化した台帳レコードと schedule を畳む。SUSPENDED は手を出さずネイティブ自身の回復(と DynamoDB TTL)に委ねる。過渡状態は次の tick を待つ。RUNNING な MicroVM は、台帳レコードが既に Terminating なら(前回の claim 後 `TerminateMicrovm` が失敗した場合)idle-timeout の評価より先にそのまま退役処理をリトライする。それ以外は idle-timeout の評価に進み、`Probe` の有無で分岐する:
  - **probe あり**: probe エンドポイントを呼び、Healthy/Busy を観測し、台帳を更新する — Busy なら Active のまま、Healthy なら Idle へ移す(idle ストリークの起点を記録)。これが、レスポンスは完了したがバックグラウンド処理が続いている MicroVM を busy として数え続ける仕組みである。
  - **probe なし**: 台帳だけを読み、MicroVM を一切呼ばない。Active レコードは通常その `ServeHTTP` の完了に任せるが、`autoReleaseTimeout` を超えて stale になったもの(claim を解放しないまま死んだリクエスト — [Auto-release](#並行制御)参照)は回収する。Idle レコードは退役を評価する。

  いずれの場合も、idle ストリークが `idle-timeout` に達したら(または残り寿命が `drain-headroom` を下回ったら)MicroVM を退役させる: claim-before-act し、terminate する — または `idle-timeout > 0` かつ `suspend-max > 0` かつ残り寿命が十分な image なら、代わりに suspend する。one-shot image(`idle-timeout: 0`)は常に terminate し、たとえ `suspend-max > 0` が設定されていても suspend しない — one-shot は「再利用しない」を意味する。

`Probe` は per-image ですが、tick の **間隔**(`--probe-interval`、デフォルト `1m`)はアプリ全体で 1 つのオプションであり per-image ではありません。Lambda では EventBridge Scheduler の `rate()` が駆動できる値に正規化されます(分単位、または 1 分未満は `{15s, 20s, 30s}`。15 秒未満は拒否)。実効間隔が分未満のとき、schedule 自体は `rate(1 minute)` で発火し、`runProbeTickWithSubTicks` が 1 回の invocation 内で複数回サンプリングします。Lambda 外では間隔をそのまま使います。

### safety valve としてのネイティブ idle policy

すべての MicroVM はネイティブの `IdlePolicy`(`buildIdlePolicy`)付きで起動されますが、**主機構ではなくバックストップ**としてです:

- `AutoResumeEnabled = false` — SUSPENDED な MicroVM へのリクエストは auto-resume させず即座に失敗させる。lamvmgr は MicroVM Selection Tier 2 の claim を勝ち取ったときだけ明示的に resume する。
- `MaxIdleDurationSeconds = idle-timeout + 60s` — lamvmgr 自身の tick より意図的に遅くしてあり、lamvmgr が tick を止めた場合(例: プロセス死亡)にのみ発火する。probe トラフィックは AWS 自身の idle タイマをリセットするが、それはここでは *望ましい*: lamvmgr が生きている間、この safety valve は決して発火しない。
- `SuspendedDurationSeconds = max(suspend-max, 60s)` — Suspended 段階を持つ image では、これが `suspend-max` 経過後に MicroVM を回収する *まさにその機構* である。持たない image では、クラッシュ後にネイティブが lamvmgr の代わりに suspend した MicroVM を terminate する 60 秒の下限値となる。

両ネイティブ duration には 60 秒の下限がある(`MaxIdleDurationSeconds` に対する AWS 自身の最小値)。

## 設定

設定は 2 層構造です。CLI フラグがデプロイ全体のデフォルトを設定します(`LifecycleConfig` を CLI に埋め込み、kong が各フィールドを `--default-*` フラグとしてパースする)。次に各 MicroVM image の AWS タグがフィールド単位で per-image に上書きします: `ApplyTags` が `lamvmgr:idle-timeout` のようなタグを対応フィールドへマップします。

主なフィールド: `IdleTimeout`、`SuspendMax`、`DrainHeadroom`(パイプラインの 3 つのつまみ)、`Probe`、`MaxConcurrency`、`ExecutionRoleArn`、`Trigger`。`Trigger`(`none` / `http`、デフォルト `none`)は、来た HTTP リクエストがそもそもこの image を駆動してよいかを制御します: `http` と明示的にタグ付けされた image だけが `ServeHTTP` から到達可能で、判定は config 確定直後・配置の前に行われる — 無効な値は安全側の `none` にフォールバックする(fail-closed)。これは今来た HTTP リクエストに対する受理判定に過ぎず、既存の MicroVM を変化させることはありません。

## 同時実行数制御(MaxConcurrency)

`MaxConcurrency`(デフォルト `10000`)は、Lambda の Reserved Concurrency と同じ意味論で per-image の同時実行数を上限制御します: 上限に達すると `ServeHTTP` は 429 を返し、キューイングはしません。カウントは台帳の in-flight レコード(`List` から導出)であり、1 未満の値は warning 付きで 1 として扱います。カウントと確保のペアは意図的に atomic ではありません — Lambda 自身の同時実行会計が許容するのと同じ best-effort な TOCTOU 窓であり — 新規 MicroVM のレコードを ID 判明後すぐに登録することで窓を最小化しています。

## ファイル構成

| ファイル | 責務 |
|---|---|
| `cli.go` | CLI パース(kong)、依存の組み立て(`CLI.Run`) |
| `lamvmgr.go` | `App` 本体: `ServeHTTP`、配置(`acquireMicrovm`)、ライフサイクル操作、`buildIdlePolicy` |
| `config.go` | `LifecycleConfig` とフィールド単位の AWS タグ上書き(`ApplyTags`) |
| `lambdamicrovms_client.go` | AWS Lambda MicroVMs API クライアント interface と image 名解決 |
| `consumer.go` | tick の処理(`runProbeTick`)と `probeScheduler` interface |
| `probe.go` | MicroVM の probe エンドポイント呼び出し(`callProbe`) |
| `store.go` | `vmLedger` interface(DynamoDB の VM 状態台帳)とその実装 |
| `scheduler_client.go` | Lambda 側 `probeScheduler`(`eventBridgeProbeScheduler`) |
| `reconcile.go` | 非 Lambda `probeScheduler`(`reconcileScheduler`、台帳 Scan 駆動の anti-entropy ループ) |

各 export シンボルの詳しい振る舞いは GoDoc を参照してください。
