---
paths:
  - "store.go"
  - "lamvmgr.go"
  - "consumer.go"
  - "reconcile.go"
---

# 台帳の並行制御規約(claim-before-act)

`docs/{ja,en}/design.md` はこの規約の**挙動**(何が起きるか)だけを説明する。ここには、そのコードを安全に変更するために必要な**理由**(壊すと何が起きるか)を書く。

## claim-before-act は絶対の前提

配置(MicroVM Selection Tier 1/2 の再利用・resume)も tick(退役: terminate/suspend)も、`RunMicrovm` / `ResumeMicrovm` / `SuspendMicrovm` / `TerminateMicrovm` を呼ぶ**前に**必ず台帳レコードへの条件付き書き込み(`State` と `Version` の一致)に勝つ。この順序を逆にする、あるいは「先に AWS 側を操作してから台帳を更新する」形に書き換えると、tick が畳んでいる最中の MicroVM へ配置がプロキシを開始する競合状態が起こり得る。新しい claim 系メソッドを足すときは既存の `AcquireIdle` / `AcquireSuspended` / `ClaimForTermination` / `ClaimIdleForSuspend` と同じ「条件付き書き込みに勝った側だけが実体に触れる」形を踏襲すること。

唯一の例外は `finishProbeLessRequest`(lamvmgr.go)の terminate 分岐で、`Get` 自体がエラーになり version を取得できなかったときの one-shot(`*cfg.IdleTimeout <= 0`)フォールバックのみ。ここは claim-before-act を経ずに `terminateMicrovm` + 無条件 `deleteVMRecord` を best-effort で行う。安全な理由は「one-shot image には tick が無く(`lifecycleManaged` が false)、`vmStateActive` の one-shot レコードを触る並行主体が構造的に存在しない(配置は idle/suspended のみを対象)」ため。tick が無いので Get 失敗を後で拾う経路も無く、放置すると幽霊 active が MaxConcurrency を 8h TTL まで食い続ける。lifecycle-managed(`IdleTimeout > 0`)側は tick(stale-active auto-release)が backstop になるので、この例外を広げないこと。

## `Version` を単調カウンタに変えない(ABA 問題)

`Version` は ULID(`store.go`)で、カウンタ的な採番に変更してはいけない。delete→re-create を経ると、単調カウンタは同じ値に戻り得る(ABA 問題)。そうなると、既に消えた古いレコードに対して読んだ「期待 version」が、生まれ変わった別のレコードにたまたま一致して version チェックをすり抜けてしまう。ULID はグローバル一意かつ時刻順なので、レコードの生死の境界を越えて偶然一致することがない。

## `SetState` とその他の claim 系でリトライ方針が非対称

- `SetState`: 呼び出し側が登録・claim した直後の、競合する書き手がいないレコードにのみ使う。version 競合はリトライして遷移を成立させてよい。
- `TransitionState` / `ClaimForTermination` / `ClaimIdleForSuspend` 等: 他の呼び出し側と競合しうる。version 不一致は「他が勝った」ことを意味するので、リトライせず即座に諦める。ここをリトライ方式に変えると、tick が配置側の claim を上書きしてしまう。

## `autoReleaseTimeout`(consumer.go)は Lambda の実行時間上限に依存した値

デフォルト 20 分は「Lambda の最大実行時間 15 分を余裕を持って超える」ことを根拠に選ばれている。将来 Fargate 等 Lambda 以外のランタイムでこのタイムアウトを流用する場合、この根拠(15 分実行上限)は成立しないため値を見直すこと。

## `Get` は強整合読み取りが必須(`.Consistent(true)`を外さない)

`Get` は「version を読んで、それを `expectedVersion` として直後に条件付き書き込みに渡す」呼び出し側パターン(`SetState`→`Get`→`TransitionState` 等)の起点になる。結果整合性のままだと、自分自身が直前に書いた `SetState` の結果が `Get` にまだ反映されておらず、古い version を掴んで次の条件付き書き込みが「他の呼び出し側に負けた」と誤判定することがある(2026-07-13、CI で `TestDynamoVMLedger_TransitionState` が1回だけ flaky に失敗した実例)。`List` を強整合にしている理由([設計ドキュメント](../../docs/ja/design.md)参照)と同根の要求のため、`Get` も揃えて `.Consistent(true)` を維持すること。

## `ExpiresAt` は suspend/resume で短縮・復元される(TTL 早期回収の罠)

Suspended レコードの `ExpiresAt` は suspend 窓まで短縮され、`AcquireSuspended`(MicroVM Selection Tier 2 resume 成功時)が `CreatedAt + 8h` へ復元する。新しい resume 経路を書くときにこの復元を忘れると、実際には resume 済みで生きている MicroVM の台帳レコードが DynamoDB TTL で早期に削除され、8 時間の本来の寿命より先に「消えた」ことになる。

## `ClaimForTermination` は削除ではなく `vmStateTerminating` への遷移(2026-07-14 決定)

以前は `ClaimForTermination` 自身が条件付き `Delete` で claim を兼ね、`TerminateMicrovm` 失敗時は削除済みレコードを `Restore` で復元する補償方式だった。今は逆に、`ClaimForTermination` が `vmStateTerminating` への条件付き遷移で claim し、`TerminateMicrovm` が実際に成功して初めて `Delete` する(`claimAndTerminate`)。`Restore` は削除した。理由: 削除→復元の窓の間、他の書き手(配置側の `AcquireIdle` 等)が「レコードが存在しない」を正当な状態として誤解釈しうる非対称な補償より、rec.State/Version を素直に運ぶ再遷移の方が claim-before-act の他操作(`AcquireIdle` 等)と同じ形に揃う。

`vmStateTerminating` レコードは `runProbeTick` の RUNNING 分岐で、probe/probe-less の分岐に進む**前**にインターセプトして `claimAndTerminate` へ渡す(`updateIdleState` に到達させない)。この順序が重要な理由: このインターセプトが単一 tick の線形フロー内で `vmStateTerminating` の再 terminate 試行を駆動する(=リトライ役)。

ただしこのインターセプトだけでは並行 tick から守れない(2026-07-14 実測で確認)。EventBridge の at-least-once / reconcile の重複 round により、tick A が `callProbe` の往復中(ネットワーク I/O で長め)に、tick B(または A 自身と重複する別の実行)が `ClaimForTermination` で同じレコードを先に `vmStateTerminating` へ遷移させ得る。この場合 tick A のインターセプトは往復前にしか走らないため素通りし、`updateIdleState` が自前の `Get` で `vmStateTerminating` レコードを読み、`rec.State` を `TransitionState` の `fromState` にそのまま渡すと、Healthy/HealthyBusy 観測が active/idle への遷移を成立させて復活させてしまう。そのため `updateIdleState` 側にも「`Get` で読んだ `rec.State` が `vmStateTerminating` なら遷移せず終了する」ガードが要る(=復活防止役)。

新しい claim 系の中間状態を足すときは、`runProbeTick` の分岐前のインターセプト(リトライ駆動)と `updateIdleState` 側のガード(復活防止)の**両方**を揃えること。どちらか一方だけでは足りない — インターセプトは並行 claim のタイミングを見れず、ガードは自分から再 terminate を駆動しない。
