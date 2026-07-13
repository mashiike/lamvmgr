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

Suspended レコードの `ExpiresAt` は suspend 窓まで短縮され、`AcquireSuspended`(MicroVM Selection Tier 2 resume 成功時)が `CreatedAt + 8h` へ復元する。新しい resume 経路やレコード復元処理(`Restore` 等)を書くときにこの復元を忘れると、実際には resume 済みで生きている MicroVM の台帳レコードが DynamoDB TTL で早期に削除され、8 時間の本来の寿命より先に「消えた」ことになる。
