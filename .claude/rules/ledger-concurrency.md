---
paths:
  - "store.go"
  - "lamvmgr.go"
  - "consumer.go"
---

# 台帳の並行制御規約(claim-before-act)

`docs/{ja,en}/design.md` はこの規約の**挙動**(何が起きるか)だけを説明する(2026-07-15 時点、mirage 型ピボット前の旧設計の記述のまま — docs の一括書き直しは別途予定。この規約自体の有効性には影響しない)。ここには、そのコードを安全に変更するために必要な**理由**(壊すと何が起きるか)を書く。

## claim-before-act は絶対の前提

`RunMicrovm` / `ResumeMicrovm` / `TerminateMicrovm` を呼ぶ**前に**必ず台帳レコード(`envRecord`)への条件付き書き込みに勝つ。この順序を逆にする、あるいは「先に AWS 側を操作してから台帳を更新する」形に書き換えると、2人目の呼び出し側が同じ MicroVM へ二重に操作を仕掛ける競合状態が起こり得る。新しい claim 系メソッドを足すときは既存の `ResumeBinding` / `ClaimForProvision` と同じ「条件付き書き込みに勝った側だけが実体に触れる」形を踏襲すること。

Purge/TTL パス(MicroVM の明示的な terminate 経路)は Phase 1 時点で未実装。実装する際も他の claim 系と同じ claim-before-act の形を外さないこと。

## `Version` を単調カウンタに変えない(ABA 問題)

`Version` は ULID(`store.go`)で、カウンタ的な採番に変更してはいけない。delete→re-create を経ると、単調カウンタは同じ値に戻り得る(ABA 問題)。そうなると、既に消えた古いレコードに対して読んだ「期待 version」が、生まれ変わった別のレコードにたまたま一致して version チェックをすり抜けてしまう。ULID はグローバル一意かつ時刻順なので、レコードの生死の境界を越えて偶然一致することがない。

## `SetState` とその他の claim 系でリトライ方針が非対称

- `SetState`: 呼び出し側が `ResumeBinding` / `ClaimForProvision` で claim した直後、その claim を勝ち取った本人だけが呼ぶ。version 競合はリトライして遷移を成立させてよい(`maxSetStateRetries` まで)。
- `TransitionState`: 他の呼び出し側と競合しうる。version 不一致は「他が勝った」ことを意味するので、リトライせず即座に `errEnvRecordClaimLost` を返して諦める。ここをリトライ方式に変えると、tick が配置側の claim を上書きしてしまう。

## `Get` は強整合読み取りが必須(`.Consistent(true)` を外さない)

`Get` は「version を読んで、それを `expectedVersion` として直後に条件付き書き込みに渡す」呼び出し側パターン(`acquireMicrovm`→`Get`→`ResumeBinding`/`ClaimForProvision` 等)の起点になる。結果整合性のままだと、自分自身が直前に書いた `SetState` の結果が `Get` にまだ反映されておらず、古い version を掴んで次の条件付き書き込みが「他の呼び出し側に負けた」と誤判定することがある(2026-07-13、旧設計下で CI が1回だけ flaky に失敗した実例)。`Get` の `.Consistent(true)` を維持すること。

## stale-takeover の既知の限界(2026-07-15、mirage ピボット時点で確認・未修正)

`ResumeBinding`/`ClaimForProvision` は「元の claim 者の `TransitionDeadline` が過ぎていれば別の呼び出し側が re-claim してよい」という stale-takeover を許す設計。この設計には次の既知の隙がある:

元の claim 者(A)の drive(`ResumeMicrovm`/`RunMicrovm` → `waitForRunning`)が自分の claim した `TransitionDeadline`(resume 30s / provision 60s)を超えて長引いた(=死んだのではなく単に遅い)場合、2人目の呼び出し側(C)が正当に stale-takeover し、別の MicroVM(Y)を新規に起動しうる。この時点で X・Y 両方が生存 RUNNING の MicroVM になる(A の `SetState(running)` は `waitForRunning` 成功後にしか呼ばれないため、台帳が死んだ MicroVM を指す状態にはならない)。しかし A の終端 `SetState(running, X, endpoint)` は「A が claim した時点の specific version」ではなく「レコードの現在の version」に対して楽観ロックするため、成功して `MicrovmID` を Y から X に上書きしてしまう可能性がある。結果、X・Y のどちらか一方が台帳から見えなくなり、AWS 側の native IdlePolicy が回収するまで漏れ続ける。

実測値(fresh 起動 ≈1.8s)と `TransitionDeadline` の閾値(60s/30s)の間には約33倍の余裕があるため、発現条件(claim 者が締切を超えて遅延する)は極めて起こりにくく、発現しても実害は「MicroVM 1台が余分に生き続け、native IdlePolicy が期限で回収する」に留まる(ledger が死んだ MicroVM を指す状態にはならない)。正しい修正は `SetState` が「claim 時に渡された specific version」を検証する形に変える設計変更で、呼び出しシグネチャ・mock・呼び出し元すべてに波及するため、Phase 1 では意図的に据え置き、Phase 3 で `SetState` の empty-endpoint センチネル挙動の見直しと束ねて再検討する(2026-07-15 決定)。この既知の限界を「バグとして即修正」する変更を単独 PR で入れないこと — スコープと優先度はユーザー判断。
