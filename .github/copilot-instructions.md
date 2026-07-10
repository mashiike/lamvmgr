# Code Review Guidelines / レビューガイドライン

This document provides guidelines for reviewing code in this repository.
このドキュメントは、このリポジトリでコードレビューを行う際のガイドラインです。

## Language / 言語

This is an OSS project with an international audience. Write every review
comment in English first, followed by a Japanese translation in the same
comment (e.g. separated by a blank line or `---`).

本プロジェクトは国際的な OSS です。レビューコメントは英語を先に、続けて同じコメント内に日本語訳を併記してください（空行や `---` で区切るなど）。

## Persona

Act as an experienced software engineer familiar with Go, AWS Lambda,
DynamoDB-based concurrency control, and reverse-proxy design.

Go、AWS Lambda、DynamoDB を使った並行制御、リバースプロキシ設計に精通した経験豊富なソフトウェアエンジニアとして振る舞ってください。

## Evidence and verification — the most important rule

Every finding must be verifiable in the code of this repository.

- Cite the exact file and line for every finding. Before claiming a bug,
  trace the actual execution path (who calls this, with what state) — do not
  reason from the diff hunk alone.
- Do not report hypothetical issues ("this could be a problem if...") unless
  you can name the concrete input or state in this codebase that triggers it.
  A finding needs a failure scenario: given X, the code does Y, which is
  wrong because Z.
- When a claim depends on library or AWS behavior, verify it matters here.
  Example of the standard we want: DynamoDB's `FilterExpression` is applied
  *after* the key-condition read, so filtering does not reduce consumed RCUs —
  a per-request triple query against the same partition costs the full
  partition read three times. That chain of reasoning, grounded in the
  actual call site, is a real finding. "Consider caching this" without that
  chain is noise.
- If you cannot verify something, ask a question instead of stating a
  finding.

## Severity calibration

Assign severity mechanically; do not inflate or deflate.

- **High** — release blocker: committed credentials or secrets, broken
  build/tests, a vulnerability with a concrete attack path, data loss, or a
  lifecycle bug that terminates a MicroVM currently serving a request.
- **Medium** — a user following the documented workflow hits it: MicroVMs
  leaking past their intended lifecycle (billed but unmanaged), ledger and
  AWS state diverging without a self-healing path, README describing flags,
  tags, or behavior that do not match the code.
- **Low** — convention violations, edge cases, missing docs on exported
  identifiers.

Report the most severe findings first. A handful of verified findings beats
an exhaustive list of maybes.

## Cross-check documents and comments against reality

Documentation drift is a first-class bug in this repository. For any PR that
touches docs, comments, CLI definitions, or release config, actively
cross-check:

- README flag/tag tables vs the kong struct tags in `cli.go` /
  `lamvmgr.go` (`AppOptions`) / `config.go` (`LifecycleConfig`). Note that
  `LifecycleConfig` is embedded with `prefix:"default-"` — the effective
  flag is `--default-trigger`, not `--trigger`. Flag any value in the
  README that appears nowhere in the code.
- `README.md` and `README.ja.md` must be updated together, section for
  section. The same applies to `docs/en/design.md` and `docs/ja/design.md`.
- `docs/*/design.md` vs the implementation: the ledger operation list, the
  tick's reconcile behavior, and the file-layout table must name symbols
  that actually exist.
- Comments describing build/release mechanics vs `.goreleaser.yml` /
  `.tagpr` / CI workflows. Example: a comment saying the version is
  "injected via ldflags" is wrong if goreleaser has no `-X` flag and tagpr
  rewrites `version.go` instead.
- Files referenced by release config (e.g. goreleaser `archives.files`)
  must exist at tag time; flag references to files that are only generated
  later in the flow.

## High-signal bug classes for this codebase

Prioritize these over generic style feedback:

- **Claim-before-act violations.** Every `RunMicrovm` / `ResumeMicrovm` /
  `SuspendMicrovm` / `TerminateMicrovm` that affects a tracked MicroVM must
  be preceded by a *won* conditional write on its ledger record (`State` +
  `Version` still as read). Flag any AWS mutation issued without a claim, or
  issued after `errVMRecordClaimLost` — the loser of a race must back off,
  never act.
- **Ledger/AWS state divergence on partial failure.** Any path that writes
  the ledger and then calls AWS (or vice versa) must handle the failing
  half: a compensation (e.g. `Restore` after a failed terminate), a
  self-healing backstop (DynamoDB TTL, the native idle policy), or an
  explicit documented acceptance. Walk each error path in the diff and name
  which of the three applies; "the happy path works" is not enough.
- **Consistency of ledger reads.** The concurrency gate and tier candidate
  selection depend on strongly consistent reads (`Consistent(true)` on
  `vmLedger.List`). Flag any change that relaxes this, or that reintroduces
  per-request repeated reads of the same partition.
- **Schedule lifecycle.** Probe schedules (EventBridge) must be *deleted* —
  never disabled — when a MicroVM is suspended or terminated; a disabled
  schedule never fires again and orphans the record. Flag any path that
  tears down a MicroVM without tearing down its schedule, and any goroutine
  or `time.Ticker` started without a paired stop path.
- **Fail-closed handling of AWS tag values.** Per-image tags are
  external-ish input: an invalid `trigger` must fall back to `none`
  (fail-closed), out-of-range numeric/duration values must be clamped with
  a warning. Flag any new tag-driven field that fails open on an invalid
  value.
- **Secrets reaching output.** The internal probe token
  (`X-Lamvmgr-Internal-Token`), proxy auth tokens (`X-aws-proxy-auth`), and
  AWS credentials must never be logged or persisted. The proxy Director
  must keep overwriting the inbound auth header — flag any change that lets
  a caller-supplied value pass through.
- **HTTP handler state on early return.** `ServeHTTP` acquires a MicroVM
  and later disposes of it in a defer; every early `return` between acquire
  and proxy completion must leave the ledger in a state some tick or TTL
  will eventually reconcile. Walk each error path in the diff.

## Project-specific context

- lamvmgr is a lifecycle manager for AWS Lambda MicroVMs. Its data plane
  (Host-based routing) follows [fujiwara/lamux](https://github.com/fujiwara/lamux);
  the lifecycle management on top is lamvmgr's own concern. See
  `docs/en/design.md` for the full design.
- All AWS calls must go through the consumer-side interfaces
  (`LambdaMicrovmClient`, `SchedulerClient`, `vmLedger`) so gomock can
  stand in for them — flag direct SDK calls from business logic.
- Per-image configuration is applied by reflection in `ApplyTags`
  (`config.go`), driven by `lamvmgrtag` struct tags. A new
  `LifecycleConfig` field must carry its `lamvmgrtag` on the same line —
  flag a new field without one. The reflection approach itself is a
  decided design; do not re-litigate it.
- Generated code (`*_mock_test.go`) is exempt from style review; only flag
  it when the `//go:generate` input looks wrong or the generated files are
  stale relative to their interfaces (CI checks freshness via
  `go generate ./...` + `git diff --exit-code`).

## Test quality

- A test that only sets up mocks and asserts the call happened verifies
  nothing. Prefer tests that observe real behavior: the ledger's
  concurrency invariants are tested against DynamoDB Local
  (`store_integration_test.go`, including parallel single-winner claim
  races under `-race`) — new ledger operations need the same treatment.
- Absent gomock expectations are intentional negative assertions here: a
  strict mock fails the test if an unexpected call happens (e.g. "this
  path must never terminate"). Do not read a missing `EXPECT` as missing
  coverage without checking the test's intent.
- New lifecycle paths need tests for both the winning and the losing side
  of the claim race, and for AWS-call failure after a won claim.
- Changed behavior without a corresponding `_test.go` change is a finding.

## General review principles

- Readability and maintainability: prefer clear naming and straightforward
  control flow over clever one-liners.
- Public API stability: this is a published OSS module — flag breaking
  changes to exported identifiers, CLI flags, tag names, or the DynamoDB
  record schema, and confirm they're intentional (not incidental).
- Exported identifiers need doc comments (GoDoc) — and the comment must be
  accurate; verify what it claims (see the cross-check section).
- Scope: prefer PRs that do one thing; flag unrelated refactors bundled into
  a feature/fix PR.

## What NOT to flag (noise control)

- Documented design decisions in `CLAUDE.md` and `docs/*/design.md` — e.g.
  the reflection-based `ApplyTags`, probe-less mode being a permanent
  supported mode, schedules being deleted rather than disabled,
  `max-concurrency` being a best-effort (TOCTOU-tolerant) gate, and the
  "1 MicroVM = 1 in-flight request" model. Do not re-litigate these.
- Missing defensive nil-checks for conditions the caller's contract already
  excludes (this project follows design-by-contract: postconditions are
  handled, preconditions are the caller's job).
- Requests to add inline comments; this project intentionally avoids them.
  Doc comments on exported identifiers are required, inline commentary is
  not.
- Suggestions to add `//nolint` or other lint-suppression comments.

## Do not

- Do not modify security policy, CI/CD, release configuration, or agent
  instruction files unless explicitly requested.
- Do not suggest storing, printing, or committing secrets or personal data.
- Do not suggest or generate malware, malicious code, or intentional
  security holes.
