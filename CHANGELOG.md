# Changelog

## [v0.1.0](https://github.com/mashiike/lamvmgr/compare/v0.0.1...v0.1.0) - 2026-07-14

- chore: add project .claude/rules and document conventions by @mashiike in https://github.com/mashiike/lamvmgr/pull/7
- chore(deps): Bump the aws-sdk-go group with 5 updates by @dependabot[bot] in https://github.com/mashiike/lamvmgr/pull/5
- chore(deps): Bump github.com/aws/aws-lambda-go from 1.48.0 to 1.54.0 by @dependabot[bot] in https://github.com/mashiike/lamvmgr/pull/6
- Replace per-VM tick ownership with a ledger-scan reconcile loop by @mashiike in https://github.com/mashiike/lamvmgr/pull/9
- Split design docs from AI-facing rationale, rename Tier terminology by @mashiike in https://github.com/mashiike/lamvmgr/pull/10
- Isolate my-local as its own Go module, address review findings by @mashiike in https://github.com/mashiike/lamvmgr/pull/11
- Use strongly consistent read for vm record Get to avoid stale version races by @mashiike in https://github.com/mashiike/lamvmgr/pull/12
- feat: split not-found cache TTL from per-image config cache TTL by @mashiike in https://github.com/mashiike/lamvmgr/pull/14
- Make MicroVM termination retryable via a terminating ledger state (v0.1.0 release prep) by @mashiike in https://github.com/mashiike/lamvmgr/pull/13

## [v0.0.1](https://github.com/mashiike/lamvmgr/commits/v0.0.1) - 2026-07-10

- Initial implementation of lamvmgr by @mashiike in https://github.com/mashiike/lamvmgr/pull/1
- chore(deps): Bump actions/setup-go from 5.6.0 to 6.5.0 by @dependabot[bot] in https://github.com/mashiike/lamvmgr/pull/4
- chore(deps): Bump actions/checkout from 4.3.1 to 7.0.0 by @dependabot[bot] in https://github.com/mashiike/lamvmgr/pull/3
