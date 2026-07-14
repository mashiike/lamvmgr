# lamvmgr

[日本語](README.ja.md)

lamvmgr is a lifecycle manager for [AWS Lambda MicroVMs](https://docs.aws.amazon.com/lambda/latest/dg/lambda-microvms-guide.html). It receives HTTP requests, resolves the target MicroVM image from the request's Host, and reverse-proxies to a MicroVM it runs/resumes/reuses on demand — while also driving that MicroVM's idle-timeout, suspend, and terminate lifecycle.

Its data plane (Host-based routing, the domain-suffix convention) follows [`fujiwara/lamux`](https://github.com/fujiwara/lamux); the MicroVM lifecycle management on top of it is lamvmgr's own concern. See [docs/en/design.md](docs/en/design.md) for the full design.

## Installation

### go install

```bash
go install github.com/mashiike/lamvmgr/cmd/lamvmgr@latest
```

### GitHub Releases

Binaries will also be available from [GitHub Releases](https://github.com/mashiike/lamvmgr/releases).

## Quick Start

### Run locally

lamvmgr requires a DynamoDB table as its ledger. For local development, use the bundled `docker-compose.yaml` to start DynamoDB Local (and dynamodb-admin at `http://localhost:8001`):

```bash
docker compose up -d
export AWS_REGION=us-east-1  # any region; required by the AWS SDK even against dynamodb-local
export AWS_ENDPOINT_URL_DYNAMODB=http://localhost:8000
go run ./cmd/lamvmgr --domain-suffix=lamvmgr.test --default-trigger=http
```

lamvmgr still calls the real AWS Lambda MicroVMs API for `RunMicrovm`/`SuspendMicrovm`/`ResumeMicrovm`/`TerminateMicrovm` — only its own ledger is local. `--default-trigger=http` above makes every image reachable by default; in production, tag only the images that should be (see [Configuration](#configuration)). Point a request at it with the target image name as a subdomain (or via `X-Forwarded-Host`, see [Production notes](#production-notes)):

```bash
curl -H "X-Forwarded-Host: <image>.lamvmgr.test" http://localhost:8080/
```

### Deploy to Lambda

See [example/](example/) for a full deployment (IAM via Terraform, lamvmgr itself and a sample MicroVM image via `lambroll`/`kayac/lamvms`).

## Configuration

Configuration is two-layered: CLI flags/environment variables set deploy-wide defaults, and each MicroVM image's own AWS tags override individual fields for that image (`ApplyTags` in `config.go`). Tag keys are the flag name below with the `--default-` prefix and dashes removed, prefixed instead with `--resource-tag-prefix` (default `lamvmgr:`), e.g. `--default-idle-timeout` becomes tag `lamvmgr:idle-timeout`.

### CLI flags / environment variables

| Flag | Env | Default | Description |
|---|---|---|---|
| `--color` | `LAMVMGR_COLOR` | `true` | Enable color output in logs |
| `--log-format` | `LAMVMGR_LOG_FORMAT` | `text` | Log format (`text` or `json`) |
| `--log-level` | `LAMVMGR_LOG_LEVEL` | `info` | Log level (`debug`, `info`, `warn`, `error`) |
| `--[no-]auto-ensure` | `LAMVMGR_AUTO_ENSURE` | `true` | Create the DynamoDB table (and, on Lambda runtime, the EventBridge Scheduler schedule group) at startup if missing; `--no-auto-ensure` only verifies they exist (for IaC-managed deployments) |
| `--domain-suffix` | `LAMVMGR_DOMAIN_SUFFIX` | *(required)* | Hostname suffix stripped to resolve the MicroVM image name, e.g. `example.com` for `<image>.example.com` |
| `--default-trigger` | `LAMVMGR_DEFAULT_TRIGGER` | `none` | Entry point allowed to acquire an image's MicroVMs: `none` (HTTP requests get 404) or `http`. Per-image override: tag `lamvmgr:trigger` |
| `--default-probe` | `LAMVMGR_DEFAULT_PROBE` | *(unset)* | Probe path asking a MicroVM whether it is busy or idle; unset means idle is judged by in-flight requests only. Per-image override: tag `lamvmgr:probe` |
| `--default-idle-timeout` | `LAMVMGR_DEFAULT_IDLE_TIMEOUT` | `2m` | Idle duration before a MicroVM is retired (terminated, or suspended first if `suspend-max` is also set); `0` retires it the moment it would go idle. Per-image override: tag `lamvmgr:idle-timeout` |
| `--default-auth-token-ttl` | `LAMVMGR_DEFAULT_AUTH_TOKEN_TTL` | `15m` | MicroVM auth token lifetime (1m-60m). Per-image override: tag `lamvmgr:auth-token-ttl` |
| `--default-execution-role-arn` | `LAMVMGR_DEFAULT_EXECUTION_ROLE_ARN` | *(unset)* | IAM role ARN assumed by the MicroVM during execution; unset uses the image's own default execution role. Per-image override: tag `lamvmgr:execution-role-arn` |
| `--default-max-concurrency` | `LAMVMGR_DEFAULT_MAX_CONCURRENCY` | `10000` | Maximum MicroVMs concurrently executing a request for an image; exceeding it returns 429 (no queueing). Per-image override: tag `lamvmgr:max-concurrency` |
| `--default-drain-headroom` | `LAMVMGR_DEFAULT_DRAIN_HEADROOM` | `10m` | Minimum remaining lifetime (before the platform's 8-hour cap) an idle MicroVM must have to be reused. Per-image override: tag `lamvmgr:drain-headroom` |
| `--default-suspend-max` | `LAMVMGR_DEFAULT_SUSPEND_MAX` | `0` | Maximum duration an idle MicroVM may stay Suspended; `0` disables the Suspended stage entirely. Per-image override: tag `lamvmgr:suspend-max` |
| `--resource-tag-prefix` | `LAMVMGR_RESOURCE_TAG_PREFIX` | `lamvmgr:` | Prefix prepended to each per-image tag key |
| `--config-cache-ttl` | `LAMVMGR_CONFIG_CACHE_TTL` | `5m` | How long a per-image `LifecycleConfig` resolved from AWS tags is cached before re-resolving |
| `--not-found-cache-ttl` | `LAMVMGR_NOT_FOUND_CACHE_TTL` | `10s` | How long an image name that was not found is cached before re-resolving |
| `--probe-interval` | `LAMVMGR_PROBE_INTERVAL` | `1m` | How often a probe-configured MicroVM is probed; on Lambda runtime, adjusted to the nearest value EventBridge Scheduler can drive |
| `--scheduler-group-name` | `LAMVMGR_SCHEDULER_GROUP_NAME` | `lamvmgr` | EventBridge Scheduler schedule group for probe schedules |
| `--scheduler-role-arn` | `LAMVMGR_SCHEDULER_ROLE_ARN` | *(unset)* | IAM role ARN EventBridge Scheduler assumes to invoke this function for probe ticks; required only if some image uses `probe` |
| `--dynamodb-table` | `LAMVMGR_DYNAMODB_TABLE` | `lamvmgr` | DynamoDB table for lamvmgr's own ledger |
| `--listen` | `LAMVMGR_LISTEN` | `:8080` | Address to listen on when running locally (non-Lambda) |
| `--prefix` | `LAMVMGR_PREFIX` | *(empty)* | Path prefix for the HTTP handler |

Run `lamvmgr --help` for the authoritative, up-to-date list.

### Per-image AWS tags

Each MicroVM image can override the corresponding `--default-*` flag above (see its description there for meaning) by setting an AWS resource tag on the image, prefixed with `--resource-tag-prefix` (default `lamvmgr:`):

| Tag (with default prefix) | Type | Overrides |
|---|---|---|
| `lamvmgr:trigger` | `none` \| `http` | `--default-trigger` |
| `lamvmgr:probe` | string (path) | `--default-probe` |
| `lamvmgr:idle-timeout` | duration | `--default-idle-timeout` |
| `lamvmgr:auth-token-ttl` | duration | `--default-auth-token-ttl` |
| `lamvmgr:execution-role-arn` | string (IAM role ARN) | `--default-execution-role-arn` |
| `lamvmgr:max-concurrency` | integer | `--default-max-concurrency` |
| `lamvmgr:drain-headroom` | duration | `--default-drain-headroom` |
| `lamvmgr:suspend-max` | duration | `--default-suspend-max` |

An invalid `lamvmgr:trigger` value (a tag typo, say) fails closed to `none` rather than falling through to the CLI default.

## Lifecycle

- **1 MicroVM = 1 in-flight request**, the same model as a Lambda execution environment. A busy MicroVM never shares a request with another; a new request while it's busy launches a new MicroVM.
- Placement tries, in order: **MicroVM Selection Tier 1** reuse an idle MicroVM (~0s) → **MicroVM Selection Tier 2** resume a suspended MicroVM (~1s, only for images with `suspend-max > 0`) → **MicroVM Selection Tier 3** launch a fresh one (~2s).
- **Probe-driven vs. probe-less idle detection**: if `probe` is set, lamvmgr periodically calls that path on the MicroVM to tell Busy from Healthy(idle); if unset (probe-less), a MicroVM is considered idle as soon as its response is sent — this is a supported, permanent mode, not a fallback. Either way, what happens once a MicroVM goes idle depends only on `idle-timeout`/`suspend-max`, not on whether probing is used:
  - `idle-timeout: 0`: retired (terminated) immediately — a one-shot MicroVM, never reused
  - `idle-timeout` set, `suspend-max: 0` (default): stays idle and reusable (MicroVM Selection Tier 1) until `idle-timeout` elapses, then terminates
  - `idle-timeout` set, `suspend-max` also set: stays idle and reusable until `idle-timeout` elapses, then suspends (resumable via MicroVM Selection Tier 2) until `suspend-max` elapses, then terminates
- **`trigger`** (default `none`) gates whether an incoming HTTP request may reach an image at all: only an image explicitly tagged `trigger=http` is reachable through the proxy; an unset or invalid value fails closed to `none` (404).

See [docs/en/design.md](docs/en/design.md) for the full lifecycle model, ledger schema, and concurrency design.

## Production notes

- **lamvmgr has no authentication of its own.** Put authentication in front of it — e.g. a Function URL's `AuthType`, CloudFront, or a WAF — or handle it in the MicroVM application itself.
- **lamvmgr trusts the `X-Forwarded-Host` header** to resolve the target image (see [Configuration](#configuration)). Whatever reverse proxy sits in front of lamvmgr must normalize/set this header itself; do not let it pass through unvalidated from an external caller.
- **`--default-max-concurrency` (default `10000`) is a soft, best-effort limit**, not a hard admission-control gate: under concurrent bursts it can transiently be exceeded. Since every request beyond an image's warm/suspended capacity launches a newly billed MicroVM, set this considerably lower than the default in production to bound cost.
- **An unknown subdomain (a well-formed image name that doesn't actually exist) triggers a `ListMicrovmImages` call** — a Lambda control-plane API with an account-wide shared rate limit — to resolve it. The result (including "not found") is cached, but cycling through more distinct names than the cache holds (1024 entries) invalidates the cache and forces an API call on every request. This resolution happens before the `trigger` check, so `trigger=none` does not protect against it. Put rate limiting, not just authentication, in front of lamvmgr (CloudFront + WAF, a Function URL's `AuthType`, etc.).

## Required AWS resources

- **A DynamoDB table** (default name `lamvmgr`) for lamvmgr's own ledger. Created automatically at startup unless `--no-auto-ensure` is given, in which case it must already exist (e.g. provisioned by IaC).
- **An EventBridge Scheduler schedule group** (default name `lamvmgr`), only when running on Lambda. Same auto-ensure/`--no-auto-ensure` behavior as the DynamoDB table; not used off Lambda.
- **IAM permissions** for the Lambda MicroVMs API, DynamoDB, and EventBridge Scheduler. See [example/terraform/iam.tf](example/terraform/iam.tf) for a reference policy.

## License

MIT. See [LICENSE](LICENSE).
