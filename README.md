# bedrock-guard

**Zero-code-change Quota-Failover, Real-Time USD Budget Kill-Switch, Loop Breaker & Prompt-Cache Proxy for Amazon Bedrock.**

Single static binary (`~11 MB`, `distroless/static-debian12:nonroot`, zero Postgres dependency) built for ECS/EKS sidecars, 1-click VPC Fargate Gateways, Claude Code, and `boto3` / AWS SDK v3 workloads.

## 30-Second Quick Start (Zero Application Code Changes)

Start `bedrock-guard` locally or as an ECS/EKS/Lambda sidecar:

```bash
BG_PRIMARY_REGION=eu-west-2 \
BG_FAILOVER_TARGETS="eu-west-2,eu:eu-central-1,eu:eu-west-1" \
BG_BUDGET_HOURLY_USD=15.00 \
BG_BUDGET_DAILY_USD=100.00 \
BG_AUTO_CACHE_MIN_CHARS=4096 \
./bedrock-guard
```

Point **any** unmodified `boto3`, `@aws-sdk/client-bedrock-runtime`, LangGraph, or Strands application at it with **two environment variables**:

```bash
export AWS_ENDPOINT_URL_BEDROCK_RUNTIME=http://127.0.0.1:8080
export AWS_MAX_ATTEMPTS=1   # Disables nested SDK backoff so bedrock-guard fails over in 0ms
```

Or route **Claude Code** / Anthropic & OpenAI SDK tools through the exact same USD budget circuit breaker (full SSE `stream: true` and tool-calling supported):

```bash
export ANTHROPIC_BASE_URL=http://127.0.0.1:8080
export OPENAI_BASE_URL=http://127.0.0.1:8080/v1
```

## Key Capabilities

1. **Residency-Safe Regional Failover & SigV4 Re-Signing:** Pre-header failover (`429`, `500`, `503`, `529`, and TTFT header deadlines) across residency-locked rings (e.g. `eu-west-2` in-region → `eu-central-1` / `eu-west-1` with automatic `eu.*` Inference Profile rewriting) without terminating long-running streams once headers arrive.
2. **Zero-Buffering Binary `ConverseStream` (`application/vnd.amazon.eventstream`):** Streams raw binary frames directly to AWS SDK callers while decoding the terminal `metadata` frame in a non-blocking tee to reconcile exact micro-USD spend.
3. **Real-Time Two-Phase USD Circuit Breaker:** Reserves estimated micro-USD pre-flight (in-memory or multi-replica DynamoDB) and returns an authentic Bedrock `429 ThrottlingException` (or Anthropic/OpenAI `rate_limit_error`) the instant an hourly, daily, or per-session cap is reached.
4. **Stateless Stuck-Agent Loop Killer:** Inspects `messages[]` tool history to halt identical consecutive `toolUse` loops (`A → A → A → A`), alternating ping-pong loops (`A ↔ B`), and 60-second session velocity spikes.
5. **Automatic `cachePoint` Injection & Parameter Hygiene:** Losslessly injects Bedrock prompt-cache checkpoints on large `system` and `toolConfig.tools` blocks (respecting the 4-checkpoint protocol cap) and strips incompatible `temperature`/`topP` fields when extended `thinking` is enabled.
6. **Zero-Downtime `SIGHUP` Reload & Offline `stub` Mode:** Send `kill -HUP <pid>` to atomically reload `scopes` (budgets, added/removed scopes, virtual keys, model allowlists, loop breakers), `residency_rings`, `pricing_overrides`, `capture_jsonl_path` / `capture_scrub_pii`, `auto_cache_min_chars`, `reserve_max_output_tokens`, `allow_unsigned_ingress`, and `upstream_mode` (`stub` for zero-cost offline CI testing) without dropping active streams. Startup-bound settings (`listen`, `primary_region`, and `state.*` ledger backend/table/region/flush/journal settings) require a process restart; `SIGHUP` rejects changes to restart-only settings before applying any pricing or config mutation.
7. **AgentCore `/mcp` & [`bedrock-upgrade-tester`](https://github.com/elbourne12345/bedrock-upgrade-tester) Integration:** Inspect live budgets, regional circuit health, and `Legacy`/`EOL` model hits via Streamable HTTP `POST /mcp` (`2025-11-25` & `2026-07-28`), and set `BG_CAPTURE_JSONL_PATH=/tmp/staging.jsonl` to emit PII-scrubbed `captureVersion: "1"` traces directly consumable by `bedrock-upgrade compile-capture`.

## CLI Subcommands

```bash
./bedrock-guard serve -config examples/config.yaml   # Run proxy (default when subcommand omitted)
./bedrock-guard validate -config examples/config.yaml # Validate YAML + env config in CI/CD
./bedrock-guard catalog                               # Print embedded Bedrock model rates & EOL dates
./bedrock-guard healthcheck                           # Zero-shell distroless container health probe
```

## Reservation Modes, Embeddings / Unpriced Models, & Long-Stream Timeouts

- **`reservation_mode: "estimate"` (default):** Uses a fast 3-bytes/token input estimate capped at `reserve_max_output_tokens`, then settles exact micro-USD cost from Bedrock's response `usage` / `metadata` frame or `X-Amzn-Bedrock-Input-Token-Count` / `X-Amzn-Bedrock-Output-Token-Count` headers (persisting failed adjustments to a local `0600` crash-recovery WAL journal).
  - **Embeddings & Unpriced / Custom Models:** Known catalog models—including embeddings models such as `amazon.titan-embed-text-v2:0` (`$0.02/1M` input, `$0.00/1M` output) and `cohere.embed-english-v3` / `cohere.embed-v4:0`—are settled at their exact catalog or `pricing_overrides` rate and return `X-Bedrock-Guard-Pricing: catalog`. Unpriced or custom models not yet in `catalog.json` or `pricing_overrides` pass through in `estimate` mode with `X-Bedrock-Guard-Pricing: fallback_estimate` and settle at the conservative `$3.00 / $15.00 per MTok` fallback rate so a budget cap never silently disappears.
- **`reservation_mode: "hard_ceiling"` (`BG_RESERVATION_MODE=hard_ceiling`):** Designed for stateless multi-host Fargate/EKS deployments requiring a strict pre-flight upper bound where `actual <= reserved` even across failover and prompt-cache writes:
  - Requires structured Converse, OpenAI (`/v1/chat/completions`), or Anthropic (`/v1/messages`) requests with an explicit positive output token limit (`inferenceConfig.maxTokens`, OpenAI `max_tokens` / `max_completion_tokens`, or Anthropic `max_tokens` `<= reserve_max_output_tokens`).
  - Explicitly rejects (`400 ValidationException`, `X-Bedrock-Guard-Block-Reason: hard_ceiling_unsupported`, `$0.00` budget impact) raw `InvokeModel` payloads (including `/invoke` embeddings calls), missing/oversized output limits, opaque multimodal/S3 blocks (`image`, `document`, `video`, `audio`, `s3Location`), and residency rings containing unpriced target models.
  - Reserves worst-case input (`1 token/byte + 64`) and output tokens across the highest `(Input, CacheRead, CacheWrite)` and `Output` rates in the scope's failover ring, while still committing full observed cost and emitting `bedrock_guard_hard_ceiling_breaches_total` / `hardCeilingBreaches` alerts if observed cost ever exceeds the reservation.
- **Multimodal Images & Claude Code Compatibility:** Translates base64 PNG/JPEG/GIF/WEBP `image` and PDF/text `document` blocks across `/v1/messages` (Anthropic SDK & Claude Code, including `/v1/messages/count_tokens` and `?beta=true`) and `data:image/...;base64,...` `image_url` blocks on `/v1/chat/completions` (OpenAI SDK) directly into native Bedrock Converse blocks.
- **Long-Running Streams (`> 60s`) & Graceful `SIGTERM` Drain:** [`deploy/cloudformation/fargate.yaml`](deploy/cloudformation/fargate.yaml) configures `AlbIdleTimeoutSeconds=300` (default `300s`, up to `4000s`) on the internal ALB so streams exceeding AWS's default `60s` ALB idle timeout are never silently cut off, paired with `60s` target deregistration, `StopTimeout: 60`, `BG_DRAIN_DELAY` (`3s` default on Kubernetes Helm), and `BG_SHUTDOWN_TIMEOUT=55s` so active streams finish cleanly during rolling deployments (and any genuinely truncated upstream stream emits an explicit SSE error without synthetic `message_stop` or `[DONE]`).
- **DynamoDB Ledger Table (`state.backend: "dynamodb"`):** Partition key `pk` (`S`), TTL attribute `ttl` (`N`), and table-scoped task IAM permissions `dynamodb:PutItem`, `dynamodb:UpdateItem`, `dynamodb:GetItem`, and `dynamodb:ConditionCheckItem` (configured automatically in [`deploy/cloudformation/fargate.yaml`](deploy/cloudformation/fargate.yaml)).
- **Rolling Upgrades, WAL Journal Draining & Rollback (`state.backend: "dynamodb"`):**
  - **Mixed-Version Protection & Metrics:** Current replicas increment an epoch-scoped bucket revision (`rev`) on every DynamoDB mutation. If an older in-flight replica mutates `spent_micros` without incrementing `rev`, upgraded readers retain the conservative higher spend floor until a versioned write advances `rev` (or the bucket window rolls over) and expose two distinct signals:
    - `bedrock_guard_ledger_mixed_version_conflicts_total` (`ledgerMixedVersionConflicts` in `/status`): cumulative **monotonic counter** of distinct observed `spent_micros` changes at an unchanged nonzero `(epoch, rev)` (repeated read-only polls of an unchanged balance do not re-increment it, and—as a cumulative per-process counter—it does not reset to `0` on reconciliation within a running process).
    - `bedrock_guard_ledger_active_mixed_version_conflict_keys` (`ledgerActiveMixedVersionConflictKeys` in `/status`): live **gauge** of bucket keys currently holding a conservative mixed-version spend floor awaiting reconciliation by a versioned write or window rollover.
  - **Safe Rollout & Independent Drain Verification:** Roll new tasks/pods in while sending `SIGTERM` to old replicas so `Close()` flushes any in-memory async batches, and drain/replay any host-local `state.journal_path` WAL files from old nodes before decommissioning volumes. Confirm legacy writers and WAL journals have drained **independently** via your orchestrator and host storage (zero tasks/pods running the pre-`rev` image and all retired node WAL files empty or absent), rather than relying on conflict metrics alone—then verify `bedrock_guard_ledger_mixed_version_conflicts_total` stops increasing (`rate(...[5m]) == 0`) and `bedrock_guard_ledger_active_mixed_version_conflict_keys` returns to `0` once active buckets advance `rev` or roll over. (For custom two-phase rollouts, deploy `rev`-incrementing writers across the fleet first before enabling strict revision-ordered reads.)
  - **24-Hour WAL Replay Horizon, Durable Quarantine Evidence & Scope Naming Note:**
    - **Pre-Restart Snapshot & Durable Quarantine (`24h`):** Local WAL journal entries are eligible for automatic replay for up to **24 hours** (`86,399s`, `StrictReplayHorizon`), strictly inside DynamoDB's **48-hour** `op#<id>` deduplication TTL (`StrictOpRetention`). Before restarting a node after a prolonged (`>= 24h`) outage, preserve a restricted (`0600`) snapshot of `state.journal_path` (and `<state.journal_path>.quarantine.json` if present) to secure off-host forensic evidence. At `>= 24 hours` (`86,400s`), expired entries are atomically persisted to `<state.journal_path>.quarantine.json` (`0600`, non-replayable, preserving `id`, `opKey: "op#<id>"`, `originOpId`, `pk`, `delta`, and timestamps) **before** removal from the active WAL, and both `bedrock_guard_ledger_quarantined_adjustments` (`ledgerQuarantinedAdjustments` in `/status`) and `budgets[].syncError` (`ErrExpiredAdjustmentReplay`) remain elevated **across restarts** until the quarantine file is reconciled and archived/removed.
    - **Authoritative Reconciliation Before Manual Adjustments:** Because an ambiguous write timeout prior to an outage may already have landed on DynamoDB, always verify `GetItem(Key={"pk": {"S": opKey}}, ConsistentRead=true)` (while within the 48-hour `op#<id>` TTL) and authoritative billing/application logs before applying any manual `spent_micros` adjustment, then archive or delete `<state.journal_path>.quarantine.json`.
    - **YAML `scopes` Naming Release Note:** Configured YAML `scopes` names cannot contain the structural `|` delimiter (`bedrock-guard validate` rejects `|` in scope names; rename any existing `|`-bearing scope key before upgrading). Client `X-Bedrock-Session-Id` values remain completely arbitrary opaque strings (including `|`).
  - **Safe Rollback Sequence:** The `epoch` and `rev` attributes (and WAL `windowKind`/`windowBucket` metadata) are additive (`pk`, `spent_micros`, `ttl`, and `op#<id>` remain unchanged, and legacy WAL entries replay cleanly). To roll back cleanly, drain active replicas via `SIGTERM` (`Close()`) and confirm local WAL journals are empty before starting the prior release; before re-upgrading after unversioned writes, independently confirm legacy writers/journals are drained and allow active hourly/daily windows to roll over (or confirm `bedrock_guard_ledger_active_mixed_version_conflict_keys == 0` once versioned traffic resumes, noting that `bedrock_guard_ledger_mixed_version_conflicts_total` is cumulative per process).

## Deployment Packages

> **Container Image Prerequisite, Repository Default vs. Publicly Entitled Tags (`:1.0.3` Note & `:1.0.0` `X86_64`-only) & Overrides:**
> - **Repository default (`VERSION`):** The deployment manifests in this repository default to the pinned AWS Marketplace ECR image `709825985650.dkr.ecr.us-east-1.amazonaws.com/beaconmind/bedrock-guard:1.0.3` (matching [`VERSION`](VERSION)). Pulling from `709825985650.dkr.ecr.us-east-1.amazonaws.com` requires an active **Free (`$0.00`) AWS Marketplace subscription** on the pulling AWS account **and** that tag to be published/entitled on your subscription (a Git release pin alone does not confer buyer entitlement until AWS Marketplace version publication completes).
> - **Known `:1.0.3` limitation for `state.backend: "memory"` with `SessionUSD > 0` (`> 16,384` sessions):** Public Marketplace `:1.0.3` (built from commit `e1a236c`, OCI index `sha256:67bdcaabbab0ae6d9f85585fa5570ef8ef0bfe5549d962b13ed6296a2908f805`, chart `1.0.3` `.tgz` `sha256:f3b7e947f890f0d7a4637ba4f70239f5b4cfa8b5e30a7159e02a6fd891b1b548`) ships native `linux/amd64` + `linux/arm64` binaries and single-replica Helm defaults, **but predates post-`e1a236c` `main` fixes for pure in-memory per-session caps (`state.backend: "memory"` with `SessionUSD > 0`; default `SessionUSD` is `0` / disabled) above `16,384` sessions**, Helm chart `nodeSelector`/`tolerations`/`affinity` values, and `16`-way concurrent async DynamoDB flushing. Operators enforcing `SessionUSD > 0` on `:1.0.3` should configure `state.backend: "dynamodb"` (or build from `main`) until immutable patch version **`1.0.4`** is qualified and published.
> - **If your subscription currently entitles only public `:1.0.0` (keep `X86_64`-only constraint in mind):** Marketplace tag `:1.0.0` is **`linux/amd64` (`X86_64`) only** (its `linux/arm64` layer shipped an `x86_64` binary prior to the multi-arch `Dockerfile` fix in `9eddead`). Do **not** schedule `:1.0.0` on AWS Graviton / `ARM64`—either pass the explicit `:1.0.0` override on `X86_64` as shown for each deployment path below, or build a multi-arch image from this repository (`docker buildx build --platform linux/amd64,linux/arm64 ...`) and override with your own ECR/GHCR image URI.

- **1-Click AWS CloudFormation (ECS Fargate + DynamoDB):** [`deploy/cloudformation/fargate.yaml`](deploy/cloudformation/fargate.yaml) *(requires Free Marketplace subscription by default; to pin publicly entitled `:1.0.0` on `X86_64`, pass `--parameter-overrides CpuArchitecture=X86_64 ContainerImageUri=709825985650.dkr.ecr.us-east-1.amazonaws.com/beaconmind/bedrock-guard:1.0.0`, or pass `ContainerImageUri=<your-image-uri>`)*
- **Helm / Amazon EKS Add-on:** [`deploy/helm/bedrock-guard`](deploy/helm/bedrock-guard) *(requires Free Marketplace subscription by default; to pin publicly entitled `:1.0.0` on `amd64` nodes—including mixed `amd64`/Graviton EKS clusters—pass `--set image.repository=709825985650.dkr.ecr.us-east-1.amazonaws.com/beaconmind/bedrock-guard --set image.tag=1.0.0 --set nodeSelector."kubernetes\.io/arch"=amd64`, or pass `--set image.repository=<your-repo> --set image.tag=<tag>`; defaults to `replicaCount=1` in-memory, or scale with `--set replicaCount=2 --set env.BG_STATE_BACKEND=dynamodb --set env.BG_DYNAMODB_TABLE=<table-name>`)*
- **Terraform Module (AWS Marketplace ECR default):** [`deploy/terraform/main.tf`](deploy/terraform/main.tf) *(requires Free Marketplace subscription when `use_aws_marketplace_ecr = true`; to pin publicly entitled `:1.0.0`, pass `-var="marketplace_ecr_image_uri=709825985650.dkr.ecr.us-east-1.amazonaws.com/beaconmind/bedrock-guard:1.0.0"`. Note: `oss_image_uri` has no effect while `use_aws_marketplace_ecr=true`—to use a custom or GHCR image via `oss_image_uri`, pass both `-var="use_aws_marketplace_ecr=false"` and `-var="oss_image_uri=<your-image-uri>"`)*
- **Multi-Team Gateway Config:** [`examples/config.yaml`](examples/config.yaml)
- **AWS Marketplace Listing & ECR Release Runbook:** [`AWS_MARKETPLACE_DEPLOYMENT.md`](AWS_MARKETPLACE_DEPLOYMENT.md) (`./scripts/prepare-marketplace-release.sh`)
- **Opt-In Live AWS End-to-End Verification & Teardown Runbook:** [`LIVE_AWS_E2E_VERIFICATION.md`](LIVE_AWS_E2E_VERIFICATION.md) (`python3 scripts/verify-live-endpoint.py --offline-self-test`)

## Verification & Test Report

See **[`TESTING.md`](TESTING.md)** for the full 6-layer verification report covering 100% Go package `-race` tests, binary EventStream fuzzing, `--read-only` distroless container checks, and the 16-scenario live multi-region AWS Bedrock + multi-replica DynamoDB test matrix across official `boto3`, `openai`, and `anthropic` SDKs, plus **[`LIVE_AWS_E2E_VERIFICATION.md`](LIVE_AWS_E2E_VERIFICATION.md)** for running a full post-Marketplace acceptance & zero-orphan teardown test in an AWS account.


