# Testing & Verification Report

`bedrock-guard` sits directly in the inference and FinOps path of production Amazon Bedrock workloads. To guarantee wire compatibility, concurrency safety, zero reservation leaks, and resilience under regional AWS outages, every subsystem is verified across **local deterministic CI suites (`$0.00` cost, zero AWS credentials required)** and **opt-in live AWS verification runs**—explicitly separated below so simulated fault injection is never conflated with live AWS behavior.

---

## Executive Summary Scorecard

| Verification Layer | Execution Venue | Scope & Methodology | Result |
| :--- | :--- | :--- | :--- |
| **1. Go Static Analysis & Race-Detector Suite** | **Local / GitHub Actions CI** (`$0.00`, deterministic) | `go vet ./...` & `go test -race -count=5 ./...` across **11/11 Go packages** (`0` packages without tests), plus `-count=20` multi-replica ledger & concurrent catalog reload stress runs | **100% PASS** (`0` data races) |
| **2. Binary EventStream Fuzzing** | **Local / GitHub Actions CI** (`$0.00`, deterministic) | `FuzzEventStreamDecodersNeverPanic` against AWS `application/vnd.amazon.eventstream` tee & SSE translators (`11,295+` randomized frames at `~3,765 execs/sec`) | **100% PASS** (`0` panics / crashes) |
| **3. Hardened Distroless Container Security** | **Local / GitHub Actions CI** (`BG_UPSTREAM_MODE=stub`) | `gcr.io/distroless/static-debian12:nonroot` (`21.7 MB`, `uid=65532`) executed with `--read-only --cap-drop=ALL`, zero-shell `/bedrock-guard healthcheck`, and stub SSE inference | **100% PASS** |
| **4. Infrastructure-as-Code (IaC) Validation** | **Local / Offline** (`$0.00`, structural) | AWS CloudFormation (`deploy/cloudformation/fargate.yaml`), EKS Helm chart (`deploy/helm/bedrock-guard`), Terraform module (`deploy/terraform/main.tf`), and `bedrock-guard validate` | **100% PASS** |
| **5. Offline Multi-Protocol Chaos Harness** | **Local Simulated Upstream** (`$0.00`, mock HTTP + `boto3`) | 7-stage local mock-upstream harness (`boto3` + Anthropic SSE + OpenAI SSE + `SIGHUP` + `/mcp` + `/metrics` + `bedrock-upgrade compile-capture`) | **7 / 7 PASS** |
| **6. Opt-In Live AWS Bedrock + DynamoDB Matrix** | **Live AWS + Hybrid Fault Injection** *(manual/coordinated; not run in CI)* | 16 real-SDK scenarios (`boto3`, `openai`, `anthropic`) against live AWS Bedrock (`eu-west-2`, `us-east-1`, `us-west-2`) and live `PAY_PER_REQUEST` DynamoDB tables | **16 / 16 PASS** |
| **7. Post-Marketplace Full-Stack Live AWS E2E** | **Live AWS (`eu-central-1` → `eu-west-1`)** *(CloudFormation Fargate `X86_64` & `ARM64`, Internal ALB, DynamoDB, Graviton `k3s` Helm)* | End-to-end verification of published AWS Marketplace image (`:1.0.0` `amd64` + fixed multi-arch `EM_AARCH64` `arm64`) & OCI Helm chart across 2-replica Fargate, Kubernetes Helm, 3 official SDKs, prompt caching, `429` regional failover, loop breaker, shared `$0.05` DynamoDB cap, and zero-orphan teardown | **9 / 9 PASS** *(1 `:1.0.0` `arm64` Dockerfile defect caught & fixed)* |

---

## 1. Local Deterministic & Race-Detector Coverage (11/11 Packages)

Every Go package has a dedicated `*_test.go` suite executed under Go's thread sanitizer (`-race`) on every push via [`.github/workflows/ci.yml`](.github/workflows/ci.yml) with zero external network calls:

| Package | Test Suite | Invariants & Regression Cases Verified Locally |
| :--- | :--- | :--- |
| `cmd/bedrock-guard` | [`main_test.go`](cmd/bedrock-guard/main_test.go), [`marketplace_release_test.go`](cmd/bedrock-guard/marketplace_release_test.go), [`live_e2e_verifier_test.go`](cmd/bedrock-guard/live_e2e_verifier_test.go), [`sighup_reload_test.go`](cmd/bedrock-guard/sighup_reload_test.go) | `healthcheck` HTTP probes (`200` vs `503`), `validate` YAML & `pricing_overrides` error detection, `catalog` table & `--json` snapshot output; Helm fail-fast `replicaCount > 1` + `dynamodb` guards; `prepare-marketplace-release.sh` YAML/Terraform atomic release pinning; multi-arch `Dockerfile` `EM_AARCH64` build-arg guard; 2-replica ALB `verify-live-endpoint.py` safety-fuse & participation regressions; `SIGHUP` immediate `/status` budget/scope updates, stale in-flight reservation epoch protection, live `capture_scrub_pii` toggling, and restart-only (`listen`, `primary_region`, `state.*`) pre-mutation rejection |
| `internal/cacheinject` | [`cacheinject_test.go`](internal/cacheinject/cacheinject_test.go) | Lossless `cachePoint` auto-injection on large `system` and `toolConfig.tools` payloads; strict enforcement of Bedrock's 4-checkpoint maximum; unknown JSON field preservation |
| `internal/capture` | [`capture_test.go`](internal/capture/capture_test.go) | Consistent per-session PII redaction (emails, AWS keys, Bearer/JWTs, UK NINOs, Luhn cards, phones); `0600` creation mode; **tightening pre-existing permissive (`0644`/`0666`) files to `0600`**; **refusing symlink capture targets** |
| `internal/catalog` | [`catalog_test.go`](internal/catalog/catalog_test.go) | Exact 64-bit integer micro-USD cost & cache-savings math with **128-bit saturating multiplication**; **`int64` micro-USD price ceiling enforcement after fractional upward rounding** (`math.MaxInt64`, `+1` micro, fractional overflow, `2^64`); **concurrent 16-reader / 4-writer `WithOverrides` race stress**; **atomic rollback on invalid overrides**; **clean base-rate restoration when overrides are removed** |
| `internal/config` | [`config_test.go`](internal/config/config_test.go) | `KnownFields(true)` strict YAML decoding (rejecting misspelled keys); **oversized YAML & `BG_BUDGET_*_USD` env budget rejection outside signed `int64` micro-USD range before `float64` narrowing/conversion**; **rejecting `\|` delimiter in YAML scope names**; unset `match_token_env` & duplicate token rejection; strict-ingress token requirement; rewrite/URL/port/negative-value validation |
| `internal/eventstream` | [`eventstream_test.go`](internal/eventstream/eventstream_test.go) | Zero-buffer binary `StreamAndTap` teeing; real-time `StreamToAnthropicSSE` and `StreamToOpenAISSE` translation; **interrupted/truncated upstream stream detection** (emitting SSE error frames instead of synthetic `message_stop` or `[DONE]` and suppressing truncated capture); fuzzing |
| `internal/ledger` | [`ledger_test.go`](internal/ledger/ledger_test.go), [`recovery_review_test.go`](internal/ledger/recovery_review_test.go), [`sdk_review_test.go`](internal/ledger/sdk_review_test.go), [`retry_followup_test.go`](internal/ledger/retry_followup_test.go), [`async_review_test.go`](internal/ledger/async_review_test.go), [`async_order_review_test.go`](internal/ledger/async_order_review_test.go), [`peer_order_review_test.go`](internal/ledger/peer_order_review_test.go), [`peer_inversion_test.go`](internal/ledger/peer_inversion_test.go), [`rolling_review_test.go`](internal/ledger/rolling_review_test.go), [`conflict_poll_review_test.go`](internal/ledger/conflict_poll_review_test.go), [`mixed_overlap_review_test.go`](internal/ledger/mixed_overlap_review_test.go), [`session_window_review_test.go`](internal/ledger/session_window_review_test.go), [`session_replay_followup_test.go`](internal/ledger/session_replay_followup_test.go), [`quarantine_scope_review_test.go`](internal/ledger/quarantine_scope_review_test.go), [`quarantine_crash_test.go`](internal/ledger/quarantine_crash_test.go) | **`TransactWriteItems` operation-record (`op#<id>`) deduplication on Attempt 0** across **strict & async batched (`op#async\|<id>`, pre-FIFO WAL persistence, current & legacy WAL replay across UTC year-end rollovers, epoch-scoped atomic DynamoDB bucket revisions `rev` + mixed-version legacy-writer distinct-mutation conflict counter, explicit window-kind tracking for delimiter-bearing opaque session IDs, expired-window active-gauge retirement, & overlapping-read higher-floor retention, conservative local floor + zero-replay read reconciliation, and withholding/reconciling uncertain attempted negative batches) modes** under **real AWS Go SDK v2 retryer HTTP 500 lost responses**; **consistent-read `GetItem("op#<id>")` reconciliation** + durable `compensate_reserve` / `"aborted"` tombstone recovery & `Rejection.Uncertain` (`503` vs `429`) when reads are also down; O(1) bucket item size, **24h/48h bounded replay horizon**, & **durable `0600` `.quarantine.json` evidence + user-space `SIGKILL` / simulated dir-`fsync` `EIO` / unreadable-quarantine WAL deferral & deduplicated recovery + per-scope sanitized `SyncError`/quarantine-count persistence across restarts** *(note: physical block-device power-loss / disk write-cache drop is not emulated)*; checked `int64` math |
| `internal/loopguard` | [`loopguard_test.go`](internal/loopguard/loopguard_test.go) | Consecutive identical `toolUse` detection (`A → A → A → A`), 2-tool ping-pong oscillation (`A ↔ B`), deterministic conversation root hashing, and 60-second session turn-velocity caps |
| `internal/mcpstatus` | [`mcp_test.go`](internal/mcpstatus/mcp_test.go) | Streamable HTTP `/mcp` compliance across MCP `2025-11-25` (`initialize`) and stateless `2026-07-28` (`tools/list`, `tools/call` for all 3 tools, JSON-RPC `202 Accepted` notifications, `-32700`/`-32601`/`-32602` error codes) |
| `internal/proxy` | [`server_test.go`](internal/proxy/server_test.go), [`advanced_test.go`](internal/proxy/advanced_test.go), [`ceiling_disconnect_test.go`](internal/proxy/ceiling_disconnect_test.go) | **Opt-in `reservation_mode: "hard_ceiling"`** (rejecting unbounded Invoke/multimodal/unpriced targets, protecting stateless multi-host caps under outage + permanent disk loss, and committing full observed cost with `bedrock_guard_hard_ceiling_breaches_total` alerting on anomalies); **3-hop TTFT cancellation + `429` failover verifying single ingress/loopguard decision & single ledger settlement per logical request**; **concurrent mid-stream client disconnects before `metadata` during `500x` `WithOverrides` pricing reloads** (`0` leaked `inFlightUsd`); `503 ledger_uncertain` vs `429 budget_exceeded`; strict ingress auth across all 4 route families |
| `internal/router` | [`router_test.go`](internal/router/router_test.go) | Pre-header `TTFTTimeout` failover disarming once headers arrive; **50ms bounded drain on stalled `429`/`503` failover response bodies**; per-target circuit breakers & `ReloadRings` state preservation; `AWS_BEARER_TOKEN_BEDROCK` & fresh per-region SigV4 re-signing |

---

## 2. Historical Live AWS Bedrock & DynamoDB Verification Matrix

> **Important Note:** The matrix below documents opt-in verification runs executed against real AWS accounts (using temporary credentials and ephemeral `PAY_PER_REQUEST` DynamoDB tables deleted immediately on teardown). These paid AWS tests do **not** run automatically in CI. Each row explicitly states whether the scenario hit **Pure Live AWS**, **Hybrid Local Fault Injection → Live AWS Failover**, or **Proxy-Local Pre-Flight Enforcement**.

| # | Scenario Tested | Venue Classification | What Was Verified | Status |
| :--- | :--- | :--- | :--- | :--- |
| **01** | **Scoped `/v1/models` Discovery** | **Proxy-Local** (`openai` SDK) | Scope `allowed_models: ["amazon.nova-*"]` filtered catalog models cleanly and passed OpenAI Pydantic `Model` validation | **PASS** |
| **02** | **OpenAI Multi-Turn Forced Tool Loop** | **Pure Live AWS Bedrock (`eu-west-2`) + Live DynamoDB** | `tool_choice="required"` → live Bedrock `toolUse` → `role="tool"` round-trip validated by OpenAI Pydantic `ChatCompletion` | **PASS** |
| **03** | **OpenAI Live SSE Streaming** | **Pure Live AWS Bedrock (`eu-west-2`) + Live DynamoDB** | Every streamed SSE frame passed `ChatCompletionChunk` validation including terminal `usage` token counts | **PASS** |
| **04** | **Anthropic Multi-Turn Forced Tool Loop** | **Pure Live AWS Bedrock (`eu-west-2`) + Live DynamoDB** | Named `tool_choice={"type":"tool",...}` + structured array `tool_result` blocks validated by Anthropic Pydantic `Message` | **PASS** |
| **05** | **Anthropic Stateful SSE State Machine** | **Pure Live AWS Bedrock (`eu-west-2`) + Live DynamoDB** | `messages.stream().get_final_message()` verified strict event ordering (`message_start` → `content_block_start` → `content_block_delta` → `content_block_stop` → `message_delta` → `message_stop`) | **PASS** |
| **06** | **All 4 Native Bedrock Operations** | **Pure Live AWS Bedrock (`eu-west-2`) + Live DynamoDB** | Unmodified `boto3` `converse()`, `converse_stream()`, `invoke_model()`, and `invoke_model_with_response_stream()` binary EventStream pass-through & SigV4 re-signing | **PASS** |
| **07** | **3-Hop Cascading Outage Failover** | **Hybrid** (Simulated local `503` & `429` hops → **Live AWS `us-west-2`**) | Hop 1 (simulated `503`) and Hop 2 (simulated `429`) failed over to live AWS `us-west-2` with `us.*` profile rewrite; subsequent request skipped the open circuit in `0ms` | **PASS** |
| **08** | **TTFT Regional Brownout Failover** | **Hybrid** (Simulated local `1800ms` hang → **Live AWS `us-east-1`**) | Hung primary target canceled at `1800ms` pre-header deadline; secondary live AWS stream ran for `3,121ms` uninterrupted after headers arrived | **PASS** |
| **09** | **Automatic `cachePoint` Prompt-Cache Hit** | **Pure Live AWS Bedrock (`eu-west-2`)** | Auto-injected `cachePoint` (`X-Bedrock-Guard-Cache-Injected: 1`); Call 1 recorded `cache_creation_input_tokens: 1,137` and Call 2 achieved **`cache_read_input_tokens: 1,137`** on live Bedrock | **PASS** |
| **10** | **Multi-Tenant Auth & Allowlist Isolation** | **Proxy-Local Pre-Flight** | Unsigned requests (`403`), invalid tokens (`403`), and unauthorized models (`403`) blocked pre-flight with `$0.00` budget impact | **PASS** |
| **11** | **Upstream `400` Reservation Rollback** | **Pure Live AWS Bedrock (`eu-west-2`) + Live DynamoDB** | Live Bedrock `400 ValidationException` rolled back 100% of the pre-flight reservation (`inFlightUsd == 0.0`, `$0.00` charged) | **PASS** |
| **12** | **Abrupt Mid-Stream TCP Disconnect** | **Pure Live AWS Bedrock (`eu-west-2`) + Live DynamoDB** | Raw client TCP close mid-SSE stream settled in-flight reservation cleanly (`inFlightUsd == 0.0`, zero leaked reservations) | **PASS** |
| **13** | **Noisy-Neighbor Per-Session Cap Isolation** | **Pure Live AWS Bedrock (`eu-west-2`) + Live DynamoDB** | Runaway session capped (`429`) at its session USD limit while sibling session on the same team key succeeded (`200`) on live Bedrock | **PASS** |
| **14** | **Omitted-`tools[]` Follow-Up + Loop Breakers** | **Pure Live AWS** (14a) + **Proxy-Local Pre-Flight** (14b/c) | Synthesized historical `toolConfig` succeeded (`200`) on live Bedrock when `tools[]` was omitted; 4-cycle ping-pong & 60s velocity breakers halted runaway thread (`429`) while sibling thread succeeded (`200`) on live Bedrock | **PASS** |
| **15** | **Multi-Replica Distributed DynamoDB Cap** | **Pure Live AWS Bedrock + Live AWS DynamoDB** (2 proxy processes) | Two replicas under 12-way parallel load tracked shared spend in live DynamoDB and tripped `429` once combined spend reached the cap | **PASS** |
| **16** | **`SIGHUP` Reload + PII Scrubbing + Distroless TLS** | **Pure Live AWS Bedrock (`eu-west-2`)** + **Local Docker `--read-only`** | Live `SIGHUP` reload dropped `0` requests; emails, UK NINOs, and AWS keys were scrubbed in `0600` JSONL (`bedrock-upgrade compile-capture` verified); distroless `--read-only --cap-drop=ALL` container streamed live TLS calls from AWS | **PASS** |

---

## 2B. Post-Marketplace Full-Stack Live AWS E2E Verification (`2026-12-30`)

Following AWS Marketplace publication of `709825985650.dkr.ecr.us-east-1.amazonaws.com/beaconmind/bedrock-guard:1.0.0` and `oci://709825985650.dkr.ecr.us-east-1.amazonaws.com/beaconmind/charts/bedrock-guard:1.0.0`, we executed the full [`LIVE_AWS_E2E_VERIFICATION.md`](LIVE_AWS_E2E_VERIFICATION.md) runbook and [`scripts/verify-live-endpoint.py`](scripts/verify-live-endpoint.py) suite inside an isolated ephemeral VPC in `eu-central-1` (failing over to `eu-west-1`) and tore down every resource upon completion.

> **Defect Caught & Resolved During Live Graviton `arm64` Testing:**
> Pulling `709825985650.dkr.ecr.us-east-1.amazonaws.com/beaconmind/bedrock-guard:1.0.0` onto a live AWS Graviton `t4g.small` (`aarch64`) host revealed that `ARG TARGETARCH=amd64` in [`Dockerfile`](Dockerfile) had compiled an `x86_64` ELF binary (`e_machine=62`) into `:1.0.0`'s `linux/arm64` manifest (`exec /bedrock-guard: exec format error`).
> - **Fix Applied & Guarded in CI:** [`Dockerfile`](Dockerfile) now uses `FROM --platform=$BUILDPLATFORM golang:1.26-alpine AS builder` with bare `ARG TARGETOS` / `ARG TARGETARCH`, verified on every push by [`TestDockerfileMultiArchTargetArchGuard`](cmd/bedrock-guard/marketplace_release_test.go) and an automated `docker buildx build --platform linux/arm64` `ELF e_machine == 183` (`EM_AARCH64`) gate in [`.github/workflows/ci.yml`](.github/workflows/ci.yml).
> - **Live Verification Status:** `:1.0.0` from AWS Marketplace ECR was verified directly on 2-replica `X86_64` ECS Fargate + Internal ALB + DynamoDB (and OCI Helm chart pull/lint); the fixed multi-arch (`linux/amd64` + `linux/arm64`, `e_machine=183`) image was pushed to an ephemeral `eu-central-1` ECR repository and verified live across native Graviton `aarch64` Docker, 2-replica Graviton `k3s` Kubernetes Helm, and 2-replica CloudFormation `CpuArchitecture=ARM64` Graviton ECS Fargate before deleting all resources. Republishing version `1.0.1` to AWS Marketplace promotes the native `EM_AARCH64` `linux/arm64` manifest and `/status` `stateBackend` field to the Marketplace registry.

| # | Live Deployment / Feature Surface | Execution Venue | Verified Outcome | Status |
| :--- | :--- | :--- | :--- | :--- |
| **E01** | **AWS Marketplace ECR & OCI Helm Chart Pull** | **Live AWS Marketplace ECR (`us-east-1`) → `eu-central-1` VPC** | Pulled `709825985650.dkr.ecr.us-east-1.amazonaws.com/beaconmind/bedrock-guard:1.0.0` onto ECS Fargate (`X86_64`) and pulled + `helm lint`-verified `oci://709825985650.dkr.ecr.us-east-1.amazonaws.com/beaconmind/charts/bedrock-guard:1.0.0` (`0` chart errors) | **PASS** |
| **E02** | **CloudFormation 2-Replica ECS Fargate + Internal ALB + DynamoDB** | **Pure Live AWS (`eu-central-1`)** ([`deploy/cloudformation/fargate.yaml`](deploy/cloudformation/fargate.yaml)) | Unmodified template provisioned ECS Cluster, `DesiredCount=2` Fargate tasks across 2 AZs (`readOnlyRootFilesystem: true`, `/tmp` ephemeral volume), Internal ALB, least-privilege IAM roles, and `PAY_PER_REQUEST` DynamoDB table with TTL (`2/2` healthy targets) | **PASS** |
| **E03** | **All 3 Official SDKs (`boto3`, `anthropic`, `openai`) + `/mcp`** | **Pure Live AWS Bedrock (`eu-central-1`) via Internal ALB** | Official `boto3` (`converse()`, binary `converse_stream()`, forced `toolChoice` `toolUse` → `toolResult`), official `openai` SDK (`models.list()` + streaming `chat.completions.create()`), official `anthropic` SDK (`messages.stream().get_final_message()` `/v1/messages` SSE), and `/mcp` `tools/call` all succeeded with `X-Bedrock-Guard-Scope: default` | **PASS** |
| **E04** | **Automatic `cachePoint` Prompt-Cache Write → Read Hit** | **Pure Live AWS Bedrock (`eu-central-1`) via Internal ALB** | `> 4,096`-char system prompt triggered `X-Bedrock-Guard-Cache-Injected: 1`, recorded upstream Bedrock cache creation on Call 1 and **`cache_read_input_tokens: 2,362`** on Call 2, and incremented cluster-wide `bedrock_guard_cache_saved_usd_total` | **PASS** |
| **E05** | **Pre-Flight Stuck-Agent Loop Breaker & `503` Fail-Closed Safety** | **Proxy-Local Pre-Flight on Live Fargate & Kubernetes** | 4-cycle identical tool loop halted pre-flight with `429` (`X-Bedrock-Guard-Block-Reason: loop_breaker`, `$0.00` spend) while sibling session succeeded (`200`); unreachable DynamoDB DNS on Kubernetes failed closed with `503` (`X-Bedrock-Guard-Block-Reason: ledger_uncertain`, `[redacted]` session key) | **PASS** |
| **E06** | **Multi-Replica Shared `$0.05` DynamoDB Cap & TTL Audit** | **Pure Live AWS Bedrock + Live DynamoDB (`eu-central-1`)** | Confirmed both Fargate replicas served ALB traffic before direct probes; concurrent waves + sequential reservation-refund drain tripped `429 budget_exceeded` across ALB and directly on both replicas; `ConsistentRead` `GetItem` + paginated `Scan` verified current-hour `spent_micros` headroom, `rev >= 2`, daily bucket TTL, and 48h `op#*` deduplication TTLs | **PASS** |
| **E07** | **Native Graviton `linux/arm64` + Live `429` Regional Failover** | **Hybrid** (`t4g.small` `aarch64`, simulated `eu-central-1` `429` → **Live AWS `eu-west-1`**) | Fixed `EM_AARCH64` (`e_machine=183`) distroless container (`--read-only --cap-drop=ALL`) failed over `eu-central-1` `429 ThrottlingException` to **live AWS `eu-west-1`** (`X-Bedrock-Guard-Region: eu-west-1`, `X-Bedrock-Guard-Failover: true`, `eu.*` profile rewrite, fresh `eu-west-1` SigV4), and Call 2 (`converse_stream`) bypassed open circuit `eu-central-1` in `0ms` (`bedrock_guard_circuit_open=1`) | **PASS** |
| **E08** | **Kubernetes (`k3s` `arm64`) Multi-Replica Helm Install** | **Pure Live AWS Bedrock + Live DynamoDB (`eu-central-1`)** ([`deploy/helm/bedrock-guard`](deploy/helm/bedrock-guard)) | Verified chart rejected unsafe `replicaCount=2` + `BG_STATE_BACKEND=memory`; deployed `replicaCount=2` + `BG_STATE_BACKEND=dynamodb` (`2/2` Ready pods on Graviton `k3s`); in-cluster client pod verified `/status` (`stateBackend=dynamodb`) and live `/v1/messages` inference via `http://bedrock-guard-bedrock-guard.bedrock-guard.svc.cluster.local:8080` | **PASS** |
| **E09** | **CloudFormation Graviton `ARM64` Fargate Rollout & Zero-Orphan Teardown** | **Pure Live AWS (`eu-central-1`)** (`CpuArchitecture=ARM64`) | Updated CloudFormation stack to `CpuArchitecture=ARM64` (`2/2` healthy Graviton Fargate tasks behind Internal ALB), verified live `boto3` `converse_stream()`, then tore down all resources and verified `0` remaining stacks, ALBs, NAT Gateways, Elastic IPs, EC2 instances, ECS clusters, DynamoDB tables, VPCs, IAM roles, or ECR repos | **PASS** |

---

## 3. Reproducing the Local `$0.00` Test Suites

All commands below run completely offline with zero AWS account or network charges:

### Run Go Static Analysis & Repeated Race-Detector Suites
```bash
go vet ./...
go test -race -v -count=1 ./...
go test -race -count=20 ./internal/ledger ./internal/catalog
```

### Run Binary EventStream & Journal Schema Fuzzing
```bash
go test -fuzz=FuzzEventStreamDecodersNeverPanic -fuzztime=10s ./internal/eventstream
go test -fuzz=FuzzJournalPayloadValidatorNeverEchoesOrPanics -fuzztime=10s ./internal/ledger
```

### Validate Configuration & Inspect Embedded Model Catalog
```bash
go build -o bedrock-guard ./cmd/bedrock-guard
BG_KEY_SUPPORT=test-token ./bedrock-guard validate -config examples/config.yaml
./bedrock-guard catalog
```

### Verify Hardened Read-Only Distroless Container (Offline Stub Mode)
```bash
docker build -t bedrock-guard:test .
docker run -d --rm --name bg-test \
  --read-only --cap-drop=ALL \
  -p 127.0.0.1:18080:8080 \
  -e BG_UPSTREAM_MODE=stub \
  bedrock-guard:test

docker exec bg-test /bedrock-guard healthcheck
curl -fsS http://127.0.0.1:18080/v1/chat/completions \
  -H "Content-Type: application/json" \
  -d '{"model":"amazon.nova-2-lite-v1:0","stream":true,"messages":[{"role":"user","content":"ping"}]}'

docker stop bg-test
```
