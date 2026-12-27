# Testing & Verification Report

`bedrock-guard` sits directly in the inference and FinOps path of production Amazon Bedrock workloads. To guarantee wire compatibility, concurrency safety, zero reservation leaks, and resilience under regional AWS outages, every subsystem is verified across **six independent testing layers**—from Go `-race` unit suites and binary EventStream fuzzing to live multi-region Amazon Bedrock and multi-replica Amazon DynamoDB tests using official unmodified SDKs.

---

## Executive Summary Scorecard

| Verification Layer | Scope & Methodology | Result |
| :--- | :--- | :--- |
| **1. Go Static Analysis & Race-Detector Suite** | `go vet ./...` & `go test -race -count=1 ./...` across **11/11 Go packages** (`0` packages without tests) | **100% PASS** (`0` data races) |
| **2. Binary EventStream Fuzzing** | `FuzzEventStreamDecodersNeverPanic` against AWS `application/vnd.amazon.eventstream` tee & SSE translators (`11,295+` randomized frames at `~3,765 execs/sec`) | **100% PASS** (`0` panics / crashes) |
| **3. Hardened Distroless Container Security** | `gcr.io/distroless/static-debian12:nonroot` (`21.7 MB`, `uid=65532`) executed with `--read-only --cap-drop=ALL`, zero-shell `/bedrock-guard healthcheck`, and live outbound AWS TLS + SigV4 streaming | **100% PASS** |
| **4. Infrastructure-as-Code (IaC) Validation** | AWS CloudFormation (`deploy/cloudformation/fargate.yaml`), EKS Helm chart (`deploy/helm/bedrock-guard`), Terraform module (`deploy/terraform/main.tf`), and `bedrock-guard validate` | **100% PASS** |
| **5. Offline Multi-Protocol E2E Suite** | 7-stage offline chaos & protocol harness (`boto3` + Anthropic SSE + OpenAI SSE + `SIGHUP` + `/mcp` + `/metrics` + `bedrock-upgrade` trace compilation) | **7 / 7 PASS** |
| **6. Live AWS Bedrock + Multi-Replica DynamoDB Matrix** | 16 real-user production scenarios against live AWS regions (`eu-west-2`, `us-east-1`, `us-west-2`) and live `PAY_PER_REQUEST` DynamoDB tables using official `boto3`, `openai`, and `anthropic` SDKs | **16 / 16 PASS** |

---

## 1. Package-by-Package Unit & Race-Detector Coverage

Every Go package in the repository has a dedicated `*_test.go` suite executed under Go's thread sanitizer (`-race`) on every push via [`.github/workflows/ci.yml`](.github/workflows/ci.yml):

| Package | Test Suite | What Is Verified |
| :--- | :--- | :--- |
| `cmd/bedrock-guard` | [`main_test.go`](cmd/bedrock-guard/main_test.go) | `healthcheck` HTTP probes (`200` vs `503`), `validate` YAML & `pricing_overrides` error detection, `catalog` table & `--json` output |
| `internal/cacheinject` | [`cacheinject_test.go`](internal/cacheinject/cacheinject_test.go) | Lossless `cachePoint` auto-injection on large `system` and `toolConfig.tools` payloads; strict enforcement of Bedrock's 4-checkpoint maximum; unknown JSON field preservation |
| `internal/capture` | [`capture_test.go`](internal/capture/capture_test.go) | Consistent per-session PII redaction (emails, AWS access keys, Bearer/JWT tokens, UK NINOs, Luhn credit cards, phone numbers) and `0600` JSONL file permissions |
| `internal/catalog` | [`catalog_test.go`](internal/catalog/catalog_test.go) | Exact 64-bit integer micro-USD token cost & prompt-cache savings math (`1,000,000` micro-USD = `$1.00`), regional prefix normalization (`eu.*`, `us.*`, `global.*`, ARNs), and YAML override merging |
| `internal/config` | [`config_test.go`](internal/config/config_test.go) | Zero-config `BG_*` env var parsing, compact `BG_FAILOVER_TARGETS` syntax, multi-scope YAML loading, and token resolution |
| `internal/eventstream` | [`eventstream_test.go`](internal/eventstream/eventstream_test.go) | Zero-buffer binary `StreamAndTap` teeing, real-time `StreamToAnthropicSSE` and `StreamToOpenAISSE` translation (text, `tool_use`/`input_json_delta`, `thinking_delta`, `tool_calls`, exceptions, exact `metadata` token usage), and fuzzing |
| `internal/ledger` | [`ledger_test.go`](internal/ledger/ledger_test.go) | Two-phase `Reserve` → idempotent `Commit` / `Rollback` accounting, hourly/daily UTC bucket rollover, per-session caps, concurrent goroutine budget hammering (zero overshoot), and DynamoDB sync |
| `internal/loopguard` | [`loopguard_test.go`](internal/loopguard/loopguard_test.go) | Consecutive identical `toolUse` detection (`A → A → A → A`), 2-tool ping-pong oscillation (`A ↔ B`), deterministic conversation root hashing, and 60-second session turn-velocity caps |
| `internal/mcpstatus` | [`mcp_test.go`](internal/mcpstatus/mcp_test.go) | Streamable HTTP `/mcp` compliance across MCP `2025-11-25` (`initialize`) and stateless `2026-07-28` (`tools/list`, `tools/call` for all 3 tools, JSON-RPC `202 Accepted` notifications, `-32700`/`-32601`/`-32602` error codes) |
| `internal/proxy` | [`server_test.go`](internal/proxy/server_test.go), [`advanced_test.go`](internal/proxy/advanced_test.go) | Constant-time Bearer & `x-api-key` auth, `GET /v1/models` scope filtering, `tool_choice` & array `tool_result` translation, historical `toolConfig` stub synthesis, URL-encoded Inference Profile ARNs (`%2F`), `thinking`+`temperature` conflict sanitization, `x_bg_*` metadata stripping, and live config hot-reload |
| `internal/router` | [`router_test.go`](internal/router/router_test.go) | Pre-header `TTFTTimeout` failover disarming once response headers arrive (protecting multi-minute streams), per-target circuit breakers, `SIGHUP` `ReloadRings` state preservation, query-string preservation, `AWS_BEARER_TOKEN_BEDROCK` & fresh per-region AWS SigV4 re-signing |

---

## 2. Live AWS Bedrock & Multi-Replica DynamoDB Verification Matrix

In addition to mock/chaos testing, `bedrock-guard` was verified end-to-end against **live Amazon Bedrock endpoints** (`eu-west-2` London, `us-east-1` N. Virginia, and `us-west-2` Oregon) and **live Amazon DynamoDB** (`PAY_PER_REQUEST` tables with TTL enabled) using unmodified official client SDKs (`boto3`, `openai`, and `anthropic`):

| # | Scenario Tested | Client / Mechanism | What Was Verified on Live AWS | Status |
| :--- | :--- | :--- | :--- | :--- |
| **01** | **Scoped `/v1/models` Discovery** | Official `openai` SDK (`client.models.list()`) | Scope `allowed_models: ["amazon.nova-*"]` filtered returned models cleanly and passed OpenAI Pydantic `Model` validation | **PASS** |
| **02** | **OpenAI Multi-Turn Forced Tool Loop** | Official `openai` SDK | `tool_choice="required"` → live Bedrock `toolUse` → `role="tool"` execution round-trip validated by OpenAI Pydantic `ChatCompletion` | **PASS** |
| **03** | **OpenAI Live SSE Streaming** | Official `openai` SDK (`stream=True`) | Every streamed SSE frame passed `ChatCompletionChunk` validation including terminal `usage` token counts | **PASS** |
| **04** | **Anthropic Multi-Turn Forced Tool Loop** | Official `anthropic` SDK (`x-api-key`) | Named `tool_choice={"type":"tool",...}` + structured array `tool_result` blocks validated by Anthropic Pydantic `Message` | **PASS** |
| **05** | **Anthropic Stateful SSE State Machine** | Official `anthropic` SDK (`messages.stream()`) | `stream.get_final_message()` verified strict event ordering (`message_start` → `content_block_start` → `content_block_delta` → `content_block_stop` → `message_delta` → `message_stop`) | **PASS** |
| **06** | **All 4 Native Bedrock Operations** | Official `boto3` (`bedrock-runtime`) | Unmodified `converse()`, `converse_stream()`, `invoke_model()`, and `invoke_model_with_response_stream()` binary EventStream pass-through & SigV4 re-signing | **PASS** |
| **07** | **3-Hop Cascading Outage Failover** | `503` → `429` → Live AWS `us-west-2` | Hop 1 (`503`) and Hop 2 (`429`) failed over automatically to live AWS `us-west-2` with `us.*` profile rewrite; subsequent request skipped the open circuit in `0ms` | **PASS** |
| **08** | **TTFT Regional Brownout Failover** | `1800ms` pre-header hang → Live AWS stream | Hung primary region canceled at `1800ms` pre-header deadline; secondary live AWS stream ran for `3,121ms` without interruption after headers arrived | **PASS** |
| **09** | **Automatic `cachePoint` Prompt-Cache Hit** | `>4.5 KB` system prompt (2 live calls) | Auto-injected `cachePoint` (`X-Bedrock-Guard-Cache-Injected: 1`); Call 1 recorded `cache_creation_input_tokens: 1,137` and Call 2 achieved **`cache_read_input_tokens: 1,137`** on live Bedrock | **PASS** |
| **10** | **Multi-Tenant Auth & Allowlist Isolation** | `allow_unsigned_ingress: false` | Unsigned requests (`403`), invalid tokens (`403`), and unauthorized models (`403`) blocked pre-flight with `$0.00` budget impact | **PASS** |
| **11** | **Upstream `400` Reservation Rollback** | Malformed Converse payload to live AWS | Live Bedrock `400 ValidationException` rolled back 100% of the pre-flight reservation (`inFlightUsd == 0.0`, `$0.00` charged) | **PASS** |
| **12** | **Abrupt Mid-Stream TCP Disconnect** | Raw TCP socket close mid-SSE stream | In-flight reservation settled cleanly on broken client pipe (`inFlightUsd == 0.0`, zero leaked reservations) | **PASS** |
| **13** | **Noisy-Neighbor Per-Session Cap Isolation** | `X-Bedrock-Session-Id` on shared team key | Runaway session capped (`429`) at its session USD limit while sibling session on the same team key continued succeeding (`200`) | **PASS** |
| **14** | **Omitted-`tools[]` Follow-Up + Loop Breakers** | Historical `tool_use` + `A↔B` + Velocity | Synthesized historical `toolConfig` prevented Bedrock `400` on omitted-`tools` final turns; 4-cycle ping-pong & 60s velocity breakers halted runaway thread while leaving sibling threads unaffected | **PASS** |
| **15** | **Multi-Replica Distributed DynamoDB Cap** | 2 live `bedrock-guard` replicas (12-way parallel load) | Shared live AWS DynamoDB table atomically tracked cross-replica micro-USD spend (`ADD spent_micros`) and tripped `429` once combined cluster spend reached the team cap | **PASS** |
| **16** | **Zero-Downtime `SIGHUP` + PII Scrubbing + Distroless TLS** | `SIGHUP`, `bedrock-upgrade`, & Docker `--read-only` | Live `SIGHUP` budget reload dropped `0` requests; emails, UK NINOs, and AWS keys were scrubbed in `0600` JSONL (`bedrock-upgrade compile-capture` verified); distroless `--read-only --cap-drop=ALL` container streamed live TLS calls from AWS | **PASS** |

---

## 3. Reproducing the Test Suites Locally

### Run Go Static Analysis & Race-Detector Unit/Integration Tests
```bash
go vet ./...
go test -race -v -count=1 ./...
```

### Run Binary EventStream Fuzzing
```bash
go test -fuzz=FuzzEventStreamDecodersNeverPanic -fuzztime=10s ./internal/eventstream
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
