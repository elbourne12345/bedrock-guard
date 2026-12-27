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
6. **Zero-Downtime `SIGHUP` Reload & Offline `stub` Mode:** Send `kill -HUP <pid>` to reload YAML/env budgets and residency rings live without dropping active streams, or set `BG_UPSTREAM_MODE=stub` for zero-cost offline CI testing.
7. **AgentCore `/mcp` & [`bedrock-upgrade-tester`](https://github.com/elbourne12345/bedrock-upgrade-tester) Integration:** Inspect live budgets, regional circuit health, and `Legacy`/`EOL` model hits via Streamable HTTP `POST /mcp` (`2025-11-25` & `2026-07-28`), and set `BG_CAPTURE_JSONL_PATH=/tmp/staging.jsonl` to emit PII-scrubbed `captureVersion: "1"` traces directly consumable by `bedrock-upgrade compile-capture`.

## CLI Subcommands

```bash
./bedrock-guard serve -config examples/config.yaml   # Run proxy (default when subcommand omitted)
./bedrock-guard validate -config examples/config.yaml # Validate YAML + env config in CI/CD
./bedrock-guard catalog                               # Print embedded Bedrock model rates & EOL dates
./bedrock-guard healthcheck                           # Zero-shell distroless container health probe
```

## Deployment Packages

- **1-Click AWS CloudFormation (ECS Fargate + DynamoDB):** [`deploy/cloudformation/fargate.yaml`](deploy/cloudformation/fargate.yaml)
- **Helm / Amazon EKS Add-on:** [`deploy/helm/bedrock-guard`](deploy/helm/bedrock-guard)
- **Terraform Module (AWS Marketplace ECR default):** [`deploy/terraform/main.tf`](deploy/terraform/main.tf)
- **Multi-Team Gateway Config:** [`examples/config.yaml`](examples/config.yaml)

## Verification & Test Report

See **[`TESTING.md`](TESTING.md)** for the full 6-layer verification report covering 100% Go package `-race` tests, binary EventStream fuzzing, `--read-only` distroless container checks, and the 16-scenario live multi-region AWS Bedrock + multi-replica DynamoDB test matrix across official `boto3`, `openai`, and `anthropic` SDKs.

