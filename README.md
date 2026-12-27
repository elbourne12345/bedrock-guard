# bedrock-guard

**Zero-code-change Quota-Failover, Real-Time USD Budget Kill-Switch, Loop Breaker & Prompt-Cache Proxy for Amazon Bedrock.**

Single static binary (`<20 MB`, `distroless/static:nonroot`, zero Postgres dependency) built for ECS/EKS sidecars, 1-click VPC Fargate Gateways, and local Claude Code / `boto3` workflows.

## 30-Second Quick Start (Zero Application Code Changes)

Start `bedrock-guard` locally or as a pod/task sidecar:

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

## What It Protects Against

1. **Regional `ThrottlingException` & Quota Walls:** Pre-header failover across residency-locked rings (e.g. `eu-west-2` in-region → `eu-central-1` / `eu-west-1` with automatic `eu.*` Inference Profile rewriting) + per-target circuit breaking and TTFT deadlines.
2. **Zero-Buffering Binary `ConverseStream` (`application/vnd.amazon.eventstream`):** Streams raw binary frames immediately to the caller while decoding the terminal `metadata` frame in a non-blocking tee to reconcile exact micro-USD spend.
3. **Real-Time Two-Phase USD Circuit Breaker:** AWS Budgets alerts hours *after* a leaked key or stuck agent burns thousands of dollars. `bedrock-guard` reserves estimated micro-USD pre-flight (in-memory or multi-replica DynamoDB) and returns an authentic Bedrock `429 ThrottlingException` the instant an hourly, daily, or per-session cap is reached.
4. **Stateless Stuck-Agent Loop Killer:** Inspects `messages[]` tool history to halt identical consecutive `toolUse` loops (`A → A → A → A`) and ping-pong loops (`A ↔ B`) before your budget is drained.
5. **Automatic `cachePoint` Injection:** Losslessly injects Bedrock prompt-cache checkpoints on large `system` and `toolConfig.tools` blocks (respecting the 4-checkpoint protocol cap) for immediate 50–85% input token savings.
6. **Anthropic `/v1/messages`, OpenAI `/v1/chat/completions`, & AgentCore `/mcp`:** Route Claude Code or OpenAI SDK tools through the same budget cap, and inspect live budgets/circuits/Legacy EOL hits from Amazon Bedrock AgentCore via `POST /mcp` (`get_budget_status`, `get_region_health`, `list_legacy_model_usage`).
7. **Native [`bedrock-upgrade-tester`](https://github.com/elbourne12345/bedrock-upgrade-tester) Integration:** Set `BG_CAPTURE_JSONL_PATH=/tmp/staging.jsonl` to record PII-scrubbed `captureVersion: "1"` traces directly consumable by `bedrock-upgrade compile-capture`.

## Deployment Options

- **1-Click AWS CloudFormation (ECS Fargate + DynamoDB):** [`deploy/cloudformation/fargate.yaml`](deploy/cloudformation/fargate.yaml)
- **Helm / Amazon EKS Add-on:** [`deploy/helm/bedrock-guard`](deploy/helm/bedrock-guard)
- **Terraform Module (AWS Marketplace ECR default):** [`deploy/terraform/main.tf`](deploy/terraform/main.tf)
- **Multi-Team Gateway Config:** [`examples/config.yaml`](examples/config.yaml)
