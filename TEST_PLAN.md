# Bedrock Guard — Pre-Release Test Plan (gate for `1.0.1` and later)

This plan extends [`TESTING.md`](TESTING.md) and [`LIVE_AWS_E2E_VERIFICATION.md`](LIVE_AWS_E2E_VERIFICATION.md).
The existing suites cover proxy logic well (race tests, fuzzing, live SDK, failover, caps, loop breaker).
The gaps are in **release artifacts** and the **real buyer experience** — the `1.0.0` arm64 defect
(the `linux/arm64` layer shipped an x86-64 binary, confirmed by pulling the published Marketplace image on 30 Dec 2026)
is exactly that class of gap, and the public listing currently shows the literal text "placeholder title" in its delivery options.

**Release rule:** sections 1, 2 and 9 are **blocking** for publishing `1.0.1` to AWS Marketplace.
Sections 3–8 are required before claiming "production-ready". Record each result (date, commit, digest, evidence link) in `TESTING.md`.

---

## 1. Release artifact gates (BLOCKING)
- [ ] For **every** platform in the pushed manifest list, extract `/bedrock-guard` and assert the ELF machine matches the platform (`file` / `readelf -h`: `x86-64` for amd64, `AArch64` for arm64). Fail the release on any mismatch. Automate in CI.
- [ ] Run the image **natively** on x86_64 and on Graviton (not under QEMU): `--read-only --cap-drop=ALL`, `healthcheck` exits 0, one real Bedrock call succeeds.
- [ ] `trivy` or `grype` image scan: **0 High/Critical**. `govulncheck ./...`: **0 reachable vulns**.
- [ ] Generate and attach an SBOM; sign the image (cosign) — optional but recommended.
- [ ] The digest served by `709825985650.dkr.ecr.us-east-1.amazonaws.com/beaconmind/bedrock-guard:<version>` is byte-identical to the digest that passed all tests (record both).
- [ ] Helm chart `.tgz` digest in Marketplace ECR matches the tested chart; `helm lint` + `helm template` clean.
- [ ] Never reuse or overwrite a published tag.

## 2. Clean buyer test (BLOCKING)
- [ ] Use a **separate AWS account** with no prior project setup and default service quotas.
- [ ] Subscribe via the **public listing** (https://aws.amazon.com/marketplace/pp/prodview-zxn4jqo55xf6y).
- [ ] Follow **only** the listing's usage instructions, copy-paste verbatim, for all three paths: `docker run`, CloudFormation (`fargate.yaml`), Helm.
- [ ] Pass = each path reaches a successful real Bedrock call with **zero knowledge outside the listing**. Any step that needed guesswork is a listing bug.

## 3. Real infrastructure, not stand-ins
- [ ] Real **Amazon EKS** (not k3s) with **IRSA** and, separately, **EKS Pod Identity**.
- [ ] ECS Fargate on both `X86_64` and `ARM64` `CpuArchitecture`.
- [ ] Three regions: default `eu-west-2`, `us-east-1`, and one where some configured models are unavailable — error messages must be clear and actionable.

## 4. Performance & soak
- [ ] Added latency vs direct Bedrock (same region, same model): **p50 < 5 ms, p99 < 20 ms** for non-streaming; **time-to-first-token overhead p99 < 20 ms** for streaming.
- [ ] **2–4 hour soak** at realistic concurrency (e.g. 20–50 concurrent sessions, mixed streaming/non-streaming): RSS and goroutine count flat (< 10% drift after warm-up), **0 dropped/truncated streams**, 0 restarts.
- [ ] Large payloads: images, > 100k-token contexts, long tool-use chains (20+ turns).

## 5. Failure modes
- [ ] Streams longer than the ALB **60 s idle timeout** (and any NLB/ingress defaults) — no silent cut-offs; document required timeout settings in templates.
- [ ] Rolling ECS deploy and `SIGTERM` mid-stream: graceful drain; a truncated response must never look complete (no synthetic `message_stop` / `[DONE]`).
- [ ] DynamoDB throttled and DynamoDB unreachable: behaviour matches the documented fail-open/fail-closed mode; **a budget cap must never silently disappear**.
- [ ] Real Bedrock throttling under load (not only injected `429`s); circuit breakers recover.
- [ ] Container OOM/kill and restart: ledger/WAL recovery leaves no leaked reservations.

## 6. Budget accuracy
- [ ] After **24 h of real traffic**, ledger USD totals within **±2%** of AWS's own figures (Bedrock invocation logs / Cost and Usage Report).
- [ ] A cap is never overshot by more than **one in-flight request's maximum cost** (single replica and 2+ replicas on DynamoDB).
- [ ] Prompt-cache savings reported by `/status` reconcile with Bedrock's `cacheReadInputTokens` usage fields.

## 7. Security
- [ ] Default config never writes prompts, responses or credentials to logs; capture is off by default and PII-scrubbed when on.
- [ ] With the shipped CloudFormation/Helm templates, `/status`, `/metrics` and `/mcp` are **not reachable from outside the VPC/cluster**.
- [ ] The IAM policy in the docs is least-privilege (no `*` actions beyond what's required); verify with IAM Access Analyzer.
- [ ] Non-root (uid 65532), read-only root FS and dropped capabilities hold on **every** delivery path.

## 8. Compatibility matrix
- [ ] SDKs, **current and ~12-month-old** versions: `boto3`, `anthropic`, `openai`; plus a real **Claude Code** session.
- [ ] At least one agent framework (Strands Agents or LangChain).
- [ ] Models: Claude (Sonnet + Haiku), Amazon Nova, Meta Llama; an **embeddings** call — confirm behaviour for unpriced/unsupported model types is clear (pass-through vs reject) and documented.
- [ ] APIs: Converse, ConverseStream, InvokeModel, InvokeModelWithResponseStream, tool use, image input.

## 9. Upgrade & listing QA (BLOCKING)
- [ ] Rolling upgrade `1.0.0 → 1.0.1` on 2-replica Fargate + DynamoDB: budget state preserved, no double-counting, no downtime.
- [ ] Every field on the live listing renders correctly — **fix the "placeholder title" text in the delivery options**.
- [ ] Every link on the listing resolves (README, TESTING.md, Issues, CloudFormation raw URL).
- [ ] Listing architecture claims match reality (only advertise arm64 once section 1 passes for arm64).
- [ ] After `1.0.1` is public, restrict/retire `1.0.0` for new buyers.

---

## Evidence & cost
- Each run records: date, git SHA, image + chart digests, region(s), pass/fail per checkbox, links to logs.
- Use a **dedicated, short-lived test IAM key** separate from the Marketplace publishing key; delete it afterwards.
- Every live run ends with the zero-orphan teardown audit from `LIVE_AWS_E2E_VERIFICATION.md` §6.
