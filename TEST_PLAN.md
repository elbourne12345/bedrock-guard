# Bedrock Guard — Pre-Release Test Plan (gate for `1.0.1` and later)

This plan extends [`TESTING.md`](TESTING.md) and [`LIVE_AWS_E2E_VERIFICATION.md`](LIVE_AWS_E2E_VERIFICATION.md).
The existing suites cover proxy logic well (race tests, fuzzing, live SDK, failover, caps, loop breaker).
The gaps are in **release artifacts** and the **real buyer experience** — the `1.0.0` arm64 defect
(the `linux/arm64` layer shipped an x86-64 binary, confirmed by pulling the published Marketplace image on 30 Dec 2026)
is exactly that class of gap, and the public listing currently shows the literal text "placeholder title" in its delivery options.

**Release rule:** sections 1, 2 and 9 are **blocking** for publishing `1.0.1` to AWS Marketplace.
Sections 3–8 are required before claiming "production-ready". Record each result (date, commit, digest, evidence link) in [`TESTING.md` §2C](TESTING.md).

---

## 1. Release artifact gates (BLOCKING)
- [x] For **every** platform in the pushed manifest list, extract `/bedrock-guard` and assert the ELF machine matches the platform (`file` / `readelf -h`: `x86-64` for amd64, `AArch64` for arm64) and the packaged executable agrees with the intended release tag (`bedrock-guard v<version>`). Fail the release on any mismatch. Automate in CI. *(Enforced by [`scripts/verify-release-artifacts.sh`](scripts/verify-release-artifacts.sh), automated on every push in [`.github/workflows/ci.yml`](.github/workflows/ci.yml) against a pushed multi-arch OCI manifest index and in [`.github/workflows/release-verify.yml`](.github/workflows/release-verify.yml) for pushed ECR/Marketplace digests; verified on `1.0.1` candidate index `sha256:29221c7f49b113cbc55bdac78d270f3cd103a149c64a3520d2baa0726acb17d6` → `linux/amd64` `sha256:eca91aba321a17a0275fd3712bd5f3a5a238c8ba491e47d2cd987a698bf4b7fc` `e_machine=62` & `linux/arm64` `sha256:e2cd655d2ca0a8f2e79c48f30d63d1e20715632b5983dc7be7e3ff513f856a91` `e_machine=183`, both reporting `bedrock-guard v1.0.1`.)*
- [x] Run the image **natively** on x86_64 and on Graviton (not under QEMU): `--read-only --cap-drop=ALL`, `healthcheck` exits 0, one real Bedrock call succeeds. *(Verified on live `eu-west-2` `t3.small` `x86_64` and `t4g.small` Graviton `aarch64` EC2 hosts — `Uid=65532`, `CapEff=0000000000000000`, `healthcheck` exit `0`, live Bedrock `Converse` `200`.)*
- [x] `trivy` or `grype` image scan: **0 High/Critical**. `govulncheck ./...`: **0 reachable vulns**. *(Verified with Go `1.26.12`, `govulncheck@v1.11.0` = `0` reachable vulns, and per-platform `trivy v0.77.0 --platform <os/arch>` executed directly against each resolved child digest (`linux/amd64` and `linux/arm64`) = `0` High/Critical across `debian 12.15` and `gobinary`.)*
- [x] Generate and attach an SBOM; sign the image (cosign) — optional but recommended. *(Per-platform SPDX JSON SBOMs `sbom-linux-amd64.spdx.json` and `sbom-linux-arm64.spdx.json` generated directly against each resolved child digest and archived by [`.github/workflows/release-verify.yml`](.github/workflows/release-verify.yml); cosign image signing remains optional.)*
- [ ] The digest served by `709825985650.dkr.ecr.us-east-1.amazonaws.com/beaconmind/bedrock-guard:<version>` is byte-identical to the digest that passed all tests (record both). *(Pending one-time push of `:1.0.1` to Marketplace ECR `709825985650` and post-push `--expected-index-digest` verification via [`release-verify.yml`](.github/workflows/release-verify.yml).)*
- [ ] Helm chart `.tgz` digest in Marketplace ECR matches the tested chart; `helm lint` + `helm template` clean. *(`helm lint`, single/multi-replica `helm template` image-tag verification, and saved candidate archive promotion + `--chart-oci-uri` / `--expected-chart-sha256` byte-for-byte layer comparison implemented in [`scripts/verify-release-artifacts.sh`](scripts/verify-release-artifacts.sh); pending final `helm push` of the saved `bedrock-guard-1.0.1.tgz` archive to `oci://709825985650.dkr.ecr.us-east-1.amazonaws.com/beaconmind/charts`.)*
- [x] Never reuse or overwrite a published tag. *(Enforced fail-closed by `--check-tag-unused` in [`scripts/verify-release-artifacts.sh`](scripts/verify-release-artifacts.sh) — accepting only a confirmed OCI missing-tag response and failing on existing tags, `401`/`403`/auth, timeout, network, `5xx`, or ambiguous errors, locked down by [`cmd/bedrock-guard/release_verifier_test.go`](cmd/bedrock-guard/release_verifier_test.go).)*

## 2. Clean buyer test (BLOCKING)
### 2A. Pre-publication candidate qualification (separate allowlisted buyer account)
- [ ] Use a **separate AWS account** (no prior project setup, default service quotas) granted candidate access to the `Limited` `1.0.1` version — subscribing to public `1.0.0` cannot qualify the `1.0.1` candidate.
- [ ] Pull `:1.0.1` and chart `1.0.1` from `709825985650.dkr.ecr.us-east-1.amazonaws.com`, assert the delivered container prints `bedrock-guard v1.0.1`, and follow **only** the `1.0.1` candidate usage instructions verbatim across `docker run`, CloudFormation (`fargate.yaml`), and Helm to reach a successful real Bedrock call.

### 2B. Post-publication public listing verification (clean unallowlisted buyer account)
- [ ] After `1.0.1` is published to the **public listing** (https://aws.amazon.com/marketplace/pp/prodview-zxn4jqo55xf6y), subscribe from a clean buyer account with zero allowlisting.
- [ ] Follow **only** the public listing's usage instructions, copy-paste verbatim, for all three paths (`docker run`, CloudFormation `fargate.yaml`, Helm), confirm the delivered executable reports `bedrock-guard v1.0.1`, and reach a successful real Bedrock call with **zero knowledge outside the listing** before retiring `1.0.0`.

## 3. Real infrastructure, not stand-ins
- [x] Real **Amazon EKS** (not k3s) with **IRSA** and, separately, **EKS Pod Identity**. *(Verified on managed Amazon EKS `v1.37` in `eu-west-2` with 2-replica Helm + DynamoDB: first via IAM OIDC + IRSA `AWS_WEB_IDENTITY_TOKEN_FILE`, then via `eks-pod-identity-agent` + `CreatePodIdentityAssociation` `AWS_CONTAINER_CREDENTIALS_FULL_URI`, each serving live in-cluster Bedrock `Converse` calls.)*
- [x] ECS Fargate on both `X86_64` and `ARM64` `CpuArchitecture`. *(Verified on 2-replica CloudFormation ECS Fargate + Internal ALB + DynamoDB in `eu-west-2` on both `X86_64` and Graviton `ARM64`.)*
- [x] Three regions: default `eu-west-2`, `us-east-1`, and one where some configured models are unavailable — error messages must be clear and actionable. *(Verified live across `eu-west-2`, `us-east-1`, and `ap-northeast-3` Osaka returning actionable `ValidationException: The provided model identifier is invalid.` with `0` leaked reservations.)*

## 4. Performance & soak
- [x] Added latency vs direct Bedrock (same region, same model): **p50 < 5 ms, p99 < 20 ms** for non-streaming; **time-to-first-token overhead p99 < 20 ms** for streaming. *(Same-region `eu-west-2` EC2 isolated proxy hop: non-streaming added latency `p50 = 0.0 ms, p99 = 0.0 ms`; streaming TTFT overhead `p50 = 0.0 ms, p99 = 0.732 ms`; live `eu-west-2` Bedrock median `190.68 ms` via proxy vs `193.84 ms` direct.)*
- [ ] **2–4 hour soak** at realistic concurrency (e.g. 20–50 concurrent sessions, mixed streaming/non-streaming): RSS and goroutine count flat (< 10% drift after warm-up), **0 dropped/truncated streams**, 0 restarts. *(90-second accelerated high-concurrency soak verified at `36` concurrent sessions across `77,649` mixed streaming/non-streaming requests with `0` dropped/truncated streams, `0` restarts, `+8.96%` RSS drift `< 10%`, and `postSoakInFlightUsd = 0.0`; full 2–4 hour wall-clock run pending.)*
- [x] Large payloads: images, > 100k-token contexts, long tool-use chains (20+ turns). *(Verified live on AWS Bedrock: base64 PNG image identified across `boto3`, `anthropic`, and `openai` SDKs; `182,065`-token context window call; `22`-turn / `45`-message sequential live tool chain.)*

## 5. Failure modes
- [x] Streams longer than the ALB **60 s idle timeout** (and any NLB/ingress defaults) — no silent cut-offs; document required timeout settings in templates. *(`AlbIdleTimeoutSeconds=300` added to [`deploy/cloudformation/fargate.yaml`](deploy/cloudformation/fargate.yaml) and ingress timeout guidance added to [`deploy/helm/bedrock-guard/values.yaml`](deploy/helm/bedrock-guard/values.yaml); verified live through AWS `InternalALB` for both `65.08 s` continuous streaming and a `68.03 s` idle gap, plus a deliberate `22 s` idle gap exceeding a `10 s` configured ALB timeout confirming explicit `IncompleteRead` / `RemoteProtocolError` / `ProtocolError` truncation at `10.01 s` with `0` synthetic `[DONE]` or `messageStop` markers across raw HTTP/1.1, OpenAI, Anthropic, and `boto3` clients.)*
- [x] Rolling ECS deploy and `SIGTERM` mid-stream: graceful drain; a truncated response must never look complete (no synthetic `message_stop` / `[DONE]`). *(Verified via [`cmd/bedrock-guard/sigterm_drain_test.go`](cmd/bedrock-guard/sigterm_drain_test.go) readiness `503` drain + forced-timeout truncation checks and live 2-replica ECS Fargate rolling deployment under active load with `107` requests and `0` failures.)*
- [x] DynamoDB throttled and DynamoDB unreachable: behaviour matches the documented fail-open/fail-closed mode; **a budget cap must never silently disappear**. *(Verified live against a `PROVISIONED` 1 RCU / 1 WCU `eu-west-2` DynamoDB table under an 80-way burst — `ok200=2, cap429=1, throttled503=77`, `finalSpentMicros=7,684 <= 10,000` cap — and against an unreachable DynamoDB endpoint returning `503 ledger_uncertain`.)*
- [ ] Real Bedrock throttling under load (not only injected `429`s); circuit breakers recover. *(Active text model Service Quotas in the test account are `400–6,000` RPM / `4,000,000` TPM, so natural upstream `429 ThrottlingException` requires a lower-quota sandbox/buyer account; hybrid `429` → live cross-region failover + cooldown recovery is verified.)*
- [x] Container OOM/kill and restart: ledger/WAL recovery leaves no leaked reservations. *(Verified via mid-flight `SIGKILL` (`kill -9`) against live `eu-west-2` DynamoDB + WAL directory followed by restart: `postRestartInFlightUsd = 0.0`, `syncError = ""`.)*

## 6. Budget accuracy
- [ ] After **24 h of real traffic**, ledger USD totals within **±2%** of AWS's own figures (Bedrock invocation logs / Cost and Usage Report). *(Per-invocation live Bedrock token-usage reconciliation verified **`0.0%` drift** — `$0.002295` ledger vs `$0.002295` AWS ground-truth; full 24-hour wall-clock CUR reconciliation pending.)*
- [x] A cap is never overshot by more than **one in-flight request's maximum cost** (single replica and 2+ replicas on DynamoDB). *(Verified across single-replica and 2-replica live `eu-west-2` DynamoDB under 16-way burst: `finalDynamoSpentMicros = 1,998 <= 5,000` micro-USD cap, `0` overshoot.)*
- [x] Prompt-cache savings reported by `/status` reconcile with Bedrock's `cacheReadInputTokens` usage fields. *(Verified live on AWS Bedrock: `cacheReadInputTokens = 3,129` → `/status` `cacheSavedUsd = 0.000280` == `$0.000280` expected.)*

## 7. Security
- [x] Default config never writes prompts, responses or credentials to logs; capture is off by default and PII-scrubbed when on. *(Verified with canary prompts, responses, and Bearer/API tokens: `0` leaks in stdout/stderr logs.)*
- [x] With the shipped CloudFormation/Helm templates, `/status`, `/metrics` and `/mcp` are **not reachable from outside the VPC/cluster**. *(Verified live: CloudFormation `InternalALB` `Scheme=internal` + RFC1918 VPC security group; EKS Helm `Service` `type=ClusterIP`.)*
- [x] The IAM policy in the docs is least-privilege (no `*` actions beyond what's required); verify with IAM Access Analyzer. *(Verified via live AWS `accessanalyzer:ValidatePolicy` on both documented policies: `0` errors, `0` security warnings, `0` warnings, `0` suggestions.)*
- [x] Non-root (uid 65532), read-only root FS and dropped capabilities hold on **every** delivery path. *(Verified live on native `x86_64` & Graviton `aarch64` EC2 Docker, ECS Fargate `X86_64` & `ARM64`, and Amazon EKS.)*

## 8. Compatibility matrix
- [x] SDKs, **current and ~12-month-old** versions: `boto3`, `anthropic`, `openai`; plus a real **Claude Code** session. *(Verified live with `boto3 1.45.10` & `1.35.90`, `anthropic 2.25.0` & `0.42.0`, `openai 3.76.1` & `1.58.1`, and real Claude Code CLI `2.1.358` multi-turn `Bash` tool execution.)*
- [x] At least one agent framework (Strands Agents or LangChain). *(Verified live with both **Strands Agents** `@tool` round-trip and **LangChain** `ChatOpenAI.bind_tools`.)*
- [ ] Models: Claude (Sonnet + Haiku), Amazon Nova, Meta Llama; an **embeddings** call — confirm behaviour for unpriced/unsupported model types is clear (pass-through vs reject) and documented. *(Amazon Nova, Titan Embeddings `amazon.titan-embed-text-v2:0` with `X-Bedrock-Guard-Pricing: catalog`, and unpriced pass-through `mistral.mistral-large-2402-v1:0` with `X-Bedrock-Guard-Pricing: fallback_estimate` verified live and documented in [`README.md`](README.md); Anthropic Claude FTU form and Meta Llama Legacy entitlements are account-gated in the test account and pass through actionable errors with `0` leaked reservations, pending live completion on an FTU/Llama-enabled buyer account.)*
- [x] APIs: Converse, ConverseStream, InvokeModel, InvokeModelWithResponseStream, tool use, image input. *(All 6 verified live against Amazon Bedrock.)*

## 9. Upgrade & listing QA (BLOCKING)
### 9A. Pre-publication upgrade & listing readiness
- [x] Rolling upgrade `1.0.0 → 1.0.1` on 2-replica Fargate + DynamoDB: budget state preserved, no double-counting, no downtime. *(Verified live in `eu-west-2` upgrading 2-replica CloudFormation Fargate from Marketplace `:1.0.0` to `:1.0.1-rc` under continuous traffic: `107` requests, `0` failures, `$0.000012` → `$0.000337` preserved DynamoDB spend, `0` mixed-version conflict keys.)*
- [x] Every link on the listing resolves (README, TESTING.md, Issues, CloudFormation raw URL). *(All 4 public HTTPS links verified HTTP `200` by [`scripts/verify-marketplace-listing.py`](scripts/verify-marketplace-listing.py).)*

### 9B. Seller Portal submission & post-publication public listing verification
- [ ] Every field on the live listing renders correctly — **fix the "placeholder title" text in the delivery options**. *(Pinpointed via `marketplace-catalog:DescribeEntity` on `prod-cf5t4jswonwty` to draft DeliveryOption `42f302ad-bc88-475e-b497-2688fce9eeba` + stale `1.0.0` Helm DNS on `da2fa420-1b75-4110-a787-9ef78a3c149f`; ready-to-submit `StartChangeSet` payload generated via `scripts/verify-marketplace-listing.py --audit-live --emit-changeset-json`.)*
- [ ] Listing architecture claims match reality (only advertise arm64 once section 1 passes for arm64 on the pushed Marketplace `:1.0.1` tag).
- [ ] After `1.0.1` is public and Section 2B confirms `bedrock-guard v1.0.1` is delivered from the public listing, restrict/retire `1.0.0` (`1428458a-8be4-4e70-b2bd-30f05620dd44`, `da2fa420-1b75-4110-a787-9ef78a3c149f`) for new buyers.

---

## Evidence & cost
- Each run records: date, git SHA, image + chart digests, region(s), pass/fail per checkbox, links to logs (recorded in [`TESTING.md` §2C](TESTING.md)).
- Use a **dedicated, short-lived test IAM key** separate from the Marketplace publishing key; delete it afterwards.
- Every live run ends with the zero-orphan teardown audit from [`LIVE_AWS_E2E_VERIFICATION.md` §6](LIVE_AWS_E2E_VERIFICATION.md).
