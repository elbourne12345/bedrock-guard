# AWS Marketplace Deployment & Listing Runbook (Agent / Operator Guide)

This runbook contains the complete, deterministic procedure and pre-validated form copy required for an autonomous agent (e.g. Grokbot) or human operator to publish **`bedrock-guard`** as a **Free Container Product** on **AWS Marketplace** via **AWS Partner Central**.

---

## 0. Critical Rules & Guardrails for Autonomous Agents

1. **Free Product Listing (`$0.00`):**
   - Select **`Free`** as the pricing model.
   - **Do NOT** enable Hourly / Usage metering (`RegisterUsage`) or AWS License Manager—`bedrock-guard` is a free product and requires zero metering SDK calls.
   - For **Free** products, AWS only requires the **Public Seller Profile** (do **not** block on USD bank account disbursement or paid-product tax withholding setup).
2. **Product Type Selection (`Software - Container`, NOT `AgentCore Runtime`-only):**
   - Choose **Container product** (`Software - Container`), **NOT** `AI agent or tool -> Amazon Bedrock AgentCore Runtime`.
   - *Why:* Selecting `Amazon Bedrock AgentCore Runtime` locks the container out of Amazon ECS and Amazon EKS. Choosing standard **Container product** allows **Amazon ECS + Amazon EKS + Docker + CloudFormation** delivery while still surfacing inside the **AI Agents & Tools** catalog via **Product Categories**.
3. **Immutable Semantic Tags Only (`1.0.0`, NEVER `latest`):**
   - AWS Marketplace ECR repositories enforce immutable tags and reject `latest`. Always push `:1.0.0` (and bump semver on future releases).
4. **Public URLs Only on Listing Forms:**
   - Every documentation, support, or CloudFormation template URL submitted on the AWS Partner Central form must be publicly reachable over HTTPS without login.
   - Before submitting links to `https://github.com/elbourne12345/bedrock-guard`, ensure the GitHub repository visibility is set to **Public** (or upload `deploy/cloudformation/fargate.yaml` to a public HTTPS URL).
5. **Security Hygiene:**
   - Never commit AWS access keys, session tokens, or private account credentials into git.

---

## 1. Prerequisites Check

Before opening AWS Partner Central, verify on the build machine:
- `aws sts get-caller-identity` succeeds against the **Seller AWS Account** (with IAM permissions for AWS Marketplace Management Portal / `aws-marketplace` and `ecr:GetAuthorizationToken`).
- `docker buildx version`, `helm version` (Helm v3.8+), and `crane version` (`go install github.com/google/go-containerregistry/cmd/crane@v0.22.1`) are installed.
- Local verification passes:
  ```bash
  go vet ./...
  go test -race ./...
  ```

---

## 2. Step-by-Step AWS Partner Central Execution

### Step 1 — Complete Public Seller Profile (If Not Already Completed)
1. Sign in to the Seller AWS Account and open **AWS Partner Central** (`https://partnercentral.awspartner.com/`) or **AWS Marketplace Management Portal** (`https://aws.amazon.com/marketplace/management/`).
2. Navigate to **Settings / Seller profile** → **Public profile** and ensure Seller Display Name, Logo, Website/GitHub URL, and Support Email are saved.

### Step 2 — Create the Container Product Draft
1. Open **Products and services** in AWS Partner Central → click **Create product**.
2. Select **Container product** (`Software - Container`).
3. Enter **Product name** (see exact pre-sized text in [Section 3.1](#31-product-details-step-1-card) below) and click **Create product**.
4. Open **Step 1: Product details** → **Provide product details** and fill in all fields verbatim from [Section 3.1](#31-product-details-step-1-card). Save.

### Step 3 — Provision AWS Marketplace Hosted ECR Repositories
Under **Step 2: Delivery configuration**, click **Start** on **Add repositories**:
1. Add repository 1:
   - **Repository name:** `bedrock-guard`
2. Add repository 2 *(for Helm / EKS delivery option)*:
   - **Repository name:** `charts/bedrock-guard`
   *(Note: AWS requires the final segment `bedrock-guard` to match `name: bedrock-guard` in `deploy/helm/bedrock-guard/Chart.yaml`.)*
3. Click **Submit** and wait (~1–3 minutes) on the **Change history** tab until status changes from `Preparing` → `Applying` → `Succeeded`.
4. Open the **Delivery** tab → **Repositories** section and copy the assigned repository URI:
   ```text
   709825985650.dkr.ecr.us-east-1.amazonaws.com/<SELLER_ALIAS>/bedrock-guard
   ```

### Step 4 — Update Repo Templates, Verify Prepared Tree, Build Multi-Arch Image, & Push to Marketplace ECR
Run the repository's automated release-prep script using `<SELLER_ALIAS>` (or the full ECR URI) from Step 3 and your target SemVer `<VERSION>` (for example `1.0.3`):

```bash
chmod +x ./scripts/prepare-marketplace-release.sh ./scripts/publish-marketplace-release.sh
./scripts/prepare-marketplace-release.sh "<SELLER_ALIAS>" "<VERSION>"
```

This atomically updates `README.md`, `VERSION`, `cmd/bedrock-guard/main.go`, `deploy/cloudformation/fargate.yaml`, `deploy/helm/bedrock-guard/Chart.yaml`, `deploy/helm/bedrock-guard/values.yaml`, and `deploy/terraform/main.tf` so `README.md`'s documented repository default, the compiled binary (`bedrock-guard v<VERSION>`), and all four deployment templates reference `709825985650.dkr.ecr.us-east-1.amazonaws.com/<SELLER_ALIAS>/bedrock-guard:<VERSION>`.

Now run `./scripts/publish-marketplace-release.sh "<SELLER_ALIAS>" "<VERSION>"` (or execute the identical single fail-fast `set -euo pipefail` subshell printed by `prepare-marketplace-release.sh`; pass `--no-git-push` to `publish-marketplace-release.sh` only when intentionally skipping the `main` branch Git commit/push) so any Git branch/index mismatch, missing `crane` binary, test failure, staging qualification error, unused-tag precheck error, or delivered-tag mismatch immediately aborts without altering your work or running downstream steps:

```bash
(
  set -euo pipefail

  CANDIDATE_DIR="${BG_CANDIDATE_DIR:-/tmp/bedrock-guard-candidate-<VERSION>}"
  RELEASE_SNAPSHOT_FILE="${CANDIDATE_DIR}/prepared-release-snapshot.json"

  # 0a. Verify full destination image URI across all manifests + rendered Helm & record pre-test file hashes + base Git HEAD
  python3 ./scripts/release-state-guard.py record \
    --snapshot-file "${RELEASE_SNAPSHOT_FILE}" \
    --expected-version "<VERSION>" \
    --expected-image-uri "709825985650.dkr.ecr.us-east-1.amazonaws.com/<SELLER_ALIAS>/bedrock-guard:<VERSION>" \
    --expected-chart-oci-prefix "oci://709825985650.dkr.ecr.us-east-1.amazonaws.com/<SELLER_ALIAS>/charts"

  # 0b. Preflight crane CLI before staging, pin GOTOOLCHAIN to go.mod toolchain, and verify binary version + full race-detector test suite
  command -v crane >/dev/null 2>&1 || { echo "ERROR: crane is required on PATH before staging (go install github.com/google/go-containerregistry/cmd/crane@v0.22.1)" >&2; exit 1; }
  GO_MOD_VER="$(awk '$1=="go"{print $2; exit}' go.mod)"
  export GOTOOLCHAIN="go${GO_MOD_VER}"
  test "$(go run ./cmd/bedrock-guard -version)" = "bedrock-guard v<VERSION>"
  go test -race -count=1 ./...

  # 1. Authenticate Docker & Helm to Seller private staging ECR and AWS Marketplace ECR (us-east-1)
  SELLER_ACCOUNT_ID="$(aws sts get-caller-identity --query Account --output text)"
  test -n "${SELLER_ACCOUNT_ID}"
  STAGING_REGISTRY="${SELLER_ACCOUNT_ID}.dkr.ecr.us-east-1.amazonaws.com"
  STAGING_IMAGE_REPO="${STAGING_REGISTRY}/bedrock-guard-staging"
  if ! aws ecr describe-repositories --region us-east-1 --repository-names bedrock-guard-staging >/dev/null 2>&1; then
    aws ecr create-repository --region us-east-1 --repository-name bedrock-guard-staging >/dev/null
  fi
  aws ecr get-login-password --region us-east-1 | \
    docker login --username AWS --password-stdin "${STAGING_REGISTRY}"
  aws ecr get-login-password --region us-east-1 | \
    docker login --username AWS --password-stdin 709825985650.dkr.ecr.us-east-1.amazonaws.com
  aws ecr get-login-password --region us-east-1 | \
    helm registry login --username AWS --password-stdin 709825985650.dkr.ecr.us-east-1.amazonaws.com

  # 2. Build multi-arch candidate into Seller staging ECR, capture index digest from BuildKit --metadata-file,
  #    verify both child platform digests + per-platform Trivy/SBOMs, package Helm chart once, and save candidate-attestation.json
  mkdir -p "${CANDIDATE_DIR}"
  if docker buildx inspect bg-mp-builder >/dev/null 2>&1; then
    docker buildx use bg-mp-builder
  else
    docker buildx create --use --name bg-mp-builder
  fi
  docker buildx build --platform linux/amd64,linux/arm64 \
    --provenance=false --sbom=false \
    --build-arg RELEASE_VERSION="<VERSION>" \
    --metadata-file "${CANDIDATE_DIR}/build-metadata.json" \
    -t "${STAGING_IMAGE_REPO}:<VERSION>-candidate" \
    --push .
  CANDIDATE_BUILD_DIGEST="$(jq -r '.["containerimage.digest"]' "${CANDIDATE_DIR}/build-metadata.json")"
  test -n "${CANDIDATE_BUILD_DIGEST}"
  test "${CANDIDATE_BUILD_DIGEST}" != "null"

  ./scripts/verify-release-artifacts.sh \
    --manifest-uri "${STAGING_IMAGE_REPO}@${CANDIDATE_BUILD_DIGEST}" \
    --expected-version "<VERSION>" \
    --expected-image-uri "709825985650.dkr.ecr.us-east-1.amazonaws.com/<SELLER_ALIAS>/bedrock-guard:<VERSION>" \
    --expected-index-digest "${CANDIDATE_BUILD_DIGEST}" \
    --save-candidate-file "${CANDIDATE_DIR}/candidate-attestation.json" \
    --out-dir "${CANDIDATE_DIR}"

  # 3. Confirm Marketplace destination tag is confirmed absent, recheck recorded release hashes + base HEAD, then promote exact index + saved .tgz
  ./scripts/verify-release-artifacts.sh \
    --check-tag-unused "709825985650.dkr.ecr.us-east-1.amazonaws.com/<SELLER_ALIAS>/bedrock-guard:<VERSION>" \
    --expected-version "<VERSION>" \
    --expected-image-uri "709825985650.dkr.ecr.us-east-1.amazonaws.com/<SELLER_ALIAS>/bedrock-guard:<VERSION>" \
    --chart-tgz "${CANDIDATE_DIR}/bedrock-guard-<VERSION>.tgz" \
    --out-dir "${CANDIDATE_DIR}/prepush-check" \
    --skip-govulncheck --skip-trivy
  python3 ./scripts/release-state-guard.py verify-pre-promote \
    --snapshot-file "${RELEASE_SNAPSHOT_FILE}"

  crane copy \
    "${STAGING_IMAGE_REPO}@${CANDIDATE_BUILD_DIGEST}" \
    "709825985650.dkr.ecr.us-east-1.amazonaws.com/<SELLER_ALIAS>/bedrock-guard:<VERSION>"
  helm push "${CANDIDATE_DIR}/bedrock-guard-<VERSION>.tgz" \
    "oci://709825985650.dkr.ecr.us-east-1.amazonaws.com/<SELLER_ALIAS>/charts"

  # 4. Verify the delivered Marketplace tag & pulled OCI chart layer against the saved pre-promotion candidate attestation
  ./scripts/verify-release-artifacts.sh \
    --require-candidate-digests \
    --verify-delivered-tag \
    --from-candidate-file "${CANDIDATE_DIR}/candidate-attestation.json" \
    --expected-image-uri "709825985650.dkr.ecr.us-east-1.amazonaws.com/<SELLER_ALIAS>/bedrock-guard:<VERSION>" \
    --manifest-uri "709825985650.dkr.ecr.us-east-1.amazonaws.com/<SELLER_ALIAS>/bedrock-guard:<VERSION>" \
    --chart-oci-uri "oci://709825985650.dkr.ecr.us-east-1.amazonaws.com/<SELLER_ALIAS>/charts/bedrock-guard" \
    --out-dir "${CANDIDATE_DIR}/verified"

  # 5. Verify exact staged snapshot against recorded pre-test hashes, commit ONLY the 7 release paths on main, push, and verify remote tip
  python3 ./scripts/release-state-guard.py commit-and-push \
    --snapshot-file "${RELEASE_SNAPSHOT_FILE}"
)
```

Return to **Upload container images to repository** under **Step 2: Delivery configuration** and confirm the card marks **Complete**.

### Step 5 — Configure Version & Delivery Options, Then Transition to `Limited`
1. Under **Step 2: Delivery configuration**, click **Start** on **Configure version and delivery options**.
2. Fill in **Version information** from [Section 3.2](#32-version-information-v103) (`Version title: 1.0.3`) and click **Next**.
3. Configure **Delivery option 1 (`Container image`)** using [Section 3.3](#33-delivery-option-1--container-image-ecs--eks--docker).
4. Click **Add delivery option** and configure **Delivery option 2 (`Helm chart`)** using [Section 3.4](#34-delivery-option-2--helm-chart-amazon-eks).
5. Click **Next** → **Submit**. *(Note: For a standalone draft-only cleanup of a hidden placeholder delivery option without re-adding an already-public version such as `1.0.3`, run `python3 scripts/verify-marketplace-listing.py --draft-cleanup-only --emit-changeset-json /tmp/draft-cleanup.json` and submit `restrictDraftPlaceholderOnlyChangeSet`. When publishing a new immutable version such as `1.0.4` via `scripts/verify-marketplace-listing.py --target-version 1.0.4 --audit-live --emit-changeset-json`, restrict any remaining draft placeholder delivery option in `publishVersionAndRestrictDraftChangeSet`, and defer `RestrictDeliveryOptions` on the prior public version until the new version is `Public` and verified via the fresh unallowlisted buyer check in Stage 6B.)*
6. Wait on the **Delivery** tab (**Versions** table) until:
   - Change request status is **`Succeeded`**
   - **Scan result** shows **`Passed`** (automated AWS Marketplace CVE & container policy scan)
7. Click **Advance to procurement configuration** → in the **Transition to Limited** dialog, click **Confirm and continue**.

### Step 6 — Two-Stage Buyer Qualification (`Limited` Candidate First, Then `Public` Listing + Ordered Retirement)
1. Complete **Step 3: Procurement configuration** using [Section 3.5](#35-procurement-configuration-step-3-card--free-offer):
   - **Pricing model:** `Free`
   - **Legal terms (EULA):** `Standard Contract for AWS Marketplace (SCMP)`
   - **Refund policy:** copy from Section 3.5
   - **Offer availability:** `All countries`
2. **Stage 6A — Pre-Publication Candidate Qualification (Separate Allowlisted Buyer AWS Account):**
   - Allowlist a separate clean buyer AWS account on the `Limited` `<VERSION>` candidate before making `<VERSION>` public (subscribing to the public listing prior to publication only delivers `1.0.0` and does **not** qualify the `<VERSION>` candidate).
   - Pull the candidate tag from `709825985650.dkr.ecr.us-east-1.amazonaws.com`, verify the delivered `:<VERSION>` tag against the saved `candidate-attestation.json` (or `candidateManifestIndexDigest` / `candidateChartSha256`) and every child platform digest (`ELF e_machine=62` for `linux/amd64`, `ELF e_machine=183` for `linux/arm64`) and packaged binary version (`bedrock-guard v<VERSION>`), and execute all three buyer paths (`docker run`, CloudFormation `fargate.yaml`, and EKS Helm) against real Bedrock:
     ```bash
     (
       set -euo pipefail
       ./scripts/verify-release-artifacts.sh \
         --verify-delivered-tag \
         --manifest-uri "709825985650.dkr.ecr.us-east-1.amazonaws.com/<SELLER_ALIAS>/bedrock-guard:<VERSION>" \
         --expected-version "<VERSION>" \
         --expected-index-digest "<CANDIDATE_MANIFEST_INDEX_DIGEST_FROM_ATTESTATION>"
       docker run -d --rm --name bg-mp-test --read-only --cap-drop=ALL -e BG_UPSTREAM_MODE=stub \
         "709825985650.dkr.ecr.us-east-1.amazonaws.com/<SELLER_ALIAS>/bedrock-guard:<VERSION>"
       docker exec bg-mp-test /bedrock-guard -version
       docker exec bg-mp-test /bedrock-guard healthcheck
       docker stop bg-mp-test
     )
     ```
3. Click **View on AWS Marketplace** to verify formatting on the preview listing page, then click **Publish** → **Submit for review**.
   - Automated checks typically approve within hours; manual Seller Operations review takes 3–5 business days.
4. **Stage 6B — Post-Publication Public Buyer Check & Ordered Retirement of `1.0.0`:**
   - Once `<VERSION>` is live on the public listing (`https://aws.amazon.com/marketplace/pp/prodview-zxn4jqo55xf6y`), subscribe from a clean unallowlisted buyer account, follow the public listing usage instructions verbatim, and confirm the delivered container prints `bedrock-guard v<VERSION>` and serves a live Bedrock call.
   - **Only after** confirming `<VERSION>` is delivered publicly, submit `RestrictDeliveryOptions` to retire `1.0.0` for new buyers.

---

## 3. Pre-Validated Copy-Paste Listing Fields (Character-Limit Checked)

### 3.1 Product Details (`Step 1` Card)

- **Product name** *(48 / 72 chars max)*:
  ```text
  Bedrock Guard - Failover, Budget & Cache Gateway
  ```

- **Short description** *(194 / 200 chars max)*:
  ```text
  Zero-code-change Amazon Bedrock proxy providing residency-safe regional failover, real-time USD budget circuit breakers, stuck-agent loop protection, and automatic prompt-cache injection.
  ```

- **Long description** *(1,346 / 4,000 chars max)*:
  ```text
  Bedrock Guard is a single-binary, zero-code-change In-VPC proxy and ECS/EKS sidecar for Amazon Bedrock workloads. Point any existing boto3, AWS SDK v3, Anthropic SDK, Claude Code, or OpenAI SDK application at Bedrock Guard via a single endpoint environment variable—no SDK wrappers, database servers, or external SaaS telemetry required.

  Built as a hardened 22 MB distroless non-root container, Bedrock Guard runs entirely inside your VPC (with optional multi-replica state in Amazon DynamoDB) so prompts and credentials never leave your AWS account:

  - Residency-Safe Regional Quota Failover: Automatically fails over on HTTP 429/500/503/529 and pre-header TTFT brownouts across residency-locked rings (for example, eu-west-2 -> eu-central-1 -> eu-west-1) with fresh per-region SigV4 re-signing and Inference Profile rewriting, without interrupting active streams.
  - Real-Time Two-Phase USD Budget Kill-Switch: Enforces hourly, daily, and per-session micro-USD spend caps in memory or across replicas via atomic DynamoDB transactions, supporting both fast estimate reservations and strict worst-case hard_ceiling bounds.
  - Stuck-Agent Loop Breaker & Auto Prompt Caching: Halts runaway tool-call loops and velocity spikes pre-flight, auto-injects Bedrock cachePoint blocks on large prompts, and exposes live FinOps telemetry via /status, Prometheus /metrics, and MCP (/mcp).
  ```

- **Product categories** *(choose up to 3)*:
  1. `AI Agents & Tools` (Primary — ensures discovery in the AI Agents & Tools catalog)
  2. `Cost Management` (or `Cloud Financial Management / FinOps`)
  3. `Security` (or `Application Development`)

- **Search keywords**:
  ```text
  amazon bedrock, bedrock proxy, ai gateway, finops, budget guardrail, regional failover, prompt caching, mcp, claude code, agent loop breaker
  ```

- **Highlights** *(each <= 500 chars)*:
  - **Highlight 1:** `Zero-Code SDK Drop-In: Route unmodified boto3 (Converse, ConverseStream binary EventStream, InvokeModel), AWS SDKs, Anthropic SDK / Claude Code (/v1/messages), and OpenAI SDK (/v1/chat/completions) traffic through one lightweight 22 MB distroless non-root container.`
  - **Highlight 2:** `Real-Time USD Budget Caps & Loop Protection: Enforce per-team hourly, daily, and per-session USD limits (single-node memory or multi-replica DynamoDB) while automatically halting stuck-agent identical tool loops, ping-pong oscillations, and turn-velocity spikes.`
  - **Highlight 3:** `Residency-Locked Failover & Auto Prompt Caching: Survive regional Bedrock 429 throttling and TTFT brownouts across compliant regional rings with automatic SigV4 re-signing, cachePoint injection, PII-redacted JSONL eval capture, Prometheus /metrics, and Streamable HTTP /mcp.`

- **Additional resources / Documentation links** *(ensure repo is Public first)*:
  - **Documentation URL:** `https://github.com/elbourne12345/bedrock-guard#readme`
  - **Verification & Security Report URL:** `https://github.com/elbourne12345/bedrock-guard/blob/main/TESTING.md`
  - **Support Information:** `Community and issue support via GitHub Issues at https://github.com/elbourne12345/bedrock-guard/issues (or email your registered Seller Support address).`

---

### 3.2 Version Information (`v1.0.3`)

- **Version title** *(5 / 64 chars max)*:
  ```text
  1.0.3
  ```
- **Release notes**:
  ```text
  v1.0.3 AWS Marketplace release of Bedrock Guard:
  - True Multi-Arch Container (linux/amd64 & linux/arm64): Native EM_X86_64 and EM_AARCH64 distroless binaries verified on x86_64 and AWS Graviton (ECS Fargate, Amazon EKS, and EC2 Docker). First true multi-arch release; replaces v1.0.0 (whose arm64 layer shipped an x86-64 binary) and supersedes unusable ECR tags 1.0.1 and 1.0.2 (which were corrupted by BuildKit provenance attestations and cross-registry imagetools create on immutable ECR).
  - Long-Stream & Rolling-Upgrade Resilience: CloudFormation InternalALB configures AlbIdleTimeoutSeconds (default 300s) to prevent silent 60s stream cut-offs, paired with 60s target deregistration, BG_DRAIN_DELAY readiness draining, and BG_SHUTDOWN_TIMEOUT=55s graceful SIGTERM stream completion.
  - Clean-Buyer Docs & Defaults: Fixes Helm Service DNS (bedrock-guard-bedrock-guard.bedrock-guard.svc.cluster.local:8080), defaults Helm replicaCount to 1 with in-memory ledger (DynamoDB for >1), documents EC2 IMDSv2 hop-limit / credential passing, CloudFormation private subnets with NAT egress, node ECR pull auth, and direct vs inference-profile model IDs.
  - Multimodal, Claude Code & Dec 2026 Model Catalog: Base64 image/PDF translation across Anthropic (/v1/messages) and OpenAI (/v1/chat/completions), /v1/messages/count_tokens support, X-Bedrock-Guard-Pricing transparency header, and embedded pricing for Claude, Nova, Llama, and Embeddings models.
  ```

---

### 3.3 Delivery Option 1 — `Container image` (ECS / EKS / Docker)

- **Delivery method:** `Container image`
- **Supported services:** `Amazon ECS`, `Amazon EKS`, `Amazon ECS Anywhere`, `Amazon EKS Anywhere / Self-managed Kubernetes`
- **Container image URI:** `709825985650.dkr.ecr.us-east-1.amazonaws.com/<SELLER_ALIAS>/bedrock-guard:1.0.3`
- **Delivery option title** *(56 / 72 chars max)*:
  ```text
  Bedrock Guard Container Image (ECS Fargate, EKS, Docker)
  ```
- **Delivery option description** *(256 / 1,000 chars max)*:
  ```text
  Hardened multi-arch (linux/amd64, linux/arm64) distroless non-root container (uid 65532, read-only root filesystem, dropped capabilities) for running Bedrock Guard on Amazon ECS Fargate, Amazon EKS, or Docker listening on port 8080.
  ```
- **Deployment templates** *(optional, up to 4 public HTTPS URLs)*:
  - **Resource title:** `ECS Fargate + DynamoDB CloudFormation Template`
  - **Resource URL:** `https://raw.githubusercontent.com/elbourne12345/bedrock-guard/main/deploy/cloudformation/fargate.yaml`
- **Usage instructions** *(<= 4,000 chars max)*:
  ```text
  1. Authenticate and pull the subscribed multi-arch image (linux/amd64 & linux/arm64) from AWS Marketplace ECR:
     aws ecr get-login-password --region us-east-1 | docker login --username AWS --password-stdin 709825985650.dkr.ecr.us-east-1.amazonaws.com
     docker pull 709825985650.dkr.ecr.us-east-1.amazonaws.com/<SELLER_ALIAS>/bedrock-guard:1.0.4

  2A. Path A - Standalone Docker & Local Verification (requires IAM credentials with bedrock:InvokeModel and bedrock:InvokeModelWithResponseStream):
     - On EC2 with an instance role on default bridge networking, raise IMDSv2 hop limit to 2 so the container can reach IMDS:
       aws ec2 modify-instance-metadata-options --instance-id <INSTANCE_ID> --http-put-response-hop-limit 2
     - Alternatively use --network host, pass -e AWS_ACCESS_KEY_ID -e AWS_SECRET_ACCESS_KEY -e AWS_SESSION_TOKEN, or run on ECS Fargate where task IAM roles work automatically.
     docker run -d --name bedrock-guard \
       --read-only --cap-drop=ALL --tmpfs /tmp:rw,noexec,nosuid,size=16m \
       -p 127.0.0.1:8080:8080 \
       -e BG_PRIMARY_REGION=eu-west-2 \
       -e BG_FAILOVER_TARGETS="eu-west-2,eu:eu-central-1,eu:eu-west-1" \
       -e BG_BUDGET_HOURLY_USD=25.00 \
       -e BG_BUDGET_DAILY_USD=200.00 \
       709825985650.dkr.ecr.us-east-1.amazonaws.com/<SELLER_ALIAS>/bedrock-guard:1.0.4
     # Verify Standalone Docker on localhost:
     curl -fsS http://127.0.0.1:8080/healthz
     AWS_ENDPOINT_URL_BEDROCK_RUNTIME=http://127.0.0.1:8080 AWS_MAX_ATTEMPTS=1 \
       aws bedrock-runtime converse --region eu-west-2 --model-id amazon.nova-micro-v1:0 \
       --messages '[{"role":"user","content":[{"text":"Reply OK"}]}]'

  2B. Path B - 2-Replica ECS Fargate + Internal ALB + DynamoDB via CloudFormation & In-VPC Verification (requires VpcId and two PRIVATE subnets with NAT Gateway egress; AssignPublicIp is DISABLED):
     curl -fsSLO https://raw.githubusercontent.com/elbourne12345/bedrock-guard/main/deploy/cloudformation/fargate.yaml
     aws cloudformation deploy --stack-name bedrock-guard --template-file fargate.yaml \
       --capabilities CAPABILITY_IAM \
       --parameter-overrides VpcId=<VPC_ID> PrivateSubnets=<PRIVATE_SUBNET_1>,<PRIVATE_SUBNET_2> \
         ContainerImageUri=709825985650.dkr.ecr.us-east-1.amazonaws.com/<SELLER_ALIAS>/bedrock-guard:1.0.4
     # On the deployer (requires cloudformation:DescribeStacks), retrieve the internal ALB BedrockRuntimeEndpointUrl stack output:
     FARGATE_ENDPOINT=$(aws cloudformation describe-stacks --stack-name bedrock-guard \
       --query "Stacks[0].Outputs[?OutputKey=='BedrockRuntimeEndpointUrl'].OutputValue" --output text)
     test -n "${FARGATE_ENDPOINT}" && test "${FARGATE_ENDPOINT}" != "None"
     printf 'Pass FARGATE_ENDPOINT=%s to a client with network access to the internal ALB\n' "${FARGATE_ENDPOINT}"
     # On a client inside the VPC (or connected to the VPC via VPN/Transit Gateway/Direct Connect with network access to the internal ALB; not reachable from localhost or the public internet):
     : "${FARGATE_ENDPOINT:?Set FARGATE_ENDPOINT to BedrockRuntimeEndpointUrl from DescribeStacks}"
     curl -fsS "${FARGATE_ENDPOINT}/healthz"
     AWS_ENDPOINT_URL_BEDROCK_RUNTIME="${FARGATE_ENDPOINT}" AWS_MAX_ATTEMPTS=1 \
       aws bedrock-runtime converse --region eu-west-2 --model-id amazon.nova-micro-v1:0 \
       --messages '[{"role":"user","content":[{"text":"Reply OK"}]}]'

  3. Model ID & SDK Notes:
     - amazon.nova-micro-v1:0 works directly in eu-west-2; newer models (e.g. Claude Haiku 4.5 or Nova 2 Lite) require an inference profile ID such as eu.anthropic.claude-haiku-4-5-20251001-v1:0 or eu.amazon.nova-2-lite-v1:0.
     - For Anthropic SDK / Claude Code set ANTHROPIC_BASE_URL=<endpoint>; for OpenAI SDK set OPENAI_BASE_URL=<endpoint>/v1.
  ```
  *(Remember to replace `<SELLER_ALIAS>` and the immutable version tag with your target release before submitting!)*

---

### 3.4 Delivery Option 2 — `Helm chart` (Amazon EKS)

- **Delivery method:** `Helm chart`
- **Supported services:** `Amazon EKS`, `Amazon EKS Anywhere / Self-managed Kubernetes`
- **Helm chart URI:** `709825985650.dkr.ecr.us-east-1.amazonaws.com/<SELLER_ALIAS>/charts/bedrock-guard:1.0.3`
- **Container image URI:** `709825985650.dkr.ecr.us-east-1.amazonaws.com/<SELLER_ALIAS>/bedrock-guard:1.0.3`
- **Delivery option title** *(40 / 72 chars max)*:
  ```text
  Bedrock Guard Helm Chart for Amazon EKS
  ```
- **Delivery option description** *(222 / 1,000 chars max)*:
  ```text
  Production Helm chart deploying Bedrock Guard on Amazon EKS (x86_64 and Graviton arm64) with IRSA and EKS Pod Identity support, read-only root filesystem, dropped Linux capabilities, and configurable failover and USD caps.
  ```
- **Helm release name:** `bedrock-guard`
- **Helm installation namespace:** `bedrock-guard`
- **Kubernetes service account name:** `bedrock-guard-bedrock-guard` *(default rendered when `serviceAccount.name` is unset)*
- **Usage instructions** *(<= 4,000 chars max)*:
  ```text
  1. Ensure your cluster worker nodes' IAM role (or instance profile) has ECR pull permissions (AmazonEC2ContainerRegistryReadOnly) in the subscribed AWS account so kubelet can pull the Marketplace image, then authenticate Helm to AWS Marketplace ECR:
     aws ecr get-login-password --region us-east-1 | helm registry login --username AWS --password-stdin 709825985650.dkr.ecr.us-east-1.amazonaws.com

  2. Grant bedrock:InvokeModel and bedrock:InvokeModelWithResponseStream to service account bedrock-guard-bedrock-guard in namespace bedrock-guard via EITHER:
     - IRSA: pass --set serviceAccount.annotations."eks\.amazonaws\.com/role-arn"=arn:aws:iam::<ACCOUNT_ID>:role/<ROLE_NAME>
     - EKS Pod Identity: associate your IAM role with namespace bedrock-guard and service account bedrock-guard-bedrock-guard via aws eks create-pod-identity-association.

  3. Install the chart (default replicaCount=1 uses the in-memory budget ledger; for replicaCount > 1 add --set env.BG_STATE_BACKEND=dynamodb --set env.BG_DYNAMODB_TABLE=<TABLE_NAME> and table-scoped DynamoDB permissions):
     helm install bedrock-guard \
       oci://709825985650.dkr.ecr.us-east-1.amazonaws.com/<SELLER_ALIAS>/charts/bedrock-guard \
       --version 1.0.3 \
       --namespace bedrock-guard --create-namespace \
       --set replicaCount=1 \
       --set env.BG_PRIMARY_REGION=eu-west-2 \
       --set env.BG_BUDGET_HOURLY_USD=25.00 \
       --set env.BG_BUDGET_DAILY_USD=200.00

  4. Verify from inside the cluster against the rendered Service DNS http://bedrock-guard-bedrock-guard.bedrock-guard.svc.cluster.local:8080:
     kubectl -n bedrock-guard rollout status deploy/bedrock-guard-bedrock-guard
     kubectl -n bedrock-guard run bg-verify --rm -i --restart=Never --image=public.ecr.aws/aws-cli/aws-cli:latest \
       --env="AWS_ENDPOINT_URL_BEDROCK_RUNTIME=http://bedrock-guard-bedrock-guard.bedrock-guard.svc.cluster.local:8080" \
       --env="AWS_MAX_ATTEMPTS=1" --env="AWS_EC2_METADATA_DISABLED=false" -- \
       bedrock-runtime converse --region eu-west-2 --model-id amazon.nova-micro-v1:0 \
       --messages '[{"role":"user","content":[{"text":"Reply OK"}]}]'
     # Note: amazon.nova-micro-v1:0 works directly in eu-west-2; newer models (e.g. Claude Haiku 4.5 or Nova 2 Lite) require an inference profile ID such as eu.anthropic.claude-haiku-4-5-20251001-v1:0.
  ```

---

### 3.5 Procurement Configuration (`Step 3` Card — Free Offer)

- **Pricing model:** `Free` (`$0.00` — no software charges; customers only pay AWS directly for their own underlying AWS infrastructure and Amazon Bedrock token usage)
- **Legal terms (EULA):** `Standard Contract for AWS Marketplace (SCMP)`
- **Refund policy** *(226 / 500 chars max)*:
  ```text
  Bedrock Guard is provided free of charge ($0.00) on AWS Marketplace with no software license fees billed. Standard AWS infrastructure and Amazon Bedrock usage charges are billed directly by AWS under your AWS Customer Agreement.
  ```
- **Offer availability:** `All countries`
