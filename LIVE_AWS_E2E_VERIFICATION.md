# Live AWS End-to-End Verification & Teardown Runbook (`beaconmind/bedrock-guard:1.0.0`)

This runbook specifies an opt-in, cost-bounded (**~$0.25 without managed EKS, or ~$0.70 with managed EKS**), zero-orphan live AWS acceptance test for the published AWS Marketplace container (`709825985650.dkr.ecr.us-east-1.amazonaws.com/beaconmind/bedrock-guard:1.0.0`) and OCI Helm chart (`oci://709825985650.dkr.ecr.us-east-1.amazonaws.com/beaconmind/charts/bedrock-guard:1.0.0`).

> **Cost & CI Safety Gate:** None of the paid AWS commands in this runbook execute automatically in CI. The companion acceptance verifier [`scripts/verify-live-endpoint.py`](scripts/verify-live-endpoint.py) refuses to make any live inference request unless `--confirm-live-aws` is passed **and** the target proxy's live `/status` reports an active hourly budget cap `<= $0.50` (`--max-allowed-hourly-budget-usd`).

---

## 1. What This Proves Beyond Offline CI & Local Development Tests

During core development (see [`TESTING.md`](TESTING.md)), a 16-scenario live AWS Bedrock + DynamoDB matrix passed from local proxy processes. This runbook verifies the **subscribed AWS Marketplace artifacts inside real AWS orchestration**:

1. **Unmodified CloudFormation ECS Fargate + Shared DynamoDB (`deploy/cloudformation/fargate.yaml`):** 2 replicas (`DesiredCount=2`) with `ReadonlyRootFilesystem: true`, `/tmp` ephemeral WAL mount, `InternalALB`, and `PAY_PER_REQUEST` DynamoDB ledger.
2. **Real Amazon Bedrock Traffic Across All Wire Protocols:** `boto3` (`Converse`, binary `ConverseStream`, `InvokeModel`, and `toolUse` → `toolResult`), **Claude Code** / Anthropic SDK (`/v1/messages` SSE), OpenAI SDK (`/v1/chat/completions` SSE & `/v1/models`), and Streamable HTTP `/mcp`.
3. **Real Prompt-Cache (`cachePoint`) Savings on Bedrock:** Auto-injecting `cachePoint` on a `> 4,096`-character system prompt (`X-Bedrock-Guard-Cache-Injected: 1`) and observing real upstream Bedrock `cacheWriteInputTokens` on Call 1 followed by `cacheReadInputTokens > 1024` on Call 2.
4. **Regional Throttling (`429`) Failover & Circuit Breaking:** Intercepting an upstream `429 ThrottlingException` on the primary target, rewriting the model to `eu.*`, re-signing SigV4 for `eu-central-1`, succeeding on real AWS `eu-central-1`, and skipping the cooled-down primary in `0ms` on the subsequent call.
5. **Pre-Flight Loop Breaker & Multi-Replica Shared DynamoDB USD Cap:** Halting runaway `A → A → A → A` and `A ↔ B` tool loops at `$0.00` spend impact, then proving 2 Fargate replicas behind the ALB enforce a single shared `$0.05` hourly cap in DynamoDB (not `$0.05` per task).
6. **Native `linux/arm64` (AWS Graviton) Execution:** Running the subscribed `arm64` Marketplace image both directly on a Graviton `t4g.small` (`aarch64`) host and via `CpuArchitecture=ARM64` on ECS Fargate.
7. **Real Kubernetes / EKS Helm Chart Install (`deploy/helm/bedrock-guard`):** Installing the Marketplace OCI Helm chart with `replicaCount=2`, `env.BG_STATE_BACKEND=dynamodb`, and `env.BG_DYNAMODB_TABLE=<table-name>` and routing in-cluster traffic to `http://bedrock-guard-bedrock-guard.bedrock-guard.svc.cluster.local:8080`.

---

## 2. Dedicated Ephemeral Test IAM Policy (Separate Key Recommended)

**Create a separate disposable IAM user or role (`bg-e2e-runner`) for this test rather than expanding your permanent Marketplace publishing key**, then delete `bg-e2e-runner` at the end of Section 6:

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Sid": "CloudFormationEcsAlbLogsSsm",
      "Effect": "Allow",
      "Action": [
        "cloudformation:*",
        "ecs:*",
        "elasticloadbalancing:*",
        "logs:*",
        "ssm:SendCommand",
        "ssm:GetCommandInvocation",
        "ssm:DescribeInstanceInformation"
      ],
      "Resource": "*"
    },
    {
      "Sid": "EphemeralVpcAndGravitonRunner",
      "Effect": "Allow",
      "Action": ["ec2:*"],
      "Resource": "*"
    },
    {
      "Sid": "MarketplaceEcrPull",
      "Effect": "Allow",
      "Action": [
        "ecr:GetAuthorizationToken",
        "ecr:BatchCheckLayerAvailability",
        "ecr:GetDownloadUrlForLayer",
        "ecr:BatchGetImage"
      ],
      "Resource": "*"
    },
    {
      "Sid": "BedrockMultiRegionInference",
      "Effect": "Allow",
      "Action": [
        "bedrock:InvokeModel",
        "bedrock:InvokeModelWithResponseStream",
        "bedrock:ListFoundationModels",
        "bedrock:ListInferenceProfiles"
      ],
      "Resource": "*"
    },
    {
      "Sid": "DynamoDbLedgerLifecycleAndAudit",
      "Effect": "Allow",
      "Action": [
        "dynamodb:CreateTable",
        "dynamodb:DeleteTable",
        "dynamodb:DescribeTable",
        "dynamodb:UpdateTimeToLive",
        "dynamodb:DescribeTimeToLive",
        "dynamodb:TagResource",
        "dynamodb:GetItem",
        "dynamodb:PutItem",
        "dynamodb:UpdateItem",
        "dynamodb:ConditionCheckItem",
        "dynamodb:Scan"
      ],
      "Resource": "arn:aws:dynamodb:*:*:table/*bedrock-guard*"
    },
    {
      "Sid": "ScopedStackAndRunnerIamRoles",
      "Effect": "Allow",
      "Action": [
        "iam:CreateRole",
        "iam:DeleteRole",
        "iam:GetRole",
        "iam:PassRole",
        "iam:AttachRolePolicy",
        "iam:DetachRolePolicy",
        "iam:PutRolePolicy",
        "iam:DeleteRolePolicy",
        "iam:GetRolePolicy",
        "iam:ListRolePolicies",
        "iam:ListAttachedRolePolicies",
        "iam:CreateInstanceProfile",
        "iam:DeleteInstanceProfile",
        "iam:AddRoleToInstanceProfile",
        "iam:RemoveRoleFromInstanceProfile",
        "iam:CreateOpenIDConnectProvider",
        "iam:DeleteOpenIDConnectProvider"
      ],
      "Resource": "*"
    }
  ]
}
```
*(Name the CloudFormation stack `bedrock-guard-e2e` so the auto-named DynamoDB table matches `arn:aws:dynamodb:*:*:table/*bedrock-guard*`. If running Tier B managed EKS in Phase 7, also include `eks:*`.)*

---

## 3. Account & VPC Pre-Flight Checks (Phase 0)

1. **Free ($0.00) AWS Marketplace Subscription:** Confirm the test AWS account is subscribed to **Bedrock Guard** on AWS Marketplace so `ecs-tasks.amazonaws.com` and EC2 can pull `709825985650.dkr.ecr.us-east-1.amazonaws.com/beaconmind/bedrock-guard:1.0.0`.
2. **Bedrock EU Model Access (`eu-west-2`, `eu-central-1`, `eu-west-1`):** Confirm model access is enabled in the EU regions for `anthropic.claude-3-5-haiku-20241022-v1:0` (or `anthropic.claude-sonnet-4-20250514-v1:0`) and `amazon.nova-lite-v1:0`.
3. **Private Subnets + VPC CIDR:**
   - Because [`deploy/cloudformation/fargate.yaml`](deploy/cloudformation/fargate.yaml) deploys an `internal` ALB and Fargate tasks with `AssignPublicIp: DISABLED`, the two `PrivateSubnets` passed to CloudFormation **must route `0.0.0.0/0` via a NAT Gateway** so tasks can pull from AWS Marketplace ECR (`us-east-1`) and reach Bedrock/DynamoDB/CloudWatch Logs. (If testing in an account without private NAT subnets, create a temporary scratch VPC `10.42.0.0/16` with 1 public subnet + 1 NAT Gateway + 2 private subnets `10.42.1.0/24` and `10.42.2.0/24`.)
   - Always pass `AllowedCallerCidr="$VPC_CIDR"` matching the actual VPC CIDR so the in-VPC test runner can reach port `8080`.
4. **Launch Ephemeral In-VPC Graviton `t4g.small` (`arm64`) Test Runner (SSM, Zero SSH Port 22):**
   - Launch a single Amazon Linux 2023 `arm64` (`t4g.small`) instance inside `$PRIV_SUBNET_A` with an IAM instance profile granting `AmazonSSMManagedInstanceCore`, Marketplace ECR pull, `bedrock:InvokeModel*`, and read/scan on `*bedrock-guard*` DynamoDB tables.
   - Set `--metadata-options HttpTokens=required,HttpPutResponseHopLimit=2` so rootless containers (`uid 65532`) running inside Docker/Kubernetes on the runner can use the instance's IMDSv2 role credentials.
   - Install `docker`, `python3-pip`, `boto3`, and clone this repository onto the runner via `aws ssm send-command`.

---

## 4. Step-by-Step Execution Matrix (Phases 1–7)

### Phase 1 — Deploy Unmodified CloudFormation ECS Fargate + DynamoDB (`DesiredCount=2`)

Deploy stack `bedrock-guard-e2e` in `eu-west-2` with a **$0.05 hourly cap** (`HourlyBudgetUsd=0.05`):

```bash
aws cloudformation deploy \
  --region eu-west-2 \
  --stack-name bedrock-guard-e2e \
  --template-file deploy/cloudformation/fargate.yaml \
  --capabilities CAPABILITY_IAM \
  --parameter-overrides \
    VpcId="$VPC_ID" \
    PrivateSubnets="$PRIV_SUBNET_A,$PRIV_SUBNET_B" \
    AllowedCallerCidr="$VPC_CIDR" \
    ContainerImageUri="709825985650.dkr.ecr.us-east-1.amazonaws.com/beaconmind/bedrock-guard:1.0.0" \
    PrimaryRegion="eu-west-2" \
    FailoverTargets="eu-west-2,eu:eu-central-1,eu:eu-west-1" \
    HourlyBudgetUsd="0.05" \
    DailyBudgetUsd="0.25" \
    DesiredCount=2 \
    CpuArchitecture="X86_64"
```

Capture stack outputs and both Fargate task private endpoints (so the verifier aggregates process-local Prometheus counters across both replicas and proves both tasks participate):

```bash
ALB_ENDPOINT=$(aws cloudformation describe-stacks --region eu-west-2 --stack-name bedrock-guard-e2e \
  --query "Stacks[0].Outputs[?OutputKey=='BedrockRuntimeEndpointUrl'].OutputValue" --output text)
LEDGER_TABLE=$(aws cloudformation describe-stacks --region eu-west-2 --stack-name bedrock-guard-e2e \
  --query "Stacks[0].Outputs[?OutputKey=='LedgerTableName'].OutputValue" --output text)
ECS_CLUSTER=$(aws cloudformation describe-stack-resources --region eu-west-2 --stack-name bedrock-guard-e2e \
  --logical-resource-id ECSCluster --query "StackResources[0].PhysicalResourceId" --output text)
TASK_ARNS=$(aws ecs list-tasks --region eu-west-2 --cluster "$ECS_CLUSTER" --desired-status RUNNING \
  --query "taskArns" --output text)
REPLICA_URLS=$(aws ecs describe-tasks --region eu-west-2 --cluster "$ECS_CLUSTER" --tasks $TASK_ARNS \
  --query "tasks[].attachments[].details[?name=='privateIPv4Address'].value" --output text \
  | tr '\t\n' '  ' | xargs -n1 | sed 's|^|http://|; s|$|:8080|' | paste -sd, -)
```

---

### Phases 2, 3 & 5 — Run Automated Live Endpoint Verifier (`boto3`, Claude Code/Anthropic SSE, OpenAI SSE, Prompt Caching, Loop Breaker & Multi-Replica DynamoDB Cap)

On the in-VPC runner, execute [`scripts/verify-live-endpoint.py`](scripts/verify-live-endpoint.py) against `$ALB_ENDPOINT` and `$REPLICA_URLS` (keep the ephemeral `bedrock-guard-e2e` stack isolated from unrelated client traffic during the run so process-wide request and loop/cache counters reflect only the verifier's traffic):

```bash
python3 scripts/verify-live-endpoint.py \
  --confirm-live-aws \
  --endpoint "$ALB_ENDPOINT" \
  --expected-replicas 2 \
  --replica-endpoints "$REPLICA_URLS" \
  --region eu-west-2 \
  --expect-backend dynamodb \
  --dynamodb-table "$LEDGER_TABLE" \
  --max-allowed-hourly-budget-usd 0.05 \
  --model "eu.amazon.nova-lite-v1:0" \
  --cache-model "eu.anthropic.claude-3-5-haiku-20241022-v1:0" \
  --verify-prompt-cache \
  --trip-budget-cap
```

*(Optional Claude Code CLI smoke check **before** `--trip-budget-cap` exhausts the $0.05 hourly window:)*

```bash
ANTHROPIC_BASE_URL="$ALB_ENDPOINT" ANTHROPIC_API_KEY="sigv4-via-proxy" \
  claude -p "Reply with the single word PONG and do not call tools." \
  --model "eu.anthropic.claude-3-5-haiku-20241022-v1:0"
```

What `verify-live-endpoint.py` asserts automatically:
1. `/healthz` (`200`), `/status` (strictly finite `0 < hourlyLimitUsd <= 0.05` with exact integer micro-USD agreement on `default` scope across the ALB and every replica, reporting `backend=unknown` until DynamoDB is independently audited if `/status` omits `stateBackend`), `/metrics`, and JSON-RPC `/mcp` (`get_budget_status`).
2. `boto3` `converse()`, binary `converse_stream()`, and 2-turn forced `toolUse` → `toolResult` round-trip, verifying effective response header `X-Bedrock-Guard-Scope: default`.
3. Anthropic `/v1/messages` streaming SSE state machine (`message_start` → `content_block_delta` → `message_stop`) and OpenAI `/v1/models` + `/v1/chat/completions` streaming SSE (`[DONE]`), verifying `X-Bedrock-Guard-Scope: default`.
4. Automatic `cachePoint` injection (`X-Bedrock-Guard-Cache-Injected: 1`, cluster-summed `bedrock_guard_cache_points_injected_total` delta `>= 2` across `--replica-endpoints`) on a `> 6,000`-character system prompt with real upstream Bedrock `cacheReadInputTokens > 0` on Call 2 and cluster-summed `bedrock_guard_cache_saved_usd_total` increase.
5. Stuck-agent loop breaker (`429` with `X-Bedrock-Guard-Block-Reason: loop_breaker` and cluster-summed `bedrock_guard_loop_trips_total` increment on 4x identical `toolUse` at `$0.00` upstream spend impact while a healthy sibling session succeeds with `200`).
6. Multi-replica participation & DynamoDB shared budget circuit breaker: verifies `bedrock_guard_requests_total` increased on **both** Fargate tasks **before** sending direct post-cap probes, then confirms `429` (`X-Bedrock-Guard-Block-Reason: budget_exceeded`) across the ALB and directly on **each** replica endpoint, performs a consistent `dynamodb:GetItem` on the exact current `default|h|<UTC-hour>` (and `default|d|<UTC-day>`) row verifying `spent_micros <= 50000`, `spent_micros + next_reservation_micros > 50000`, `rev >= 2`, and valid future `ttl`, and runs a **paginated** `dynamodb:Scan` verifying `op#<id>` deduplication records and their 48-hour TTLs.

---

### Phase 4 — Deterministic `429` Throttling Failover Into Live Cross-Region Bedrock (`eu-central-1`)

On the in-VPC runner, prove `429` failover + `eu.*` profile rewrite + per-region SigV4 re-signing + `0ms` circuit-breaker cooldown against real AWS `eu-central-1`:

1. Start a local `429 ThrottlingException` primary responder on port `19090`:
   ```bash
   python3 -c '
   from http.server import BaseHTTPRequestHandler, HTTPServer
   class H(BaseHTTPRequestHandler):
       def do_POST(self):
           body = b"{\"message\":\"Too many requests, please wait before trying again.\"}"
           self.send_response(429)
           self.send_header("Content-Type", "application/json")
           self.send_header("x-amzn-errortype", "ThrottlingException")
           self.send_header("Content-Length", str(len(body)))
           self.end_headers()
           self.wfile.write(body)
   HTTPServer(("127.0.0.1", 19090), H).serve_forever()
   ' &
   FAULT_PID=$!
   ```
2. Write `/tmp/failover-test.yaml` setting `eu-west-2` `endpoint_url: "http://127.0.0.1:19090"` as Target 1 and **real AWS Bedrock `eu-central-1`** (`model_rewrite: "prefix:eu"`) as Target 2 (`hourly_usd: 0.05`), and start `beaconmind/bedrock-guard:1.0.0` on `--network host`.
3. Send two consecutive `boto3.client("bedrock-runtime", region_name="eu-west-2", endpoint_url="http://127.0.0.1:18081").converse(modelId="anthropic.claude-3-5-haiku-20241022-v1:0", ...)` calls:
   - **Call 1 Assert:** `HTTP 200`, response header `x-bedrock-guard-region == "eu-central-1"`, `x-bedrock-guard-failover == "true"`, and `/status` `failovers >= 1` (`bedrock_guard_failovers_total >= 1`).
   - **Call 2 Assert:** `HTTP 200`, `x-bedrock-guard-region == "eu-central-1"`, and `/metrics` `bedrock_guard_circuit_open{ring="default",region="eu-west-2"} == 1` (throttled primary bypassed in `0ms`).
4. Stop container and `kill $FAULT_PID`.

---

### Phase 6 — Native `linux/arm64` (AWS Graviton) Verification (EC2 + Fargate `ARM64`)

> **Important Release Status Note (`beaconmind/bedrock-guard:1.0.0` is `X86_64`-only):** The initial AWS Marketplace `:1.0.0` image packaged an `x86_64` binary inside its `linux/arm64` manifest (`exec format error` on Graviton; fixed in [`Dockerfile`](Dockerfile) at `9eddead`). **Do not run `:1.0.0` on Graviton or `CpuArchitecture=ARM64`.** Until Marketplace version `1.0.1+` is published and its `linux/arm64` digest is verified (`ELF e_machine == 183`), set `ARM64_IMAGE_URI` below to either the republished Marketplace `1.0.1+` URI or an ephemeral multi-arch image built from current `HEAD` (`docker buildx build --platform linux/amd64,linux/arm64 -t "$ARM64_IMAGE_URI" --push .`).

1. **Direct Graviton `aarch64` Container Verification on the `t4g.small` Runner:**
   ```bash
   uname -m   # Must print: aarch64
   # Authenticate to the registry hosting $ARM64_IMAGE_URI (Marketplace ECR for 1.0.1+, or private ECR)
   docker pull "$ARM64_IMAGE_URI"
   docker image inspect "$ARM64_IMAGE_URI" \
     --format '{{.Os}}/{{.Architecture}}'   # Must print: linux/arm64

   # Confirm the packaged /bedrock-guard binary is genuine AArch64 (ELF e_machine == 183)
   CID=$(docker create "$ARM64_IMAGE_URI")
   docker cp "$CID:/bedrock-guard" /tmp/bg-arm64-bin && docker rm -f "$CID"
   python3 -c 'import struct; b=open("/tmp/bg-arm64-bin","rb").read(20); assert struct.unpack("<H", b[18:20])[0] == 183'

   docker run -d --rm --name bg-arm64 \
     --read-only --tmpfs /tmp:rw,noexec,nosuid,size=16m --cap-drop=ALL \
     -p 127.0.0.1:18082:8080 \
     -e BG_PRIMARY_REGION=eu-west-2 \
     -e BG_FAILOVER_TARGETS="eu-west-2,eu:eu-central-1" \
     -e BG_BUDGET_HOURLY_USD=0.05 \
     "$ARM64_IMAGE_URI"

   docker exec bg-arm64 /bedrock-guard healthcheck
   python3 scripts/verify-live-endpoint.py \
     --confirm-live-aws \
     --endpoint http://127.0.0.1:18082 \
     --region eu-west-2 \
     --expect-backend memory \
     --max-allowed-hourly-budget-usd 0.05 \
     --model "eu.amazon.nova-lite-v1:0"
   docker stop bg-arm64
   ```
2. **CloudFormation Graviton Fargate Rollout (`CpuArchitecture=ARM64`):**
   - Re-run `aws cloudformation deploy` from Phase 1 with `CpuArchitecture="ARM64"`, `ContainerImageUri="$ARM64_IMAGE_URI"`, and `HourlyBudgetUsd="0.10"`, wait for ECS service steady state (`2/2` healthy `ARM64` Fargate tasks), and confirm `curl -fsS "$ALB_ENDPOINT/healthz"` returns `200`.

---

### Phase 7 — Real Kubernetes / EKS Helm Chart Install (`deploy/helm/bedrock-guard`)

- **Tier A — Fast In-VPC Kubernetes (`k3s`) + Marketplace OCI Helm Chart (+3 mins, $0.00 extra):**
  ```bash
  curl -sfL https://get.k3s.io | sh -
  export KUBECONFIG=/etc/rancher/k3s/k3s.yaml

  kubectl create namespace bedrock-guard
  kubectl create secret docker-registry aws-mp-ecr \
    --namespace bedrock-guard \
    --docker-server=709825985650.dkr.ecr.us-east-1.amazonaws.com \
    --docker-username=AWS \
    --docker-password="$(aws ecr get-login-password --region us-east-1)"
  kubectl patch serviceaccount default -n bedrock-guard -p '{"imagePullSecrets":[{"name":"aws-mp-ecr"}]}' || true

  aws ecr get-login-password --region us-east-1 \
    | helm registry login --username AWS --password-stdin 709825985650.dkr.ecr.us-east-1.amazonaws.com

  helm install bedrock-guard \
    oci://709825985650.dkr.ecr.us-east-1.amazonaws.com/beaconmind/charts/bedrock-guard \
    --version 1.0.0 \
    --namespace bedrock-guard \
    --set replicaCount=2 \
    --set env.BG_STATE_BACKEND=dynamodb \
    --set env.BG_DYNAMODB_TABLE="$LEDGER_TABLE" \
    --set env.BG_BUDGET_HOURLY_USD="0.15"
  ```
  *(Note: On native **Amazon EKS** — **Tier B**, `eksctl create cluster --name bg-e2e-eks --region eu-west-2 --with-oidc --node-type t4g.medium --nodes 2` — kubelet authenticates to `709825985650.dkr.ecr.us-east-1.amazonaws.com` automatically without an `imagePullSecret`, and `--set serviceAccount.annotations."eks\.amazonaws\.com/role-arn"="$IRSA_ROLE_ARN"` binds least-privilege Bedrock + DynamoDB permissions via IRSA.)*

  Verify in-cluster Service DNS (`http://bedrock-guard-bedrock-guard.bedrock-guard.svc.cluster.local:8080/status`) returns `stateBackend: "dynamodb"` with `2/2` pods `Ready`.

---

## 5. Expected Cost Breakdown

| Resource | Duration / Volume | Estimated Cost (USD) |
| :--- | :--- | :--- |
| ECS Fargate (`2 x 0.25 vCPU, 0.5 GB`, `X86_64` + `ARM64` rollout) | ~45 minutes | ~$0.02 |
| Internal Application Load Balancer | ~45 minutes | ~$0.02 |
| Temporary NAT Gateway (if scratch VPC created) | ~45 minutes | ~$0.05 |
| Ephemeral `t4g.small` Graviton `arm64` Runner | ~45 minutes | ~$0.02 |
| DynamoDB `PAY_PER_REQUEST` Ledger Table | < 500 operations | < $0.01 |
| Amazon Bedrock Token Spend (bounded by `HourlyBudgetUsd <= 0.15`) | ~35–50 short requests | ~$0.10 – $0.15 |
| *(Optional Tier B)* Managed Amazon EKS Cluster (`2 x t4g.medium` + Control Plane) | ~35 minutes | ~$0.15 – $0.30 |
| **Total End-to-End Run Cost** | **Full Suite + Teardown** | **~$0.25 – $0.60** |

---

## 6. Deterministic Teardown & Zero-Orphan Audit (Phase 8)

Execute teardown in reverse dependency order so zero billable resources remain:

```bash
# 1. (If Tier B EKS was created) Delete EKS cluster & nodegroups first
# eksctl delete cluster --name bg-e2e-eks --region eu-west-2 --wait

# 2. Terminate the ephemeral Graviton runner
aws ec2 terminate-instances --region eu-west-2 --instance-ids "$RUNNER_INSTANCE_ID"
aws ec2 wait instance-terminated --region eu-west-2 --instance-ids "$RUNNER_INSTANCE_ID"

# 3. Delete the CloudFormation stack (ECS Service/Cluster, ALB, TargetGroup, SG, Roles, LogGroup, DynamoDB Table)
aws cloudformation delete-stack --region eu-west-2 --stack-name bedrock-guard-e2e
aws cloudformation wait stack-delete-complete --region eu-west-2 --stack-name bedrock-guard-e2e

# 4. (If a scratch VPC + NAT Gateway was created) Delete NAT Gateway, wait for 'deleted', release EIP, delete VPC
# aws ec2 delete-nat-gateway --region eu-west-2 --nat-gateway-id "$NAT_GW_ID"
# aws ec2 release-address --region eu-west-2 --allocation-id "$EIP_ALLOC_ID"

# 5. Mandatory Zero-Orphan Audit (every query below must return empty / [])
aws cloudformation list-stacks --region eu-west-2 \
  --stack-status-filter CREATE_COMPLETE UPDATE_COMPLETE DELETE_FAILED \
  --query "StackSummaries[?contains(StackName, 'bedrock-guard') || contains(StackName, 'bg-e2e')]"
aws elbv2 describe-load-balancers --region eu-west-2 \
  --query "LoadBalancers[?contains(LoadBalancerName, 'bedroc')]"
aws ec2 describe-nat-gateways --region eu-west-2 \
  --filter "Name=state,Values=pending,available" \
  --query "NatGateways[?VpcId=='$VPC_ID']"
aws ec2 describe-addresses --region eu-west-2 \
  --query "Addresses[?AssociationId==null]"
aws dynamodb list-tables --region eu-west-2 \
  --query "TableNames[?contains(@, 'bedrock-guard')]"
```

Finally, delete the temporary `bg-e2e-runner` IAM access key and IAM user/role.
