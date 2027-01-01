#!/usr/bin/env python3
"""
verify-marketplace-listing.py

Audits AWS_MARKETPLACE_DEPLOYMENT.md, validates generated AWS Marketplace Catalog
StartChangeSet payloads, and (optionally) inspects the live AWS Marketplace Catalog
container product entity (e.g. prod-cf5t4jswonwty) against TEST_PLAN.md Sections 2 & 9:
  1. Verifies zero "placeholder" text in runbook listing copy and generated payloads,
     and flags any non-Restricted live delivery options containing "placeholder".
  2. Verifies all public documentation, testing, issues, and CloudFormation raw URLs
     return HTTP 200.
  3. Verifies copy-paste usage instructions exist and are separated across all 3 buyer
     paths:
       - Standalone Docker (http://127.0.0.1:8080),
       - CloudFormation ECS Fargate + Internal ALB (retrieve BedrockRuntimeEndpointUrl
         with cloudformation:DescribeStacks on the deployer, pass it to a client with
         network access to the internal ALB, and enforce a non-empty FARGATE_ENDPOINT
         with no localhost fallback), and
       - Helm on Amazon EKS (exact Service DNS
         http://bedrock-guard-bedrock-guard.bedrock-guard.svc.cluster.local:8080).
  4. Emits safe StartChangeSet JSON payloads:
       - standalone draft-only cleanup (--draft-cleanup-only /
         restrictDraftPlaceholderOnlyChangeSet) with zero AddDeliveryOptions so an
         already-public version such as 1.0.3 is never resubmitted, and
       - new immutable release publication (default --target-version 1.0.4, rejecting
         already-used/published immutable tags 1.0.0..1.0.3).
"""

from __future__ import annotations

import argparse
import json
import pathlib
import re
import sys
import urllib.error
import urllib.request


EXPECTED_HELM_DNS = "http://bedrock-guard-bedrock-guard.bedrock-guard.svc.cluster.local:8080"
STALE_HELM_DNS = "http://bedrock-guard.bedrock-guard.svc.cluster.local:8080"
MAX_USAGE_INSTRUCTIONS_CHARS = 4000

# Immutable Marketplace ECR tags already published or burned (1.0.0 retired, 1.0.1/1.0.2 burned, 1.0.3 public).
ALREADY_USED_MARKETPLACE_VERSIONS = frozenset({"1.0.0", "1.0.1", "1.0.2", "1.0.3"})
SEMVER_RE = re.compile(r"^[0-9]+\.[0-9]+\.[0-9]+$")

REQUIRED_LISTING_URLS = [
    "https://github.com/elbourne12345/bedrock-guard#readme",
    "https://github.com/elbourne12345/bedrock-guard/blob/main/TESTING.md",
    "https://github.com/elbourne12345/bedrock-guard/issues",
    "https://raw.githubusercontent.com/elbourne12345/bedrock-guard/main/deploy/cloudformation/fargate.yaml",
]


def check_url_resolves(url: str, timeout: float = 15.0) -> tuple[bool, int, str]:
    clean_url = url.split("#", 1)[0].strip()
    if not (clean_url.startswith("https://") or clean_url.startswith("http://")):
        return False, 0, f"non-HTTP(S) URL scheme in {clean_url!r}"
    req = urllib.request.Request(
        clean_url,
        headers={"User-Agent": "bedrock-guard-listing-qa/1.0.4"},
        method="GET",
    )
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            code = resp.getcode()
            body_head = resp.read(256)
            return (200 <= code < 300 and len(body_head) > 0), code, "OK"
    except urllib.error.HTTPError as exc:
        return False, exc.code, str(exc)
    except Exception as exc:  # noqa: BLE001
        return False, 0, str(exc)


def audit_container_usage_separation(label: str, usage: str) -> list[str]:
    """
    Verifies that container usage instructions clearly separate Docker (2A) and
    CloudFormation ECS Fargate (2B) verification:
      - Docker section verifies http://127.0.0.1:8080.
      - Fargate section deploys fargate.yaml, retrieves BedrockRuntimeEndpointUrl via
        aws cloudformation describe-stacks (noting cloudformation:DescribeStacks),
        hands FARGATE_ENDPOINT to an in-VPC / internal-ALB-reachable client, enforces a
        non-empty FARGATE_ENDPOINT check, and never falls back to or points at 127.0.0.1.
    """
    errors: list[str] = []
    idx_2a = usage.find("2A.")
    idx_2b = usage.find("2B.")
    idx_3 = usage.find("\n3.")
    if idx_3 < 0:
        idx_3 = usage.find("\n   3.")
    if idx_2a < 0 or idx_2b < 0 or idx_2b <= idx_2a:
        errors.append(f"{label}: container usage instructions must contain ordered '2A.' (Docker) and '2B.' (CloudFormation Fargate) sections")
        return errors

    docker_sec = usage[idx_2a:idx_2b]
    fargate_sec = usage[idx_2b:idx_3] if (idx_3 > idx_2b) else usage[idx_2b:]

    for snip in (
        "--read-only --cap-drop=ALL",
        "--tmpfs /tmp",
        "http://127.0.0.1:8080/healthz",
        "AWS_ENDPOINT_URL_BEDROCK_RUNTIME=http://127.0.0.1:8080",
    ):
        if snip not in docker_sec:
            errors.append(f"{label}: Docker section (2A) missing explicit localhost verification snippet {snip!r}")

    required_fargate_snippets = (
        "aws cloudformation deploy",
        "aws cloudformation describe-stacks",
        "cloudformation:DescribeStacks",
        "BedrockRuntimeEndpointUrl",
        "internal ALB",
        "VPC",
        'test -n "${FARGATE_ENDPOINT}"',
        ': "${FARGATE_ENDPOINT:?',
        '"${FARGATE_ENDPOINT}/healthz"',
        'AWS_ENDPOINT_URL_BEDROCK_RUNTIME="${FARGATE_ENDPOINT}"',
    )
    for snip in required_fargate_snippets:
        if snip not in fargate_sec:
            errors.append(f"{label}: CloudFormation Fargate section (2B) missing required snippet {snip!r}")

    for forbidden in (
        "http://127.0.0.1",
        "https://127.0.0.1",
        "http://localhost",
        "https://localhost",
        ":-http://",
    ):
        if forbidden in fargate_sec:
            errors.append(
                f"{label}: CloudFormation Fargate section (2B) must not hardcode or fall back to localhost ({forbidden!r})"
            )

    if ":-http://127.0.0.1" in usage:
        errors.append(f"{label}: container usage instructions must not share a ':-http://127.0.0.1' fallback with Fargate")

    return errors


def audit_runbook(runbook_path: pathlib.Path, check_network_urls: bool) -> list[str]:
    errors: list[str] = []
    text = runbook_path.read_text(encoding="utf-8")

    # Section 3 holds all copy-paste listing fields.
    sec3_idx = text.find("## 3. Pre-Validated Copy-Paste Listing Fields")
    if sec3_idx < 0:
        errors.append("Missing Section 3 ('## 3. Pre-Validated Copy-Paste Listing Fields') in AWS_MARKETPLACE_DEPLOYMENT.md")
        sec3 = text
    else:
        sec3 = text[sec3_idx:]

    if re.search(r"placeholder\s+title", sec3, flags=re.IGNORECASE):
        errors.append("Section 3 listing copy contains forbidden literal 'placeholder title'")

    if STALE_HELM_DNS in text:
        errors.append(f"Runbook contains stale Helm Service DNS {STALE_HELM_DNS!r}")
    if EXPECTED_HELM_DNS not in sec3:
        errors.append(f"Section 3 Helm usage instructions missing exact Service DNS {EXPECTED_HELM_DNS!r}")

    required_snippets = [
        "--read-only --cap-drop=ALL",
        "--tmpfs /tmp",
        "aws cloudformation deploy",
        "helm install bedrock-guard",
        "AWS_ENDPOINT_URL_BEDROCK_RUNTIME",
    ]
    for snip in required_snippets:
        if snip not in sec3:
            errors.append(f"Section 3 usage instructions missing zero-guesswork clean-buyer snippet {snip!r}")

    # Extract Section 3.3 Container Usage instructions code block and enforce Docker vs Fargate separation + 4000-char limit.
    sec33_idx = sec3.find("### 3.3 Delivery Option 1")
    sec34_idx = sec3.find("### 3.4 Delivery Option 2")
    if sec33_idx < 0 or sec34_idx <= sec33_idx:
        errors.append("Section 3 missing ordered '### 3.3 Delivery Option 1' and '### 3.4 Delivery Option 2' subsections")
    else:
        sec33 = sec3[sec33_idx:sec34_idx]
        m_usage = re.search(r"\*\*Usage instructions\*\*[^\n]*\n\s*```text\n(.*?)\n\s*```", sec33, flags=re.DOTALL)
        if not m_usage:
            errors.append("Section 3.3 missing fenced ```text Usage instructions block")
        else:
            raw_block = m_usage.group(1)
            dedented = "\n".join(line[2:] if line.startswith("  ") else line for line in raw_block.splitlines())
            if len(dedented) > MAX_USAGE_INSTRUCTIONS_CHARS:
                errors.append(
                    f"Section 3.3 Usage instructions length {len(dedented)} exceeds {MAX_USAGE_INSTRUCTIONS_CHARS} chars"
                )
            errors.extend(audit_container_usage_separation("Runbook Section 3.3", dedented))

    for url in REQUIRED_LISTING_URLS:
        if url not in sec3:
            errors.append(f"Section 3 listing copy missing required URL {url!r}")

    if check_network_urls:
        for url in REQUIRED_LISTING_URLS:
            ok, status, detail = check_url_resolves(url)
            if not ok:
                errors.append(f"Listing URL failed HTTP 200 check: {url} -> status={status} ({detail})")

    return errors


def audit_live_entity(entity_id: str, check_network_urls: bool) -> dict:
    import boto3

    mc = boto3.client("marketplace-catalog", region_name="us-east-1")
    resp = mc.describe_entity(Catalog="AWSMarketplace", EntityId=entity_id)
    details = json.loads(resp["Details"])

    findings: list[str] = []
    placeholder_do_ids: list[str] = []
    v1_0_0_do_ids: list[str] = []
    existing_versions: dict[str, list[str]] = {}
    live_urls: set[str] = set()

    desc = details.get("Description", {})
    for res in details.get("AdditionalResources", []) or []:
        if res.get("Url"):
            live_urls.add(res["Url"])

    for field_name in ("ProductTitle", "ShortDescription", "LongDescription"):
        val = desc.get(field_name, "") or ""
        if "placeholder" in val.lower():
            findings.append(f"Description.{field_name} contains 'placeholder': {val!r}")

    for ver in details.get("Versions", []) or []:
        v_title = ver.get("VersionTitle", "")
        vis_list: list[str] = []
        for do in ver.get("DeliveryOptions", []) or []:
            do_id = do.get("Id", "")
            do_title = do.get("Title", "")
            vis = do.get("Visibility", "")
            vis_list.append(vis)
            usage = (do.get("Instructions") or {}).get("Usage", "")
            if "placeholder" in do_title.lower() or "placeholder" in v_title.lower():
                if vis != "Restricted":
                    findings.append(
                        f"Live DeliveryOption {do_id} (VersionTitle={v_title!r}, Visibility={vis!r}) has placeholder title {do_title!r}"
                    )
                    placeholder_do_ids.append(do_id)
            if v_title == "1.0.0" and vis == "Public":
                v1_0_0_do_ids.append(do_id)
                if STALE_HELM_DNS in usage:
                    findings.append(
                        f"Live 1.0.0 DeliveryOption {do_id} ({do_title!r}) contains stale Helm Service DNS {STALE_HELM_DNS!r}"
                    )
            for rec in do.get("Recommendations", {}).get("DeploymentResources", []) or []:
                if rec.get("Url"):
                    live_urls.add(rec["Url"])
        if v_title:
            existing_versions[v_title] = vis_list

    url_results = {}
    if check_network_urls:
        for u in sorted(live_urls):
            ok, code, detail = check_url_resolves(u)
            url_results[u] = {"ok": ok, "statusCode": code, "detail": detail}
            if not ok:
                findings.append(f"Live listing URL failed HTTP 200 check: {u} -> {code} ({detail})")

    return {
        "entityId": entity_id,
        "entityArn": resp.get("EntityArn", ""),
        "productTitle": desc.get("ProductTitle", ""),
        "existingVersions": existing_versions,
        "placeholderDeliveryOptionIds": placeholder_do_ids,
        "publicV100DeliveryOptionIds": v1_0_0_do_ids,
        "liveUrlsChecked": url_results,
        "findings": findings,
    }


def render_container_usage_instructions(image_uri: str) -> str:
    return (
        "1. Authenticate and pull the subscribed multi-arch image (linux/amd64 & linux/arm64) from AWS Marketplace ECR:\n"
        "   aws ecr get-login-password --region us-east-1 | docker login --username AWS --password-stdin 709825985650.dkr.ecr.us-east-1.amazonaws.com\n"
        f"   docker pull {image_uri}\n\n"
        "2A. Path A - Standalone Docker & Local Verification (requires IAM credentials with bedrock:InvokeModel and bedrock:InvokeModelWithResponseStream):\n"
        "   - On EC2 with an instance role on default bridge networking, raise IMDSv2 hop limit to 2 so the container can reach IMDS:\n"
        "     aws ec2 modify-instance-metadata-options --instance-id <INSTANCE_ID> --http-put-response-hop-limit 2\n"
        "   - Alternatively use --network host, pass -e AWS_ACCESS_KEY_ID -e AWS_SECRET_ACCESS_KEY -e AWS_SESSION_TOKEN, or run on ECS Fargate where task IAM roles work automatically.\n"
        "   docker run -d --name bedrock-guard \\\n"
        "     --read-only --cap-drop=ALL --tmpfs /tmp:rw,noexec,nosuid,size=16m \\\n"
        "     -p 127.0.0.1:8080:8080 \\\n"
        "     -e BG_PRIMARY_REGION=eu-west-2 \\\n"
        '     -e BG_FAILOVER_TARGETS="eu-west-2,eu:eu-central-1,eu:eu-west-1" \\\n'
        "     -e BG_BUDGET_HOURLY_USD=25.00 \\\n"
        "     -e BG_BUDGET_DAILY_USD=200.00 \\\n"
        f"     {image_uri}\n"
        "   # Verify Standalone Docker on localhost:\n"
        "   curl -fsS http://127.0.0.1:8080/healthz\n"
        "   AWS_ENDPOINT_URL_BEDROCK_RUNTIME=http://127.0.0.1:8080 AWS_MAX_ATTEMPTS=1 \\\n"
        "     aws bedrock-runtime converse --region eu-west-2 --model-id amazon.nova-micro-v1:0 \\\n"
        '     --messages \'[{"role":"user","content":[{"text":"Reply OK"}]}]\'\n\n'
        "2B. Path B - 2-Replica ECS Fargate + Internal ALB + DynamoDB via CloudFormation & In-VPC Verification (requires VpcId and two PRIVATE subnets with NAT Gateway egress; AssignPublicIp is DISABLED):\n"
        "   curl -fsSLO https://raw.githubusercontent.com/elbourne12345/bedrock-guard/main/deploy/cloudformation/fargate.yaml\n"
        "   aws cloudformation deploy --stack-name bedrock-guard --template-file fargate.yaml \\\n"
        "     --capabilities CAPABILITY_IAM \\\n"
        "     --parameter-overrides VpcId=<VPC_ID> PrivateSubnets=<PRIVATE_SUBNET_1>,<PRIVATE_SUBNET_2> \\\n"
        f"       ContainerImageUri={image_uri}\n"
        "   # On the deployer (requires cloudformation:DescribeStacks), retrieve the internal ALB BedrockRuntimeEndpointUrl stack output:\n"
        "   FARGATE_ENDPOINT=$(aws cloudformation describe-stacks --stack-name bedrock-guard \\\n"
        '     --query "Stacks[0].Outputs[?OutputKey==\'BedrockRuntimeEndpointUrl\'].OutputValue" --output text)\n'
        '   test -n "${FARGATE_ENDPOINT}" && test "${FARGATE_ENDPOINT}" != "None"\n'
        '   printf \'Pass FARGATE_ENDPOINT=%s to a client with network access to the internal ALB\\n\' "${FARGATE_ENDPOINT}"\n'
        "   # On a client inside the VPC (or connected to the VPC via VPN/Transit Gateway/Direct Connect with network access to the internal ALB; not reachable from localhost or the public internet):\n"
        '   : "${FARGATE_ENDPOINT:?Set FARGATE_ENDPOINT to BedrockRuntimeEndpointUrl from DescribeStacks}"\n'
        '   curl -fsS "${FARGATE_ENDPOINT}/healthz"\n'
        '   AWS_ENDPOINT_URL_BEDROCK_RUNTIME="${FARGATE_ENDPOINT}" AWS_MAX_ATTEMPTS=1 \\\n'
        "     aws bedrock-runtime converse --region eu-west-2 --model-id amazon.nova-micro-v1:0 \\\n"
        '     --messages \'[{"role":"user","content":[{"text":"Reply OK"}]}]\'\n\n'
        "3. Model ID & SDK Notes:\n"
        "   - amazon.nova-micro-v1:0 works directly in eu-west-2; newer models (e.g. Claude Haiku 4.5 or Nova 2 Lite) require an inference profile ID such as eu.anthropic.claude-haiku-4-5-20251001-v1:0 or eu.amazon.nova-2-lite-v1:0.\n"
        "   - For Anthropic SDK / Claude Code set ANTHROPIC_BASE_URL=<endpoint>; for OpenAI SDK set OPENAI_BASE_URL=<endpoint>/v1."
    )


def render_helm_usage_instructions(ecr_base: str, version: str) -> str:
    return (
        "1. Ensure your cluster worker nodes' IAM role (or instance profile) has ECR pull permissions (AmazonEC2ContainerRegistryReadOnly) in the subscribed AWS account so kubelet can pull the Marketplace image, then authenticate Helm to AWS Marketplace ECR:\n"
        "   aws ecr get-login-password --region us-east-1 | helm registry login --username AWS --password-stdin 709825985650.dkr.ecr.us-east-1.amazonaws.com\n\n"
        "2. Grant bedrock:InvokeModel and bedrock:InvokeModelWithResponseStream to service account bedrock-guard-bedrock-guard in namespace bedrock-guard via EITHER:\n"
        '   - IRSA: pass --set serviceAccount.annotations."eks\\.amazonaws\\.com/role-arn"=arn:aws:iam::<ACCOUNT_ID>:role/<ROLE_NAME>\n'
        "   - EKS Pod Identity: associate your IAM role with namespace bedrock-guard and service account bedrock-guard-bedrock-guard via aws eks create-pod-identity-association.\n\n"
        "3. Install the chart (default replicaCount=1 uses the in-memory budget ledger; for replicaCount > 1 add --set env.BG_STATE_BACKEND=dynamodb --set env.BG_DYNAMODB_TABLE=<TABLE_NAME> and table-scoped DynamoDB permissions):\n"
        "   helm install bedrock-guard \\\n"
        f"     oci://{ecr_base}/charts/bedrock-guard \\\n"
        f"     --version {version} \\\n"
        "     --namespace bedrock-guard --create-namespace \\\n"
        "     --set replicaCount=1 \\\n"
        "     --set env.BG_PRIMARY_REGION=eu-west-2 \\\n"
        "     --set env.BG_BUDGET_HOURLY_USD=25.00 \\\n"
        "     --set env.BG_BUDGET_DAILY_USD=200.00\n\n"
        f"4. Verify from inside the cluster against the rendered Service DNS {EXPECTED_HELM_DNS}:\n"
        "   kubectl -n bedrock-guard rollout status deploy/bedrock-guard-bedrock-guard\n"
        "   kubectl -n bedrock-guard run bg-verify --rm -i --restart=Never --image=public.ecr.aws/aws-cli/aws-cli:latest \\\n"
        f'     --env="AWS_ENDPOINT_URL_BEDROCK_RUNTIME={EXPECTED_HELM_DNS}" \\\n'
        '     --env="AWS_MAX_ATTEMPTS=1" --env="AWS_EC2_METADATA_DISABLED=false" -- \\\n'
        "     bedrock-runtime converse --region eu-west-2 --model-id amazon.nova-micro-v1:0 \\\n"
        '     --messages \'[{"role":"user","content":[{"text":"Reply OK"}]}]\''
    )


def build_changesets(
    entity_id: str,
    seller_alias: str,
    version: str,
    placeholder_ids: list[str],
    retire_ids: list[str],
    draft_cleanup_only: bool = False,
) -> dict:
    restrict_draft_only_changeset = []
    if placeholder_ids:
        restrict_draft_only_changeset.append(
            {
                "ChangeType": "RestrictDeliveryOptions",
                "Entity": {"Type": "ContainerProduct@1.0", "Identifier": entity_id},
                "ChangeName": "RestrictDraftPlaceholderDeliveryOption",
                "DetailsDocument": {"DeliveryOptionIds": list(placeholder_ids)},
            }
        )

    if draft_cleanup_only:
        return {
            "mode": "draft_cleanup_only",
            "restrictDraftPlaceholderOnlyChangeSet": restrict_draft_only_changeset,
            "publishVersionAndRestrictDraftChangeSet": [],
            "postPublishRetirePriorVersionChangeSet": [],
        }

    ecr_base = f"709825985650.dkr.ecr.us-east-1.amazonaws.com/{seller_alias}"
    image_uri = f"{ecr_base}/bedrock-guard:{version}"
    chart_uri = f"{ecr_base}/charts/bedrock-guard:{version}"

    publish_changeset = list(restrict_draft_only_changeset)
    publish_changeset.append(
        {
            "ChangeType": "AddDeliveryOptions",
            "Entity": {"Type": "ContainerProduct@1.0", "Identifier": entity_id},
            "ChangeName": f"AddVersion{version.replace('.', '_')}",
            "DetailsDocument": {
                "Version": {
                    "VersionTitle": version,
                    "ReleaseNotes": (
                        f"v{version} release of Bedrock Guard:\n"
                        "- Reclaims quiescent zero-balance in-memory session entries under SessionUSD > 0 caps and parallelizes async DynamoDB ledger flushes across 16 per-partition FIFO workers.\n"
                        "- Adds optional Helm nodeSelector, tolerations, and affinity controls plus separated Standalone Docker and in-VPC CloudFormation InternalALB verification instructions.\n"
                        "- Retains native linux/amd64 and Graviton linux/arm64 distroless images, AlbIdleTimeoutSeconds (default 300s), graceful SIGTERM stream draining, and multimodal/Claude Code support."
                    ),
                },
                "DeliveryOptions": [
                    {
                        "DeliveryOptionTitle": "Bedrock Guard Container Image (ECS Fargate, EKS, Docker)",
                        "Details": {
                            "ContainerImageDeliveryOptionDetails": {
                                "ContainerImages": [image_uri],
                                "CompatibleServices": ["ECS", "EKS"],
                                "Description": (
                                    "Hardened multi-arch (linux/amd64, linux/arm64) distroless non-root container "
                                    "(uid 65532, read-only root filesystem, dropped capabilities) for Amazon ECS Fargate, "
                                    "Amazon EKS, or Docker listening on port 8080."
                                ),
                                "UsageInstructions": render_container_usage_instructions(image_uri),
                                "DeploymentResources": [
                                    {
                                        "Name": "ECS Fargate + DynamoDB CloudFormation Template",
                                        "Url": "https://raw.githubusercontent.com/elbourne12345/bedrock-guard/main/deploy/cloudformation/fargate.yaml",
                                    }
                                ],
                            }
                        },
                    },
                    {
                        "DeliveryOptionTitle": "Bedrock Guard Helm Chart for Amazon EKS",
                        "Details": {
                            "HelmDeliveryOptionDetails": {
                                "ChartUri": chart_uri,
                                "ContainerImages": [image_uri],
                                "CompatibleServices": ["EKS"],
                                "Description": (
                                    "Production Helm chart deploying Bedrock Guard on Amazon EKS (x86_64 and Graviton arm64) "
                                    "with IRSA and EKS Pod Identity support, read-only root filesystem, dropped capabilities, "
                                    "and shared DynamoDB budget enforcement."
                                ),
                                "HelmChartName": "bedrock-guard",
                                "ReleaseName": "bedrock-guard",
                                "Namespace": "bedrock-guard",
                                "MarketplaceServiceAccountName": "bedrock-guard-bedrock-guard",
                                "UsageInstructions": render_helm_usage_instructions(ecr_base, version),
                            }
                        },
                    },
                ],
            },
        }
    )

    retire_changeset = []
    if retire_ids:
        retire_changeset.append(
            {
                "ChangeType": "RestrictDeliveryOptions",
                "Entity": {"Type": "ContainerProduct@1.0", "Identifier": entity_id},
                "ChangeName": f"RetirePriorDeliveryOptionsAfterV{version.replace('.', '_')}IsPublic",
                "DetailsDocument": {"DeliveryOptionIds": list(retire_ids)},
            }
        )

    return {
        "mode": "new_version_publish",
        "targetVersion": version,
        "restrictDraftPlaceholderOnlyChangeSet": restrict_draft_only_changeset,
        "publishVersionAndRestrictDraftChangeSet": publish_changeset,
        "postPublishRetirePriorVersionChangeSet": retire_changeset,
    }


def audit_generated_changesets(
    cs: dict,
    seller_alias: str,
    target_version: str,
    draft_cleanup_only: bool,
    live_existing_versions: set[str] | None = None,
) -> list[str]:
    errors: list[str] = []
    live_existing = live_existing_versions or set()

    restrict_only = cs.get("restrictDraftPlaceholderOnlyChangeSet", [])
    for idx, ch in enumerate(restrict_only):
        if ch.get("ChangeType") != "RestrictDeliveryOptions":
            errors.append(
                f"restrictDraftPlaceholderOnlyChangeSet[{idx}] must only contain RestrictDeliveryOptions, got {ch.get('ChangeType')!r}"
            )
        ids = (ch.get("DetailsDocument") or {}).get("DeliveryOptionIds") or []
        if not ids or any(not str(x).strip() for x in ids):
            errors.append(f"restrictDraftPlaceholderOnlyChangeSet[{idx}] has empty DeliveryOptionIds")

    pub_cs = cs.get("publishVersionAndRestrictDraftChangeSet", [])
    if draft_cleanup_only:
        if pub_cs:
            errors.append("--draft-cleanup-only must not emit any AddDeliveryOptions changes in publishVersionAndRestrictDraftChangeSet")
        for key, arr in cs.items():
            if isinstance(arr, list):
                for ch in arr:
                    if isinstance(ch, dict) and ch.get("ChangeType") == "AddDeliveryOptions":
                        errors.append(f"--draft-cleanup-only emitted forbidden AddDeliveryOptions in {key}")
        return errors

    if not SEMVER_RE.match(target_version):
        errors.append(f"Target version {target_version!r} is not valid X.Y.Z SemVer")
    if target_version in ALREADY_USED_MARKETPLACE_VERSIONS:
        errors.append(
            f"Target version {target_version!r} is already published or burned on AWS Marketplace "
            f"({sorted(ALREADY_USED_MARKETPLACE_VERSIONS)}); use a new immutable SemVer (e.g. 1.0.4) or --draft-cleanup-only"
        )
    if target_version in live_existing:
        errors.append(
            f"Target version {target_version!r} already exists on live Marketplace entity; "
            "use a new immutable SemVer or --draft-cleanup-only"
        )

    add_changes = [c for c in pub_cs if c.get("ChangeType") == "AddDeliveryOptions"]
    if len(add_changes) != 1:
        errors.append(f"Expected exactly 1 AddDeliveryOptions change in publishVersionAndRestrictDraftChangeSet, got {len(add_changes)}")
        return errors

    details_doc = add_changes[0].get("DetailsDocument") or {}
    ver_obj = details_doc.get("Version") or {}
    if ver_obj.get("VersionTitle") != target_version:
        errors.append(f"AddDeliveryOptions VersionTitle={ver_obj.get('VersionTitle')!r}, want {target_version!r}")

    ecr_base = f"709825985650.dkr.ecr.us-east-1.amazonaws.com/{seller_alias}"
    want_image = f"{ecr_base}/bedrock-guard:{target_version}"
    want_chart = f"{ecr_base}/charts/bedrock-guard:{target_version}"

    dos = details_doc.get("DeliveryOptions") or []
    if len(dos) != 2:
        errors.append(f"Expected 2 DeliveryOptions (Container image + Helm chart), got {len(dos)}")
        return errors

    found_container = False
    found_helm = False
    for do in dos:
        title = do.get("DeliveryOptionTitle", "")
        if "placeholder" in title.lower():
            errors.append(f"Generated DeliveryOptionTitle contains 'placeholder': {title!r}")
        det = do.get("Details") or {}
        if "ContainerImageDeliveryOptionDetails" in det:
            found_container = True
            cdet = det["ContainerImageDeliveryOptionDetails"]
            if cdet.get("ContainerImages") != [want_image]:
                errors.append(f"Container DeliveryOption ContainerImages={cdet.get('ContainerImages')!r}, want {[want_image]!r}")
            usage = cdet.get("UsageInstructions", "")
            if len(usage) > MAX_USAGE_INSTRUCTIONS_CHARS:
                errors.append(f"Generated Container UsageInstructions length {len(usage)} exceeds {MAX_USAGE_INSTRUCTIONS_CHARS}")
            if "placeholder" in usage.lower():
                errors.append("Generated Container UsageInstructions contains 'placeholder'")
            errors.extend(audit_container_usage_separation("Generated Container DeliveryOption", usage))
        elif "HelmDeliveryOptionDetails" in det:
            found_helm = True
            hdet = det["HelmDeliveryOptionDetails"]
            if hdet.get("ChartUri") != want_chart:
                errors.append(f"Helm DeliveryOption ChartUri={hdet.get('ChartUri')!r}, want {want_chart!r}")
            if hdet.get("ContainerImages") != [want_image]:
                errors.append(f"Helm DeliveryOption ContainerImages={hdet.get('ContainerImages')!r}, want {[want_image]!r}")
            usage = hdet.get("UsageInstructions", "")
            if len(usage) > MAX_USAGE_INSTRUCTIONS_CHARS:
                errors.append(f"Generated Helm UsageInstructions length {len(usage)} exceeds {MAX_USAGE_INSTRUCTIONS_CHARS}")
            if "placeholder" in usage.lower():
                errors.append("Generated Helm UsageInstructions contains 'placeholder'")
            if STALE_HELM_DNS in usage:
                errors.append(f"Generated Helm UsageInstructions contains stale Service DNS {STALE_HELM_DNS!r}")
            if EXPECTED_HELM_DNS not in usage:
                errors.append(f"Generated Helm UsageInstructions missing Service DNS {EXPECTED_HELM_DNS!r}")
            if f"--version {target_version}" not in usage:
                errors.append(f"Generated Helm UsageInstructions missing '--version {target_version}'")

    if not found_container or not found_helm:
        errors.append(f"Missing expected delivery option types: container={found_container}, helm={found_helm}")

    return errors


def main() -> int:
    parser = argparse.ArgumentParser(description="Audit Bedrock Guard Marketplace listing, runbook, and generated ChangeSets")
    parser.add_argument(
        "--runbook",
        default=str(pathlib.Path(__file__).resolve().parents[1] / "AWS_MARKETPLACE_DEPLOYMENT.md"),
        help="Path to AWS_MARKETPLACE_DEPLOYMENT.md",
    )
    parser.add_argument("--skip-url-check", action="store_true", help="Skip live HTTP 200 checks on public URLs")
    parser.add_argument("--audit-live", action="store_true", help="Inspect live AWS Marketplace Catalog entity via boto3")
    parser.add_argument("--entity-id", default="prod-cf5t4jswonwty", help="AWS Marketplace ContainerProduct EntityId")
    parser.add_argument("--seller-alias", default="beaconmind", help="AWS Marketplace ECR seller alias")
    parser.add_argument(
        "--target-version",
        default="1.0.4",
        help="Next immutable SemVer release for AddDeliveryOptions ChangeSet generation (default: 1.0.4)",
    )
    parser.add_argument(
        "--draft-cleanup-only",
        action="store_true",
        help="Emit ONLY RestrictDeliveryOptions for draft placeholder delivery options (no AddDeliveryOptions)",
    )
    parser.add_argument(
        "--placeholder-delivery-option-id",
        action="append",
        default=[],
        help="Draft placeholder DeliveryOptionId to restrict when not running --audit-live (repeatable)",
    )
    parser.add_argument("--emit-changeset-json", default="", help="Optional path to write generated ChangeSet JSON")
    parser.add_argument("--fail-on-live-findings", action="store_true", help="Exit non-zero if live entity still has findings")
    args = parser.parse_args()

    runbook_errors = audit_runbook(pathlib.Path(args.runbook), check_network_urls=not args.skip_url_check)

    placeholder_ids: list[str] = list(args.placeholder_delivery_option_id)
    retire_ids: list[str] = []
    live_existing_versions: set[str] = set()
    live_report = None

    if args.audit_live:
        live_report = audit_live_entity(args.entity_id, check_network_urls=not args.skip_url_check)
        for pid in live_report["placeholderDeliveryOptionIds"]:
            if pid not in placeholder_ids:
                placeholder_ids.append(pid)
        retire_ids = list(live_report["publicV100DeliveryOptionIds"])
        live_existing_versions = set(live_report.get("existingVersions", {}).keys())

    if args.draft_cleanup_only and not placeholder_ids:
        # Default to known hidden draft placeholder DeliveryOptionId on prod-cf5t4jswonwty when none was passed offline.
        placeholder_ids = ["42f302ad-bc88-475e-b497-2688fce9eeba"]

    cs = build_changesets(
        entity_id=args.entity_id,
        seller_alias=args.seller_alias,
        version=args.target_version,
        placeholder_ids=placeholder_ids,
        retire_ids=retire_ids,
        draft_cleanup_only=args.draft_cleanup_only,
    )
    payload_errors = audit_generated_changesets(
        cs=cs,
        seller_alias=args.seller_alias,
        target_version=args.target_version,
        draft_cleanup_only=args.draft_cleanup_only,
        live_existing_versions=live_existing_versions,
    )

    report: dict = {
        "runbookPath": args.runbook,
        "runbookErrors": runbook_errors,
        "runbookPass": len(runbook_errors) == 0,
        "generatedPayloadMode": cs.get("mode"),
        "generatedPayloadTargetVersion": None if args.draft_cleanup_only else args.target_version,
        "generatedPayloadErrors": payload_errors,
        "generatedPayloadPass": len(payload_errors) == 0,
    }
    if live_report is not None:
        report["liveEntityAudit"] = live_report

    if args.emit_changeset_json:
        out_p = pathlib.Path(args.emit_changeset_json)
        out_p.parent.mkdir(parents=True, exist_ok=True)
        out_p.write_text(json.dumps(cs, indent=2) + "\n", encoding="utf-8")
        report["emittedChangeSetJson"] = str(out_p)

    print(json.dumps(report, indent=2))

    if runbook_errors or payload_errors:
        return 1
    if args.audit_live and args.fail_on_live_findings and report["liveEntityAudit"]["findings"]:
        return 2
    return 0


if __name__ == "__main__":
    sys.exit(main())
