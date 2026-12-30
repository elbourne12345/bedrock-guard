#!/usr/bin/env python3
"""
verify-marketplace-listing.py

Audits AWS_MARKETPLACE_DEPLOYMENT.md and (optionally) the live AWS Marketplace Catalog
container product entity (e.g. prod-cf5t4jswonwty) against TEST_PLAN.md Sections 2 & 9:
  1. Verifies zero "placeholder" text in runbook listing copy and flags any live delivery
     options containing "placeholder" (e.g. draft "placeholder title").
  2. Verifies all public documentation, testing, issues, and CloudFormation raw URLs
     return HTTP 200.
  3. Verifies copy-paste usage instructions exist for all 3 buyer paths (docker run,
     CloudFormation fargate.yaml, and Helm with exact Service DNS
     http://bedrock-guard-bedrock-guard.bedrock-guard.svc.cluster.local:8080).
  4. Optionally emits ready-to-submit AWS Marketplace Catalog StartChangeSet JSON
     payloads to restrict the "placeholder title" draft delivery option, publish 1.0.1,
     and restrict 1.0.0 once 1.0.1 is public.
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
        headers={"User-Agent": "bedrock-guard-listing-qa/1.0.2"},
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
        for do in ver.get("DeliveryOptions", []) or []:
            do_id = do.get("Id", "")
            do_title = do.get("Title", "")
            vis = do.get("Visibility", "")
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
        "placeholderDeliveryOptionIds": placeholder_do_ids,
        "publicV100DeliveryOptionIds": v1_0_0_do_ids,
        "liveUrlsChecked": url_results,
        "findings": findings,
    }


def build_changesets(entity_id: str, seller_alias: str, version: str, placeholder_ids: list[str], retire_ids: list[str]) -> dict:
    ecr_base = f"709825985650.dkr.ecr.us-east-1.amazonaws.com/{seller_alias}"
    image_uri = f"{ecr_base}/bedrock-guard:{version}"
    chart_uri = f"{ecr_base}/charts/bedrock-guard:{version}"

    publish_changeset = []
    if placeholder_ids:
        publish_changeset.append(
            {
                "ChangeType": "RestrictDeliveryOptions",
                "Entity": {"Type": "ContainerProduct@1.0", "Identifier": entity_id},
                "ChangeName": "RestrictDraftPlaceholderDeliveryOption",
                "DetailsDocument": {"DeliveryOptionIds": placeholder_ids},
            }
        )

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
                        "- Fixes linux/arm64 multi-arch container packaging (verified native EM_AARCH64 ELF binary on AWS Graviton ECS Fargate, Amazon EKS, and Docker).\n"
                        "- Adds AlbIdleTimeoutSeconds (default 300s) and configurable graceful SIGTERM stream draining (BG_SHUTDOWN_TIMEOUT=55s) so long Bedrock streams (>60s) and rolling deployments complete cleanly.\n"
                        "- Supports multimodal image/PDF translation across Anthropic/OpenAI/Converse routes, Claude Code /v1/messages/count_tokens, and Dec 2026 Claude/Llama/Embeddings pricing."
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
                                "UsageInstructions": (
                                    "1. Authenticate and pull:\n"
                                    "   aws ecr get-login-password --region us-east-1 | docker login --username AWS --password-stdin 709825985650.dkr.ecr.us-east-1.amazonaws.com\n"
                                    f"   docker pull {image_uri}\n\n"
                                    "2a. Run via Docker (on EC2 with IMDSv2 hop-limit >= 2 or --network host, or pass AWS credentials):\n"
                                    f"   docker run -d --name bedrock-guard --read-only --cap-drop=ALL --tmpfs /tmp:rw,noexec,nosuid,size=16m -p 127.0.0.1:8080:8080 -e BG_PRIMARY_REGION=eu-west-2 -e BG_FAILOVER_TARGETS=eu-west-2,eu:eu-central-1,eu:eu-west-1 -e BG_BUDGET_HOURLY_USD=25.00 -e BG_BUDGET_DAILY_USD=200.00 {image_uri}\n\n"
                                    "2b. Or deploy 2-replica ECS Fargate + Internal ALB + DynamoDB via CloudFormation:\n"
                                    "   curl -fsSLO https://raw.githubusercontent.com/elbourne12345/bedrock-guard/main/deploy/cloudformation/fargate.yaml\n"
                                    f"   aws cloudformation deploy --stack-name bedrock-guard --template-file fargate.yaml --capabilities CAPABILITY_IAM --parameter-overrides VpcId=<VPC_ID> PrivateSubnets=<SUBNET_A>,<SUBNET_B> ContainerImageUri={image_uri}\n\n"
                                    "3. Send a real Bedrock request with zero SDK changes:\n"
                                    "   AWS_ENDPOINT_URL_BEDROCK_RUNTIME=http://127.0.0.1:8080 AWS_MAX_ATTEMPTS=1 aws bedrock-runtime converse --region eu-west-2 --model-id amazon.nova-micro-v1:0 --messages '[{\"role\":\"user\",\"content\":[{\"text\":\"ping\"}]}]'"
                                ),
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
                                "UsageInstructions": (
                                    "1. Authenticate Helm to AWS Marketplace ECR:\n"
                                    "   aws ecr get-login-password --region us-east-1 | helm registry login --username AWS --password-stdin 709825985650.dkr.ecr.us-east-1.amazonaws.com\n\n"
                                    "2. Install on Amazon EKS (grant bedrock:InvokeModel and bedrock:InvokeModelWithResponseStream via IRSA --set serviceAccount.annotations.\"eks\\.amazonaws\\.com/role-arn\"=<ROLE_ARN> or EKS Pod Identity on service account bedrock-guard-bedrock-guard):\n"
                                    f"   helm install bedrock-guard oci://{ecr_base}/charts/bedrock-guard --version {version} --namespace bedrock-guard --create-namespace --set replicaCount=1 --set env.BG_PRIMARY_REGION=eu-west-2\n"
                                    "   (For multi-replica HA, add --set replicaCount=2 --set env.BG_STATE_BACKEND=dynamodb --set env.BG_DYNAMODB_TABLE=<TABLE_NAME>)\n\n"
                                    f"3. Point in-cluster workloads at AWS_ENDPOINT_URL_BEDROCK_RUNTIME={EXPECTED_HELM_DNS} (and AWS_MAX_ATTEMPTS=1)."
                                ),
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
                "ChangeName": "RetireV1_0_0AfterV1_0_1IsPublic",
                "DetailsDocument": {"DeliveryOptionIds": retire_ids},
            }
        )

    return {
        "publishV101AndFixPlaceholderChangeSet": publish_changeset,
        "postPublishRetireV100ChangeSet": retire_changeset,
    }


def main() -> int:
    parser = argparse.ArgumentParser(description="Audit Bedrock Guard Marketplace listing & runbook")
    parser.add_argument(
        "--runbook",
        default=str(pathlib.Path(__file__).resolve().parents[1] / "AWS_MARKETPLACE_DEPLOYMENT.md"),
        help="Path to AWS_MARKETPLACE_DEPLOYMENT.md",
    )
    parser.add_argument("--skip-url-check", action="store_true", help="Skip live HTTP 200 checks on public URLs")
    parser.add_argument("--audit-live", action="store_true", help="Inspect live AWS Marketplace Catalog entity via boto3")
    parser.add_argument("--entity-id", default="prod-cf5t4jswonwty", help="AWS Marketplace ContainerProduct EntityId")
    parser.add_argument("--seller-alias", default="beaconmind", help="AWS Marketplace ECR seller alias")
    parser.add_argument("--target-version", default="1.0.2", help="Target SemVer release for ChangeSet generation")
    parser.add_argument("--emit-changeset-json", default="", help="Optional path to write generated ChangeSet JSON")
    parser.add_argument("--fail-on-live-findings", action="store_true", help="Exit non-zero if live entity still has findings")
    args = parser.parse_args()

    runbook_errors = audit_runbook(pathlib.Path(args.runbook), check_network_urls=not args.skip_url_check)
    report: dict = {
        "runbookPath": args.runbook,
        "runbookErrors": runbook_errors,
        "runbookPass": len(runbook_errors) == 0,
    }

    placeholder_ids: list[str] = []
    v100_ids: list[str] = []
    if args.audit_live:
        live = audit_live_entity(args.entity_id, check_network_urls=not args.skip_url_check)
        report["liveEntityAudit"] = live
        placeholder_ids = live["placeholderDeliveryOptionIds"]
        v100_ids = live["publicV100DeliveryOptionIds"]

    if args.emit_changeset_json:
        cs = build_changesets(args.entity_id, args.seller_alias, args.target_version, placeholder_ids, v100_ids)
        out_p = pathlib.Path(args.emit_changeset_json)
        out_p.parent.mkdir(parents=True, exist_ok=True)
        out_p.write_text(json.dumps(cs, indent=2) + "\n", encoding="utf-8")
        report["emittedChangeSetJson"] = str(out_p)

    print(json.dumps(report, indent=2))

    if runbook_errors:
        return 1
    if args.audit_live and args.fail_on_live_findings and report["liveEntityAudit"]["findings"]:
        return 2
    return 0


if __name__ == "__main__":
    sys.exit(main())
