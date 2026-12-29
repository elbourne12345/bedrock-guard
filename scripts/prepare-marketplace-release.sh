#!/usr/bin/env bash
set -euo pipefail

# prepare-marketplace-release.sh
# Validates AWS Marketplace ECR coordinates and SemVer version tags, verifies all four
# deployment manifests (CloudFormation, Helm Chart.yaml, Helm values.yaml, Terraform)
# in memory before performing atomic all-or-nothing updates, and prints push commands.
#
# Usage:
#   ./scripts/prepare-marketplace-release.sh <seller-alias|ecr-seller-prefix|ecr-repo-uri> [version] [--dry-run]
#
# Examples:
#   ./scripts/prepare-marketplace-release.sh beaconmind 1.0.0
#   ./scripts/prepare-marketplace-release.sh 709825985650.dkr.ecr.us-east-1.amazonaws.com/beaconmind 1.0.0
#   ./scripts/prepare-marketplace-release.sh 709825985650.dkr.ecr.us-east-1.amazonaws.com/beaconmind/bedrock-guard 1.0.0 --dry-run

usage() {
  echo "Usage: $0 <seller-alias|ecr-seller-prefix|ecr-repo-uri> [version] [--dry-run]" >&2
}

DRY_RUN="false"
POSITIONAL=()
for arg in "$@"; do
  if [[ "$arg" == "--dry-run" ]]; then
    if [[ "$DRY_RUN" == "true" ]]; then
      echo "ERROR: duplicate --dry-run flag." >&2
      exit 1
    fi
    DRY_RUN="true"
  elif [[ "$arg" == -* ]]; then
    echo "ERROR: unknown flag '$arg' (only '--dry-run' is supported)." >&2
    usage
    exit 1
  else
    POSITIONAL+=("$arg")
  fi
done

if [[ ${#POSITIONAL[@]} -lt 1 || ${#POSITIONAL[@]} -gt 2 ]]; then
  echo "ERROR: expected 1 or 2 positional arguments, got ${#POSITIONAL[@]}." >&2
  usage
  exit 1
fi

RAW_TARGET="${POSITIONAL[0]}"
VERSION="${POSITIONAL[1]:-1.0.0}"

# Strict 3-part SemVer 2.0 (MAJOR.MINOR.PATCH with optional -prerelease; rejects 'latest' and 4-part '1.2.3.4').
SEMVER_RE='^(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)(-[0-9A-Za-z-]+(\.[0-9A-Za-z-]+)*)?$'
if [[ "$VERSION" == "latest" || ! "$VERSION" =~ $SEMVER_RE ]]; then
  echo "ERROR: AWS Marketplace requires an immutable 3-part SemVer tag (e.g. 1.0.0); got '$VERSION'." >&2
  exit 1
fi

if [[ "$RAW_TARGET" == *"://"* || "$RAW_TARGET" == *":"* ]]; then
  echo "ERROR: target '$RAW_TARGET' must not include a URL scheme (https://, oci://) or ':tag'." >&2
  exit 1
fi

RAW_TARGET="${RAW_TARGET%/}"
ALIAS_RE='^[a-z0-9]+([._-][a-z0-9]+)*$'
ECR_HOST_RE='^[0-9]{12}\.dkr\.ecr\.[a-z0-9-]+\.amazonaws\.com$'

if [[ "$RAW_TARGET" != *"/"* ]]; then
  # Form 1: Bare seller alias (e.g. "beaconmind" or "bedrock-guard")
  if [[ ${#RAW_TARGET} -lt 2 || ! "$RAW_TARGET" =~ $ALIAS_RE ]]; then
    echo "ERROR: invalid seller alias '$RAW_TARGET'." >&2
    exit 1
  fi
  ECR_PREFIX="709825985650.dkr.ecr.us-east-1.amazonaws.com/${RAW_TARGET}"
else
  IFS='/' read -r -a SEGMENTS <<< "$RAW_TARGET"
  HOST_SEG="${SEGMENTS[0]}"
  if [[ ! "$HOST_SEG" =~ $ECR_HOST_RE ]]; then
    echo "ERROR: invalid ECR registry host '$HOST_SEG' (expected <12-digit-account>.dkr.ecr.<region>.amazonaws.com)." >&2
    exit 1
  fi
  if [[ ${#SEGMENTS[@]} -eq 2 ]]; then
    # Form 2: Seller prefix (<ecr-host>/<seller-alias>) — preserves seller alias even if named 'bedrock-guard'
    SELLER_SEG="${SEGMENTS[1]}"
    if [[ ${#SELLER_SEG} -lt 2 || ! "$SELLER_SEG" =~ $ALIAS_RE ]]; then
      echo "ERROR: invalid seller alias segment '$SELLER_SEG' in '$RAW_TARGET'." >&2
      exit 1
    fi
    ECR_PREFIX="${HOST_SEG}/${SELLER_SEG}"
  elif [[ ${#SEGMENTS[@]} -eq 3 && "${SEGMENTS[2]}" == "bedrock-guard" ]]; then
    # Form 3: Full image repository URI (<ecr-host>/<seller-alias>/bedrock-guard)
    SELLER_SEG="${SEGMENTS[1]}"
    if [[ ${#SELLER_SEG} -lt 2 || ! "$SELLER_SEG" =~ $ALIAS_RE ]]; then
      echo "ERROR: invalid seller alias segment '$SELLER_SEG' in '$RAW_TARGET'." >&2
      exit 1
    fi
    ECR_PREFIX="${HOST_SEG}/${SELLER_SEG}"
  else
    echo "ERROR: unsupported ECR target path '$RAW_TARGET' (expected <host>/<seller> or <host>/<seller>/bedrock-guard)." >&2
    exit 1
  fi
fi

REGISTRY_HOST="${ECR_PREFIX%%/*}"
IMAGE_REPO="${ECR_PREFIX}/bedrock-guard"
IMAGE_URI="${IMAGE_REPO}:${VERSION}"
CHART_OCI_PREFIX="oci://${ECR_PREFIX}/charts"

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"

# Validate all 4 files and compute replacements in memory BEFORE writing anything to disk.
python3 - "$REPO_ROOT" "$IMAGE_REPO" "$IMAGE_URI" "$VERSION" "$DRY_RUN" <<'PY'
import os, pathlib, re, sys, tempfile

root = pathlib.Path(sys.argv[1])
image_repo = sys.argv[2]
image_uri = sys.argv[3]
version = sys.argv[4]
dry_run = sys.argv[5] == "true"

cfn_path = root / "deploy/cloudformation/fargate.yaml"
chart_path = root / "deploy/helm/bedrock-guard/Chart.yaml"
vals_path = root / "deploy/helm/bedrock-guard/values.yaml"
tf_path = root / "deploy/terraform/main.tf"

targets = [cfn_path, chart_path, vals_path, tf_path]
for p in targets:
    if not p.is_file() or p.is_symlink():
        raise SystemExit(f"ERROR: required deployment manifest missing or not a regular file: {p}")

# 1. deploy/cloudformation/fargate.yaml
cfn = cfn_path.read_text(encoding="utf-8")
cfn_new, n_cfn = re.subn(
    r'(ContainerImageUri:\n\s+Type:\s+String\n\s+Default:\s+)"[^"]+"',
    rf'\1"{image_uri}"',
    cfn,
    count=1,
)
if n_cfn != 1:
    raise SystemExit("ERROR: failed to match ContainerImageUri default in deploy/cloudformation/fargate.yaml")

# 2. deploy/helm/bedrock-guard/Chart.yaml
chart = chart_path.read_text(encoding="utf-8")
chart_new, n_ver = re.subn(r'(?m)^version:\s+\S+\s*$', f'version: {version}', chart, count=1)
chart_new, n_app = re.subn(r'(?m)^appVersion:\s+"[^"]+"\s*$', f'appVersion: "{version}"', chart_new, count=1)
if n_ver != 1 or n_app != 1:
    raise SystemExit("ERROR: failed to match version/appVersion in deploy/helm/bedrock-guard/Chart.yaml")

# 3. deploy/helm/bedrock-guard/values.yaml
vals = vals_path.read_text(encoding="utf-8")
vals_new, n_repo = re.subn(r'(?m)^(\s*repository:\s+)\S+\s*$', rf'\g<1>{image_repo}', vals, count=1)
vals_new, n_tag = re.subn(r'(?m)^(\s*tag:\s+)"[^"]+"\s*$', rf'\g<1>"{version}"', vals_new, count=1)
if n_repo != 1 or n_tag != 1:
    raise SystemExit("ERROR: failed to match image.repository or image.tag in deploy/helm/bedrock-guard/values.yaml")

# 4. deploy/terraform/main.tf
tf = tf_path.read_text(encoding="utf-8")
tf_new, n_tf = re.subn(
    r'(variable\s+"marketplace_ecr_image_uri"\s+\{[^}]*?\bdefault\s+=\s+)"[^"]+"',
    rf'\1"{image_uri}"',
    tf,
    count=1,
)
if n_tf != 1:
    raise SystemExit("ERROR: failed to match marketplace_ecr_image_uri default in deploy/terraform/main.tf")

# Cross-verify rendered coordinates agree across all four manifests before committing writes.
m_cfn = re.search(r'ContainerImageUri:\n\s+Type:\s+String\n\s+Default:\s+"([^"]+)"', cfn_new)
m_cver = re.search(r'(?m)^version:\s+(\S+)\s*$', chart_new)
m_capp = re.search(r'(?m)^appVersion:\s+"([^"]+)"\s*$', chart_new)
m_vrepo = re.search(r'(?m)^\s*repository:\s+(\S+)\s*$', vals_new)
m_vtag = re.search(r'(?m)^\s*tag:\s+"([^"]+)"\s*$', vals_new)
m_tf = re.search(r'variable\s+"marketplace_ecr_image_uri"\s+\{[^}]*?\bdefault\s+=\s+"([^"]+)"', tf_new)

if not all([m_cfn, m_cver, m_capp, m_vrepo, m_vtag, m_tf]):
    raise SystemExit("ERROR: post-transform coordinate verification failed to parse rendered manifests")

helm_uri = f"{m_vrepo.group(1)}:{m_vtag.group(1)}"
if not (m_cfn.group(1) == image_uri and m_tf.group(1) == image_uri and helm_uri == image_uri):
    raise SystemExit(
        f"ERROR: rendered image URI mismatch across manifests: cfn={m_cfn.group(1)} helm={helm_uri} tf={m_tf.group(1)}"
    )
if not (m_cver.group(1) == version and m_capp.group(1) == version):
    raise SystemExit("ERROR: rendered Chart.yaml version/appVersion mismatch")

if not dry_run:
    updates = [
        (cfn_path, cfn, cfn_new),
        (chart_path, chart, chart_new),
        (vals_path, vals, vals_new),
        (tf_path, tf, tf_new),
    ]
    staged = []
    try:
        for path, old_text, new_text in updates:
            if new_text == old_text:
                continue
            mode = path.stat().st_mode & 0o777
            fd, tmp_name = tempfile.mkstemp(prefix=".mp-rel-", suffix=".tmp", dir=str(path.parent))
            with os.fdopen(fd, "w", encoding="utf-8") as fh:
                fh.write(new_text)
                fh.flush()
                os.fsync(fh.fileno())
            os.chmod(tmp_name, mode)
            staged.append((tmp_name, path))
        for tmp_name, path in staged:
            os.replace(tmp_name, path)
    finally:
        for tmp_name, _ in staged:
            if os.path.exists(tmp_name):
                try:
                    os.remove(tmp_name)
                except OSError:
                    pass
PY

echo "Resolved AWS Marketplace Release Coordinates:"
echo "  Registry Host : ${REGISTRY_HOST}"
echo "  Image Repo    : ${IMAGE_REPO}"
echo "  Image URI     : ${IMAGE_URI}"
echo "  Helm OCI Repo : ${CHART_OCI_PREFIX}/bedrock-guard:${VERSION}"
echo "  Dry Run       : ${DRY_RUN}"
echo ""

if [[ "$DRY_RUN" == "false" ]]; then
  echo "Verified & synchronized manifests:"
  echo "  - deploy/cloudformation/fargate.yaml"
  echo "  - deploy/helm/bedrock-guard/Chart.yaml"
  echo "  - deploy/helm/bedrock-guard/values.yaml"
  echo "  - deploy/terraform/main.tf"
  echo ""
fi

cat <<EOF
Next commands to authenticate and push your artifacts to AWS Marketplace ECR:

# 1. Authenticate Docker & Helm to AWS Marketplace ECR (us-east-1) using your Seller AWS Account
aws ecr get-login-password --region us-east-1 | docker login --username AWS --password-stdin ${REGISTRY_HOST}
aws ecr get-login-password --region us-east-1 | helm registry login --username AWS --password-stdin ${REGISTRY_HOST}

# 2. Build and push multi-architecture (linux/amd64 + linux/arm64) distroless image
docker buildx build --platform linux/amd64,linux/arm64 \\
  -t ${IMAGE_URI} \\
  --push "${REPO_ROOT}"

# 3. (Optional, if publishing Helm / Amazon EKS Add-on delivery option) Package and push Helm chart
helm package "${REPO_ROOT}/deploy/helm/bedrock-guard" -d /tmp
helm push "/tmp/bedrock-guard-${VERSION}.tgz" ${CHART_OCI_PREFIX}
EOF
