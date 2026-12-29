#!/usr/bin/env bash
set -euo pipefail

# prepare-marketplace-release.sh
# Updates deployment templates (CloudFormation, Helm, Terraform) with your assigned
# AWS Marketplace ECR repository prefix and immutable semantic version tag, then
# prints the exact ECR login, multi-arch Docker Buildx push, and Helm OCI push commands.
#
# Usage:
#   ./scripts/prepare-marketplace-release.sh <seller-alias-or-ecr-prefix> [version] [--dry-run]
#
# Examples:
#   ./scripts/prepare-marketplace-release.sh my-seller-alias 1.0.0
#   ./scripts/prepare-marketplace-release.sh 709825985650.dkr.ecr.us-east-1.amazonaws.com/my-seller-alias 1.0.0

if [[ $# -lt 1 ]]; then
  echo "Usage: $0 <seller-alias-or-ecr-prefix> [version] [--dry-run]" >&2
  exit 1
fi

RAW_TARGET="$1"
VERSION="${2:-1.0.0}"
DRY_RUN="false"
if [[ "${2:-}" == "--dry-run" ]]; then
  VERSION="1.0.0"
  DRY_RUN="true"
elif [[ "${3:-}" == "--dry-run" ]]; then
  DRY_RUN="true"
fi

if [[ "$VERSION" == "latest" || ! "$VERSION" =~ ^[0-9]+\.[0-9]+\.[0-9]+([.-][0-9A-Za-z.-]+)?$ ]]; then
  echo "ERROR: AWS Marketplace requires an immutable semantic version tag (e.g. 1.0.0); 'latest' is prohibited. Got: '$VERSION'" >&2
  exit 1
fi

RAW_TARGET="${RAW_TARGET%/}"
if [[ "$RAW_TARGET" == *.amazonaws.com/* ]]; then
  # Strip trailing /bedrock-guard if caller passed the full repo URI instead of seller prefix
  ECR_PREFIX="${RAW_TARGET%/bedrock-guard}"
else
  if [[ ! "$RAW_TARGET" =~ ^[a-z0-9][a-z0-9._-]*$ ]]; then
    echo "ERROR: seller alias '$RAW_TARGET' must contain lowercase letters, digits, '.', '_', or '-'." >&2
    exit 1
  fi
  ECR_PREFIX="709825985650.dkr.ecr.us-east-1.amazonaws.com/${RAW_TARGET}"
fi

REGISTRY_HOST="${ECR_PREFIX%%/*}"
IMAGE_REPO="${ECR_PREFIX}/bedrock-guard"
IMAGE_URI="${IMAGE_REPO}:${VERSION}"
CHART_OCI_PREFIX="oci://${ECR_PREFIX}/charts"

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"

echo "Resolved AWS Marketplace Release Coordinates:"
echo "  Registry Host : ${REGISTRY_HOST}"
echo "  Image Repo    : ${IMAGE_REPO}"
echo "  Image URI     : ${IMAGE_URI}"
echo "  Helm OCI Repo : ${CHART_OCI_PREFIX}/bedrock-guard:${VERSION}"
echo "  Dry Run       : ${DRY_RUN}"
echo ""

if [[ "$DRY_RUN" == "false" ]]; then
  python3 - "$REPO_ROOT" "$IMAGE_REPO" "$IMAGE_URI" "$VERSION" <<'PY'
import pathlib, re, sys

root = pathlib.Path(sys.argv[1])
image_repo = sys.argv[2]
image_uri = sys.argv[3]
version = sys.argv[4]

# 1. deploy/cloudformation/fargate.yaml
cfn_path = root / "deploy/cloudformation/fargate.yaml"
cfn = cfn_path.read_text()
cfn_new, n = re.subn(
    r'(ContainerImageUri:\n\s+Type:\s+String\n\s+Default:\s+)"[^"]+"',
    rf'\1"{image_uri}"',
    cfn,
    count=1,
)
if n != 1:
    raise SystemExit("Failed to update ContainerImageUri in deploy/cloudformation/fargate.yaml")
cfn_path.write_text(cfn_new)

# 2. deploy/helm/bedrock-guard/Chart.yaml
chart_path = root / "deploy/helm/bedrock-guard/Chart.yaml"
chart = chart_path.read_text()
chart = re.sub(r'(?m)^version:\s+.*$', f'version: {version}', chart, count=1)
chart = re.sub(r'(?m)^appVersion:\s+.*$', f'appVersion: "{version}"', chart, count=1)
chart_path.write_text(chart)

# 3. deploy/helm/bedrock-guard/values.yaml
vals_path = root / "deploy/helm/bedrock-guard/values.yaml"
vals = vals_path.read_text()
vals = re.sub(r'(?m)^(\s*repository:\s+).*$', rf'\g<1>{image_repo}', vals, count=1)
vals = re.sub(r'(?m)^(\s*tag:\s+).*$', rf'\g<1>"{version}"', vals, count=1)
vals_path.write_text(vals)

# 4. deploy/terraform/main.tf
tf_path = root / "deploy/terraform/main.tf"
tf = tf_path.read_text()
tf_new, n = re.subn(
    r'(variable\s+"marketplace_ecr_image_uri"\s+\{[^}]*default\s+=\s+)"[^"]+"',
    rf'\1"{image_uri}"',
    tf,
    count=1,
)
if n != 1:
    raise SystemExit("Failed to update marketplace_ecr_image_uri in deploy/terraform/main.tf")
tf_path.write_text(tf_new)
PY

  echo "Updated:"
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
