#!/usr/bin/env bash
set -euo pipefail

# publish-marketplace-release.sh
# Fail-fast AWS Marketplace release publication pipeline for an already-prepared release tree:
#   0. Compares the full normalized destination image URI (<host>/<seller>/bedrock-guard:<version>)
#      and chart OCI prefix against VERSION, main.go, CloudFormation, Terraform, Helm Chart.yaml,
#      Helm values.yaml, and rendered single-/multi-replica `helm template` output BEFORE staging,
#      and records base Git HEAD + SHA-256 hashes of all 6 release files (scripts/release-state-guard.py).
#      Then verifies compiled binary version and full Go race-detector test suite.
#   1. Authenticates Docker & Helm to Seller private staging ECR and AWS Marketplace ECR.
#   2. Builds multi-arch candidate into staging with BuildKit --metadata-file and qualifies
#      both child platform digests + per-platform Trivy/SBOMs + single Helm .tgz (--save-candidate-file).
#   3. Verifies Marketplace destination tag is confirmed unused (--check-tag-unused), rechecks
#      prepared file hashes + base HEAD (verify-pre-promote), then promotes the exact tested OCI
#      index by digest (imagetools create) and saved Helm .tgz (helm push).
#   4. Verifies delivered Marketplace tag & OCI chart layer against saved candidate-attestation.json.
#   5. Verifies the exact staged Git index snapshot against the recorded pre-test SHA-256 hashes
#      (preserving operator edits and stopping Git publication on drift), commits only the 6
#      release paths on 'main', pushes refs/heads/main, and verifies remote tip == release commit.

usage() {
  echo "Usage: $0 <seller-alias|ecr-seller-prefix|ecr-repo-uri> <version> [--no-git-push]" >&2
}

NO_GIT_PUSH="false"
POSITIONAL=()
for arg in "$@"; do
  if [[ "$arg" == "--no-git-push" ]]; then
    if [[ "$NO_GIT_PUSH" == "true" ]]; then
      echo "ERROR: duplicate --no-git-push flag." >&2
      exit 1
    fi
    NO_GIT_PUSH="true"
  elif [[ "$arg" == "-h" || "$arg" == "--help" ]]; then
    usage
    exit 0
  elif [[ "$arg" == -* ]]; then
    echo "ERROR: unknown flag '$arg' (only '--no-git-push' is supported)." >&2
    usage
    exit 1
  else
    POSITIONAL+=("$arg")
  fi
done

if [[ ${#POSITIONAL[@]} -ne 2 ]]; then
  echo "ERROR: expected 2 positional arguments (<seller-alias|ecr-uri> <version>), got ${#POSITIONAL[@]}." >&2
  usage
  exit 1
fi

RAW_TARGET="${POSITIONAL[0]}"
VERSION="${POSITIONAL[1]}"

SEMVER_RE='^(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)(-[0-9A-Za-z-]+(\.[0-9A-Za-z-]+)*)?$'
if [[ "$VERSION" == "latest" || ! "$VERSION" =~ $SEMVER_RE ]]; then
  echo "ERROR: AWS Marketplace requires an immutable 3-part SemVer tag (e.g. 1.0.1); got '$VERSION'." >&2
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
    SELLER_SEG="${SEGMENTS[1]}"
    if [[ ${#SELLER_SEG} -lt 2 || ! "$SELLER_SEG" =~ $ALIAS_RE ]]; then
      echo "ERROR: invalid seller alias segment '$SELLER_SEG' in '$RAW_TARGET'." >&2
      exit 1
    fi
    ECR_PREFIX="${HOST_SEG}/${SELLER_SEG}"
  elif [[ ${#SEGMENTS[@]} -eq 3 && "${SEGMENTS[2]}" == "bedrock-guard" ]]; then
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
cd "${REPO_ROOT}"

CANDIDATE_DIR="${BG_CANDIDATE_DIR:-/tmp/bedrock-guard-candidate-${VERSION}}"
RELEASE_SNAPSHOT_FILE="${CANDIDATE_DIR}/prepared-release-snapshot.json"

# 0a. Verify full destination image URI across all manifests + rendered Helm & record pre-test file hashes + base Git HEAD
RECORD_ARGS=(
  record
  --snapshot-file "${RELEASE_SNAPSHOT_FILE}"
  --expected-version "${VERSION}"
  --expected-image-uri "${IMAGE_URI}"
  --expected-chart-oci-prefix "${CHART_OCI_PREFIX}"
)
if [[ "$NO_GIT_PUSH" == "true" ]]; then
  RECORD_ARGS+=(--no-git-push)
fi
python3 ./scripts/release-state-guard.py "${RECORD_ARGS[@]}"

# 0b. Pin GOTOOLCHAIN to go.mod toolchain and verify binary version + full race-detector test suite
GO_MOD_VER="$(awk '$1=="go"{print $2; exit}' go.mod)"
test -n "${GO_MOD_VER}"
export GOTOOLCHAIN="go${GO_MOD_VER}"
test "$(go run ./cmd/bedrock-guard -version)" = "bedrock-guard v${VERSION}"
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
  docker login --username AWS --password-stdin "${REGISTRY_HOST}"
aws ecr get-login-password --region us-east-1 | \
  helm registry login --username AWS --password-stdin "${REGISTRY_HOST}"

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
  --build-arg RELEASE_VERSION="${VERSION}" \
  --metadata-file "${CANDIDATE_DIR}/build-metadata.json" \
  -t "${STAGING_IMAGE_REPO}:${VERSION}-candidate" \
  --push .
CANDIDATE_BUILD_DIGEST="$(jq -r '.["containerimage.digest"]' "${CANDIDATE_DIR}/build-metadata.json")"
test -n "${CANDIDATE_BUILD_DIGEST}"
test "${CANDIDATE_BUILD_DIGEST}" != "null"

./scripts/verify-release-artifacts.sh \
  --manifest-uri "${STAGING_IMAGE_REPO}@${CANDIDATE_BUILD_DIGEST}" \
  --expected-version "${VERSION}" \
  --expected-image-uri "${IMAGE_URI}" \
  --expected-index-digest "${CANDIDATE_BUILD_DIGEST}" \
  --save-candidate-file "${CANDIDATE_DIR}/candidate-attestation.json" \
  --out-dir "${CANDIDATE_DIR}"

# 3. Confirm Marketplace destination tag is confirmed absent, recheck recorded release hashes + base HEAD, then promote exact index + saved .tgz
./scripts/verify-release-artifacts.sh \
  --check-tag-unused "${IMAGE_URI}" \
  --expected-version "${VERSION}" \
  --expected-image-uri "${IMAGE_URI}" \
  --chart-tgz "${CANDIDATE_DIR}/bedrock-guard-${VERSION}.tgz" \
  --out-dir "${CANDIDATE_DIR}/prepush-check" \
  --skip-govulncheck --skip-trivy
python3 ./scripts/release-state-guard.py verify-pre-promote \
  --snapshot-file "${RELEASE_SNAPSHOT_FILE}"

# Verify staging index contains ONLY linux/amd64 and linux/arm64 image manifests (zero OCI attestations) before Marketplace push
docker buildx imagetools inspect --raw "${STAGING_IMAGE_REPO}@${CANDIDATE_BUILD_DIGEST}" | python3 -c '
import json, sys
doc = json.load(sys.stdin)
manifests = doc.get('manifests') or []
plats = sorted(f"{m.get('platform',{}).get('os','')}/{m.get('platform',{}).get('architecture','')}" for m in manifests)
bad = [m for m in manifests if m.get('artifactType') or 'attestation' in str(m.get('annotations',{})) or m.get('platform',{}).get('os') == 'unknown']
if bad or plats != ['linux/amd64', 'linux/arm64'] or len(manifests) != 2:
    raise SystemExit(f'FATAL: staging index must contain only linux/amd64 + linux/arm64 image manifests; got plats={plats} bad={len(bad)}')
print('    OK: staging index verified attestation-free:', plats)
'

docker buildx imagetools create \
  -t "${IMAGE_URI}" \
  "${STAGING_IMAGE_REPO}@${CANDIDATE_BUILD_DIGEST}"
helm push "${CANDIDATE_DIR}/bedrock-guard-${VERSION}.tgz" \
  "${CHART_OCI_PREFIX}"

# 4. Verify the delivered Marketplace tag & pulled OCI chart layer against the saved pre-promotion candidate attestation
./scripts/verify-release-artifacts.sh \
  --require-candidate-digests \
  --verify-delivered-tag \
  --from-candidate-file "${CANDIDATE_DIR}/candidate-attestation.json" \
  --expected-image-uri "${IMAGE_URI}" \
  --manifest-uri "${IMAGE_URI}" \
  --chart-oci-uri "${CHART_OCI_PREFIX}/bedrock-guard" \
  --out-dir "${CANDIDATE_DIR}/verified"

# 5. Verify exact staged snapshot against recorded pre-test hashes, commit ONLY the 6 release paths on main, push, and verify remote tip
python3 ./scripts/release-state-guard.py commit-and-push \
  --snapshot-file "${RELEASE_SNAPSHOT_FILE}"
