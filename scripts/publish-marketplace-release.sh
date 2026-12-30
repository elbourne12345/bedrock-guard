#!/usr/bin/env bash
set -euo pipefail

# publish-marketplace-release.sh
# Fail-fast AWS Marketplace release publication pipeline for an already-prepared release tree:
#   0. When publishing with default Git behavior (unless --no-git-push), verifies BEFORE any
#      build or registry promotion that the checkout is at the repository root on branch 'main',
#      based on the live 'origin/main' tip, with zero pre-staged index entries and zero unrelated
#      or untracked files outside the 6 release files (aborting without altering operator work).
#      Then verifies compiled binary version and full Go race-detector test suite.
#   1. Authenticates Docker & Helm to Seller private staging ECR and AWS Marketplace ECR.
#   2. Builds multi-arch candidate into staging with BuildKit --metadata-file and qualifies
#      both child platform digests + per-platform Trivy/SBOMs + single Helm .tgz (--save-candidate-file).
#   3. Verifies Marketplace destination tag is confirmed unused (--check-tag-unused), then promotes
#      the exact tested OCI index by digest (imagetools create) and saved Helm .tgz (helm push).
#   4. Verifies delivered Marketplace tag & OCI chart layer against saved candidate-attestation.json.
#   5. Commits ONLY the 6 expected release files on 'main', pushes refs/heads/main to origin,
#      and verifies the live remote origin/main tip equals the release commit (unless --no-git-push).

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

RELEASE_PATHS=(
  VERSION
  cmd/bedrock-guard/main.go
  deploy/cloudformation/fargate.yaml
  deploy/helm/bedrock-guard/Chart.yaml
  deploy/helm/bedrock-guard/values.yaml
  deploy/terraform/main.tf
)

# 0a. Preflight default Git publication state BEFORE any build or immutable registry promotion
if [[ "$NO_GIT_PUSH" != "true" ]]; then
  if [[ -n "$(git rev-parse --show-prefix)" ]]; then
    echo "FATAL: run release publication from the repository root" >&2
    exit 1
  fi
  CURRENT_BRANCH="$(git symbolic-ref --quiet --short HEAD || true)"
  if [[ "${CURRENT_BRANCH}" != "main" ]]; then
    echo "FATAL: default Git release publication requires branch 'main' (current: '${CURRENT_BRANCH:-detached-HEAD}'); aborting without altering work" >&2
    exit 1
  fi
  LOCAL_HEAD_SHA="$(git rev-parse --verify HEAD)"
  if ! LS_REMOTE_MAIN="$(git ls-remote --exit-code --heads origin refs/heads/main 2>&1)"; then
    echo "FATAL: failed to resolve live origin/main before publication: ${LS_REMOTE_MAIN}" >&2
    exit 1
  fi
  REMOTE_MAIN_SHA="$(printf '%s\n' "${LS_REMOTE_MAIN}" | awk 'NR==1 {print $1}')"
  if [[ -z "${REMOTE_MAIN_SHA}" || "${LOCAL_HEAD_SHA}" != "${REMOTE_MAIN_SHA}" ]]; then
    echo "FATAL: local HEAD (${LOCAL_HEAD_SHA}) is not based on current origin/main (${REMOTE_MAIN_SHA:-missing}); aborting without altering work" >&2
    exit 1
  fi
  if git show-ref --verify --quiet refs/remotes/origin/main; then
    TRACKING_MAIN_SHA="$(git rev-parse --verify refs/remotes/origin/main)"
    if [[ "${LOCAL_HEAD_SHA}" != "${TRACKING_MAIN_SHA}" ]]; then
      echo "FATAL: local HEAD (${LOCAL_HEAD_SHA}) disagrees with refs/remotes/origin/main (${TRACKING_MAIN_SHA}); aborting without altering work" >&2
      exit 1
    fi
  fi
  python3 - "${RELEASE_PATHS[@]}" <<'PY'
import subprocess, sys
allowed = set(sys.argv[1:])
raw = subprocess.check_output(["git", "status", "--porcelain=v1", "-z", "-uall"])
entries = [e for e in raw.decode("utf-8", errors="surrogateescape").split(chr(0)) if e]
if not entries:
    raise SystemExit("FATAL: no prepared release file changes found in working tree (run prepare-marketplace-release.sh first)")
i = 0
while i < len(entries):
    rec = entries[i]
    xy, path = rec[:2], rec[3:]
    i += 1
    if xy[0] in ("R", "C") and i < len(entries):
        i += 1
    if xy == "??":
        raise SystemExit(f"FATAL: untracked file '{path}' present in working tree; aborting without altering work")
    if xy[0] != " ":
        raise SystemExit(f"FATAL: pre-existing staged/index change '{xy} {path}' detected; aborting without altering index")
    if path not in allowed or xy[1] != "M":
        raise SystemExit(f"FATAL: unrelated working tree change '{xy} {path}' outside the 6 release files; aborting")
PY
fi

# 0b. Verify binary version and full race-detector test suite on the prepared tree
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
CANDIDATE_DIR="${BG_CANDIDATE_DIR:-/tmp/bedrock-guard-candidate-${VERSION}}"
mkdir -p "${CANDIDATE_DIR}"
if docker buildx inspect bg-mp-builder >/dev/null 2>&1; then
  docker buildx use bg-mp-builder
else
  docker buildx create --use --name bg-mp-builder
fi
docker buildx build --platform linux/amd64,linux/arm64 \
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
  --expected-index-digest "${CANDIDATE_BUILD_DIGEST}" \
  --save-candidate-file "${CANDIDATE_DIR}/candidate-attestation.json" \
  --out-dir "${CANDIDATE_DIR}"

# 3. Confirm Marketplace destination tag is confirmed absent, then promote the EXACT tested index by digest + saved .tgz archive
./scripts/verify-release-artifacts.sh \
  --check-tag-unused "${IMAGE_URI}" \
  --expected-version "${VERSION}" \
  --chart-tgz "${CANDIDATE_DIR}/bedrock-guard-${VERSION}.tgz" \
  --out-dir "${CANDIDATE_DIR}/prepush-check" \
  --skip-govulncheck --skip-trivy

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
  --manifest-uri "${IMAGE_URI}" \
  --chart-oci-uri "${CHART_OCI_PREFIX}/bedrock-guard" \
  --out-dir "${CANDIDATE_DIR}/verified"

# 5. Commit ONLY the 6 synchronized release files on main, push refs/heads/main, and verify live remote tip equals release commit
if [[ "$NO_GIT_PUSH" != "true" ]]; then
  if [[ "$(git symbolic-ref --quiet --short HEAD || true)" != "main" ]]; then
    echo "FATAL: refusing to commit release pin outside branch 'main'" >&2
    exit 1
  fi
  if [[ -n "$(git diff --cached --name-only)" ]]; then
    echo "FATAL: unexpected pre-staged changes in Git index before release commit" >&2
    exit 1
  fi
  git add -- "${RELEASE_PATHS[@]}"
  git commit --only -m "chore(release): pin AWS Marketplace ECR image URI for v${VERSION}" -- "${RELEASE_PATHS[@]}"
  RELEASE_COMMIT_SHA="$(git rev-parse --verify HEAD)"
  git push origin refs/heads/main:refs/heads/main
  REMOTE_TIP_SHA="$(git ls-remote --exit-code --heads origin refs/heads/main | awk 'NR==1 {print $1}')"
  if [[ "${REMOTE_TIP_SHA}" != "${RELEASE_COMMIT_SHA}" ]]; then
    echo "FATAL: remote origin/main tip (${REMOTE_TIP_SHA:-empty}) does not equal release commit (${RELEASE_COMMIT_SHA})" >&2
    exit 1
  fi
fi
