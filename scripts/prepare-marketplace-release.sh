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

def extract_or_rewrite_top_level_image(vals_text: str, new_repo=None, new_tag=None):
    lines = vals_text.splitlines(keepends=True)
    top_indices = []
    image_headers = []
    for idx, line in enumerate(lines):
        stripped = line.strip()
        if not stripped or stripped.startswith("#"):
            continue
        leading = len(line) - len(line.lstrip(" "))
        if line.startswith("\t") or line[leading:].startswith("\t"):
            raise SystemExit("ERROR: tab indentation is not allowed in deploy/helm/bedrock-guard/values.yaml")
        if leading == 0:
            top_indices.append(idx)
            if re.match(r"^image[ \t]*:", line):
                if not re.match(r"^image:[ \t]*(?:#.*)?\r?\n?$", line):
                    raise SystemExit("ERROR: top-level 'image:' in deploy/helm/bedrock-guard/values.yaml must be a block mapping")
                image_headers.append(idx)

    if len(image_headers) != 1:
        raise SystemExit(
            f"ERROR: expected exactly one top-level 'image:' mapping in deploy/helm/bedrock-guard/values.yaml (found {len(image_headers)})"
        )

    img_hdr = image_headers[0]
    hdr_pos = top_indices.index(img_hdr)
    img_end = top_indices[hdr_pos + 1] if hdr_pos + 1 < len(top_indices) else len(lines)

    child_indent = None
    direct_children = []
    for idx in range(img_hdr + 1, img_end):
        line = lines[idx]
        stripped = line.strip()
        if not stripped or stripped.startswith("#"):
            continue
        indent = len(line) - len(line.lstrip(" "))
        if child_indent is None:
            if indent <= 0:
                raise SystemExit("ERROR: malformed indentation under top-level 'image:' in deploy/helm/bedrock-guard/values.yaml")
            child_indent = indent
        elif indent < child_indent:
            raise SystemExit("ERROR: inconsistent indentation under top-level 'image:' in deploy/helm/bedrock-guard/values.yaml")
        if indent == child_indent:
            direct_children.append(idx)

    if child_indent is None:
        raise SystemExit("ERROR: top-level 'image:' mapping in deploy/helm/bedrock-guard/values.yaml is empty")

    pad = " " * child_indent
    repo_re = re.compile(rf"^({pad}repository:[ \t]+)(\S+)([ \t]*(?:#.*)?\r?\n?)$")
    tag_re = re.compile(rf'^({pad}tag:[ \t]+)"([^"]+)"([ \t]*(?:#.*)?\r?\n?)$')
    key_probe_re = re.compile(rf"^{pad}(repository|tag)\b")

    repo_hits = []
    tag_hits = []
    for idx in direct_children:
        line = lines[idx]
        m_probe = key_probe_re.match(line)
        if not m_probe:
            continue
        key_name = m_probe.group(1)
        if key_name == "repository":
            m_r = repo_re.match(line)
            if not m_r:
                raise SystemExit("ERROR: malformed image.repository entry in deploy/helm/bedrock-guard/values.yaml")
            repo_hits.append((idx, m_r))
        elif key_name == "tag":
            m_t = tag_re.match(line)
            if not m_t:
                raise SystemExit("ERROR: malformed image.tag entry in deploy/helm/bedrock-guard/values.yaml")
            tag_hits.append((idx, m_t))

    if len(repo_hits) != 1 or len(tag_hits) != 1:
        raise SystemExit("ERROR: failed to match unique image.repository and image.tag under top-level 'image:' in deploy/helm/bedrock-guard/values.yaml")

    repo_idx, repo_m = repo_hits[0]
    tag_idx, tag_m = tag_hits[0]
    if new_repo is None and new_tag is None:
        return repo_m.group(2), tag_m.group(2), vals_text

    out_lines = list(lines)
    out_lines[repo_idx] = f"{repo_m.group(1)}{new_repo}{repo_m.group(3)}"
    out_lines[tag_idx] = f'{tag_m.group(1)}"{new_tag}"{tag_m.group(3)}'
    return new_repo, new_tag, "".join(out_lines)

# 1. deploy/cloudformation/fargate.yaml
cfn = cfn_path.read_text(encoding="utf-8")
cfn_pat = r'(ContainerImageUri:\n[ \t]+Type:[ \t]+String\n[ \t]+Default:[ \t]+)"([^"]+)"'
if len(re.findall(r'(?m)^[ \t]*ContainerImageUri:[ \t]*$', cfn)) != 1 or len(re.findall(cfn_pat, cfn)) != 1:
    raise SystemExit("ERROR: failed to match unique ContainerImageUri default in deploy/cloudformation/fargate.yaml")
cfn_new, n_cfn = re.subn(cfn_pat, rf'\1"{image_uri}"', cfn, count=1)
if n_cfn != 1:
    raise SystemExit("ERROR: failed to update ContainerImageUri default in deploy/cloudformation/fargate.yaml")

# 2. deploy/helm/bedrock-guard/Chart.yaml (strictly top-level column-0 keys)
chart = chart_path.read_text(encoding="utf-8")
cver_pat = r'(?m)^version:[ \t]+(\S+)([ \t]*(?:#.*)?)$'
capp_pat = r'(?m)^appVersion:[ \t]+"([^"]+)"([ \t]*(?:#.*)?)$'
if (
    len(re.findall(r'(?m)^version\b', chart)) != 1
    or len(re.findall(r'(?m)^appVersion\b', chart)) != 1
    or len(re.findall(cver_pat, chart)) != 1
    or len(re.findall(capp_pat, chart)) != 1
):
    raise SystemExit("ERROR: failed to match unique top-level version/appVersion in deploy/helm/bedrock-guard/Chart.yaml")
chart_new, n_ver = re.subn(cver_pat, rf'version: {version}\2', chart, count=1)
chart_new, n_app = re.subn(capp_pat, rf'appVersion: "{version}"\2', chart_new, count=1)
if n_ver != 1 or n_app != 1:
    raise SystemExit("ERROR: failed to update version/appVersion in deploy/helm/bedrock-guard/Chart.yaml")

# 3. deploy/helm/bedrock-guard/values.yaml (strictly top-level image.repository and image.tag)
vals = vals_path.read_text(encoding="utf-8")
_, _, vals_new = extract_or_rewrite_top_level_image(vals, image_repo, version)

# 4. deploy/terraform/main.tf
tf = tf_path.read_text(encoding="utf-8")
tf_pat = r'(variable[ \t]+"marketplace_ecr_image_uri"[ \t]+\{[^}]*?\bdefault[ \t]+=[ \t]+)"([^"]+)"'
if len(re.findall(r'variable[ \t]+"marketplace_ecr_image_uri"', tf)) != 1 or len(re.findall(tf_pat, tf)) != 1:
    raise SystemExit("ERROR: failed to match unique marketplace_ecr_image_uri default in deploy/terraform/main.tf")
tf_new, n_tf = re.subn(tf_pat, rf'\1"{image_uri}"', tf, count=1)
if n_tf != 1:
    raise SystemExit("ERROR: failed to update marketplace_ecr_image_uri default in deploy/terraform/main.tf")

# Cross-verify rendered coordinates agree across all four manifests before committing writes.
m_cfn = re.findall(cfn_pat, cfn_new)
m_cver = re.findall(cver_pat, chart_new)
m_capp = re.findall(capp_pat, chart_new)
v_repo, v_tag, _ = extract_or_rewrite_top_level_image(vals_new)
m_tf = re.findall(tf_pat, tf_new)

if not (len(m_cfn) == 1 and len(m_cver) == 1 and len(m_capp) == 1 and len(m_tf) == 1):
    raise SystemExit("ERROR: post-transform coordinate verification failed to parse unique rendered manifests")

helm_uri = f"{v_repo}:{v_tag}"
if not (m_cfn[0][1] == image_uri and m_tf[0][1] == image_uri and helm_uri == image_uri):
    raise SystemExit(
        f"ERROR: rendered image URI mismatch across manifests: cfn={m_cfn[0][1]} helm={helm_uri} tf={m_tf[0][1]}"
    )
if not (m_cver[0][0] == version and m_capp[0][0] == version):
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
