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

ver_path = root / "VERSION"
main_go_path = root / "cmd/bedrock-guard/main.go"
cfn_path = root / "deploy/cloudformation/fargate.yaml"
chart_path = root / "deploy/helm/bedrock-guard/Chart.yaml"
vals_path = root / "deploy/helm/bedrock-guard/values.yaml"
tf_path = root / "deploy/terraform/main.tf"

targets = [ver_path, main_go_path, cfn_path, chart_path, vals_path, tf_path]
for p in targets:
    if not p.is_file() or p.is_symlink():
        raise SystemExit(f"ERROR: required release file missing or not a regular file: {p}")

YAML_SIMPLE_ESCAPES = {
    "\\": "\\",
    '"': '"',
    "/": "/",
    "a": "\x07",
    "b": "\x08",
    "t": "\t",
    "\t": "\t",
    "n": "\n",
    "v": "\x0b",
    "f": "\x0c",
    "r": "\r",
    "e": "\x1b",
    " ": " ",
    "0": "\x00",
    "N": "\u0085",
    "_": "\u00a0",
    "L": "\u2028",
    "P": "\u2029",
}

def decode_yaml_mapping_key(rest: str, label: str):
    """Decodes a YAML block-mapping key at a known indentation level.
    Returns (decoded_key, is_canonical_plain) or raises SystemExit on invalid/complex syntax."""
    if not rest or rest[0] in ("{", "[", "?", "!", "&", "*"):
        raise SystemExit(f"ERROR: unsupported complex, tagged, anchored, or flow YAML syntax in {label}: {rest!r}")

    if rest[0] == '"':
        buf = []
        i = 1
        n = len(rest)
        closed = False
        while i < n:
            ch = rest[i]
            if ch == '"':
                closed = True
                i += 1
                break
            if ch == "\\":
                i += 1
                if i >= n:
                    raise SystemExit(f"ERROR: unterminated escape in double-quoted YAML key in {label}")
                esc = rest[i]
                if esc in YAML_SIMPLE_ESCAPES:
                    buf.append(YAML_SIMPLE_ESCAPES[esc])
                    i += 1
                elif esc == "x" and i + 2 < n:
                    try:
                        buf.append(chr(int(rest[i + 1 : i + 3], 16)))
                    except ValueError:
                        raise SystemExit(f"ERROR: invalid \\x escape in YAML key in {label}")
                    i += 3
                elif esc == "u" and i + 4 < n:
                    try:
                        buf.append(chr(int(rest[i + 1 : i + 5], 16)))
                    except ValueError:
                        raise SystemExit(f"ERROR: invalid \\u escape in YAML key in {label}")
                    i += 5
                elif esc == "U" and i + 8 < n:
                    try:
                        buf.append(chr(int(rest[i + 1 : i + 9], 16)))
                    except ValueError:
                        raise SystemExit(f"ERROR: invalid \\U escape in YAML key in {label}")
                    i += 9
                else:
                    raise SystemExit(f"ERROR: unsupported escape \\{esc} in double-quoted YAML key in {label}")
            else:
                buf.append(ch)
                i += 1
        if not closed:
            raise SystemExit(f"ERROR: unterminated double-quoted YAML key in {label}")
        tail = rest[i:]
        m_tail = re.match(r"^[ \t]*:(?:[ \t].*)?$", tail)
        if not m_tail:
            raise SystemExit(f"ERROR: malformed mapping separator after double-quoted YAML key in {label}")
        return "".join(buf), False

    if rest[0] == "'":
        buf = []
        i = 1
        n = len(rest)
        closed = False
        while i < n:
            ch = rest[i]
            if ch == "'":
                if i + 1 < n and rest[i + 1] == "'":
                    buf.append("'")
                    i += 2
                else:
                    closed = True
                    i += 1
                    break
            else:
                buf.append(ch)
                i += 1
        if not closed:
            raise SystemExit(f"ERROR: unterminated single-quoted YAML key in {label}")
        tail = rest[i:]
        if not re.match(r"^[ \t]*:(?:[ \t].*)?$", tail):
            raise SystemExit(f"ERROR: malformed mapping separator after single-quoted YAML key in {label}")
        return "".join(buf), False

    m_plain = re.match(r"^([^:#\r\n]+?):(?:[ \t].*)?$", rest)
    if not m_plain:
        raise SystemExit(f"ERROR: expected YAML mapping key at indentation level in {label}: {rest!r}")
    raw_token = m_plain.group(1)
    key = raw_token.rstrip(" \t")
    if not key or key == "<<" or any(c in key for c in ('"', "'")):
        raise SystemExit(f"ERROR: unsupported or merge YAML key {raw_token!r} in {label}")
    is_canonical = (key == raw_token)
    return key, is_canonical

def check_yaml_no_tabs_or_multidoc(lines, label: str):
    for line in lines:
        raw_no_nl = line.rstrip("\r\n")
        stripped = raw_no_nl.strip(" \t")
        if not stripped or stripped.startswith("#"):
            continue
        if len(raw_no_nl) - len(raw_no_nl.lstrip(" \t")) != len(raw_no_nl) - len(raw_no_nl.lstrip(" ")):
            raise SystemExit(f"ERROR: tab indentation is not allowed in {label}")
        if raw_no_nl == stripped and (
            stripped in ("---", "...")
            or stripped.startswith("--- ")
            or stripped.startswith("... ")
            or stripped.startswith("%")
        ):
            raise SystemExit(f"ERROR: multi-document YAML markers or directives are not supported in {label}")

def extract_or_rewrite_top_level_image(vals_text: str, new_repo=None, new_tag=None):
    label = "deploy/helm/bedrock-guard/values.yaml"
    lines = vals_text.splitlines(keepends=True)
    check_yaml_no_tabs_or_multidoc(lines, label)

    top_entries = []  # (idx, key, is_canonical)
    seen_top_keys = set()
    for idx, line in enumerate(lines):
        raw_no_nl = line.rstrip("\r\n")
        stripped = raw_no_nl.strip(" ")
        if not stripped or stripped.startswith("#"):
            continue
        indent = len(raw_no_nl) - len(raw_no_nl.lstrip(" "))
        if indent == 0:
            if stripped == "-" or stripped.startswith("- ") or stripped.startswith("-\t"):
                if not top_entries:
                    raise SystemExit(f"ERROR: top-level sequence is invalid in {label}")
                continue
            key, is_canonical = decode_yaml_mapping_key(raw_no_nl, label)
            if key in seen_top_keys:
                raise SystemExit(f"ERROR: duplicate top-level YAML key '{key}' in {label}")
            seen_top_keys.add(key)
            top_entries.append((idx, key, is_canonical))

    image_entries = [(idx, is_can) for idx, key, is_can in top_entries if key == "image"]
    if len(image_entries) != 1:
        raise SystemExit(f"ERROR: expected exactly one top-level 'image:' mapping in {label} (found {len(image_entries)})")

    img_hdr, img_canonical = image_entries[0]
    if not img_canonical or not re.match(r"^image:[ \t]*(?:#.*)?\r?\n?$", lines[img_hdr]):
        raise SystemExit(f"ERROR: top-level 'image:' in {label} must be an unquoted block mapping header")

    top_indices = [idx for idx, _, _ in top_entries]
    hdr_pos = top_indices.index(img_hdr)
    img_end = top_indices[hdr_pos + 1] if hdr_pos + 1 < len(top_indices) else len(lines)

    child_indent = None
    direct_children = []
    for idx in range(img_hdr + 1, img_end):
        raw_no_nl = lines[idx].rstrip("\r\n")
        stripped = raw_no_nl.strip(" ")
        if not stripped or stripped.startswith("#"):
            continue
        indent = len(raw_no_nl) - len(raw_no_nl.lstrip(" "))
        if child_indent is None:
            if indent <= 0:
                raise SystemExit(f"ERROR: malformed indentation under top-level 'image:' in {label}")
            child_indent = indent
        elif indent < child_indent:
            raise SystemExit(f"ERROR: inconsistent indentation under top-level 'image:' in {label}")
        if indent == child_indent:
            if stripped == "-" or stripped.startswith("- ") or stripped.startswith("-\t"):
                if not direct_children:
                    raise SystemExit(f"ERROR: sequence directly under 'image:' is invalid in {label}")
                continue
            direct_children.append(idx)

    if child_indent is None:
        raise SystemExit(f"ERROR: top-level 'image:' mapping in {label} is empty")

    pad = " " * child_indent
    repo_re = re.compile(rf"^({pad}repository:[ \t]+)(\S+)([ \t]*(?:#.*)?\r?\n?)$")
    tag_re = re.compile(rf'^({pad}tag:[ \t]+)"([^"]+)"([ \t]*(?:#.*)?\r?\n?)$')

    seen_child_keys = set()
    repo_hits = []
    tag_hits = []
    for idx in direct_children:
        line = lines[idx]
        rest = line.rstrip("\r\n")[child_indent:]
        ckey, c_canonical = decode_yaml_mapping_key(rest, f"{label} (image)")
        if ckey in seen_child_keys:
            raise SystemExit(f"ERROR: duplicate YAML key 'image.{ckey}' in {label}")
        seen_child_keys.add(ckey)

        if ckey == "repository":
            m_r = repo_re.match(line) if c_canonical else None
            if not m_r:
                raise SystemExit(f"ERROR: image.repository must be a canonical unquoted scalar in {label}")
            repo_hits.append((idx, m_r))
        elif ckey == "tag":
            m_t = tag_re.match(line) if c_canonical else None
            if not m_t:
                raise SystemExit(f"ERROR: image.tag must be a canonical double-quoted string in {label}")
            tag_hits.append((idx, m_t))

    if len(repo_hits) != 1 or len(tag_hits) != 1:
        raise SystemExit(f"ERROR: failed to match unique image.repository and image.tag under top-level 'image:' in {label}")

    repo_idx, repo_m = repo_hits[0]
    tag_idx, tag_m = tag_hits[0]
    if new_repo is None and new_tag is None:
        return repo_m.group(2), tag_m.group(2), vals_text

    out_lines = list(lines)
    out_lines[repo_idx] = f"{repo_m.group(1)}{new_repo}{repo_m.group(3)}"
    out_lines[tag_idx] = f'{tag_m.group(1)}"{new_tag}"{tag_m.group(3)}'
    return new_repo, new_tag, "".join(out_lines)

def validate_unique_yaml_mapping_keys(text: str, target_indent: int, start_idx: int, end_idx: int, label: str):
    lines = text.splitlines(keepends=True)
    check_yaml_no_tabs_or_multidoc(lines, label)
    seen = {}
    for idx in range(start_idx, end_idx):
        raw_no_nl = lines[idx].rstrip("\r\n")
        stripped = raw_no_nl.strip(" ")
        if not stripped or stripped.startswith("#"):
            continue
        indent = len(raw_no_nl) - len(raw_no_nl.lstrip(" "))
        if indent == target_indent:
            if stripped == "-" or stripped.startswith("- ") or stripped.startswith("-\t"):
                if not seen:
                    raise SystemExit(f"ERROR: unexpected YAML sequence at indent {target_indent} in {label}")
                continue
            key, is_can = decode_yaml_mapping_key(raw_no_nl[target_indent:], label)
            if key in seen:
                raise SystemExit(f"ERROR: duplicate YAML key '{key}' in {label}")
            seen[key] = (idx, is_can)
    return seen

# 1. deploy/cloudformation/fargate.yaml
cfn = cfn_path.read_text(encoding="utf-8")
cfn_lines = cfn.splitlines(keepends=True)
cfn_top = validate_unique_yaml_mapping_keys(cfn, 0, 0, len(cfn_lines), "deploy/cloudformation/fargate.yaml")
if "Parameters" not in cfn_top or not cfn_top["Parameters"][1]:
    raise SystemExit("ERROR: missing canonical top-level Parameters mapping in deploy/cloudformation/fargate.yaml")
param_hdr = cfn_top["Parameters"][0]
cfn_top_idxs = sorted(idx for idx, _ in cfn_top.values())
param_pos = cfn_top_idxs.index(param_hdr)
param_end = cfn_top_idxs[param_pos + 1] if param_pos + 1 < len(cfn_top_idxs) else len(cfn_lines)
cfn_params = validate_unique_yaml_mapping_keys(cfn, 2, param_hdr + 1, param_end, "deploy/cloudformation/fargate.yaml (Parameters)")
if "ContainerImageUri" not in cfn_params or not cfn_params["ContainerImageUri"][1]:
    raise SystemExit("ERROR: missing canonical Parameters.ContainerImageUri in deploy/cloudformation/fargate.yaml")

cfn_pat = r'(ContainerImageUri:\n[ \t]+Type:[ \t]+String\n[ \t]+Default:[ \t]+)"([^"]+)"'
if len(re.findall(cfn_pat, cfn)) != 1:
    raise SystemExit("ERROR: failed to match unique ContainerImageUri default in deploy/cloudformation/fargate.yaml")
cfn_new, n_cfn = re.subn(cfn_pat, rf'\1"{image_uri}"', cfn, count=1)
if n_cfn != 1:
    raise SystemExit("ERROR: failed to update ContainerImageUri default in deploy/cloudformation/fargate.yaml")

# 2. deploy/helm/bedrock-guard/Chart.yaml (strictly top-level column-0 keys, rejecting quoted duplicates)
chart = chart_path.read_text(encoding="utf-8")
chart_lines = chart.splitlines(keepends=True)
chart_top = validate_unique_yaml_mapping_keys(chart, 0, 0, len(chart_lines), "deploy/helm/bedrock-guard/Chart.yaml")
if "version" not in chart_top or not chart_top["version"][1] or "appVersion" not in chart_top or not chart_top["appVersion"][1]:
    raise SystemExit("ERROR: missing canonical top-level version/appVersion in deploy/helm/bedrock-guard/Chart.yaml")

cver_pat = r'(?m)^version:[ \t]+(\S+)([ \t]*(?:#.*)?)$'
capp_pat = r'(?m)^appVersion:[ \t]+"([^"]+)"([ \t]*(?:#.*)?)$'
if len(re.findall(cver_pat, chart)) != 1 or len(re.findall(capp_pat, chart)) != 1:
    raise SystemExit("ERROR: failed to match unique top-level version/appVersion in deploy/helm/bedrock-guard/Chart.yaml")
chart_new, n_ver = re.subn(cver_pat, rf'version: {version}\2', chart, count=1)
chart_new, n_app = re.subn(capp_pat, rf'appVersion: "{version}"\2', chart_new, count=1)
if n_ver != 1 or n_app != 1:
    raise SystemExit("ERROR: failed to update version/appVersion in deploy/helm/bedrock-guard/Chart.yaml")

# 3. deploy/helm/bedrock-guard/values.yaml (strictly top-level image.repository and image.tag, rejecting quoted duplicates)
vals = vals_path.read_text(encoding="utf-8")
_, _, vals_new = extract_or_rewrite_top_level_image(vals, image_repo, version)

# 4. deploy/terraform/main.tf
tf = tf_path.read_text(encoding="utf-8")
tf_pat = r'(variable[ \t]+"marketplace_ecr_image_uri"[ \t]+\{[^}]*?\bdefault[ \t]+=[ \t]+)"([^"]+)"'
if len(re.findall(r'variable[ \t]+["\']marketplace_ecr_image_uri["\']', tf)) != 1 or len(re.findall(tf_pat, tf)) != 1:
    raise SystemExit("ERROR: failed to match unique marketplace_ecr_image_uri default in deploy/terraform/main.tf")
tf_new, n_tf = re.subn(tf_pat, rf'\1"{image_uri}"', tf, count=1)
if n_tf != 1:
    raise SystemExit("ERROR: failed to update marketplace_ecr_image_uri default in deploy/terraform/main.tf")

# 5. VERSION (canonical independent SemVer release pin)
semver_re = re.compile(r"^(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)(-[0-9A-Za-z-]+(\.[0-9A-Za-z-]+)*)?$")
ver_raw = ver_path.read_text(encoding="utf-8")
ver_lines = ver_raw.splitlines()
if len(ver_lines) != 1 or not semver_re.match(ver_lines[0].strip()):
    raise SystemExit("ERROR: VERSION must contain a single valid 3-part SemVer line")
ver_new = f"{version}\n"

# 6. cmd/bedrock-guard/main.go (binary version and embedded release banner)
main_go = main_go_path.read_text(encoding="utf-8")
ver_go_pat = r'(?m)^(\tversion[ \t]+=[ \t]+)"([^"]+)"$'
ban_go_pat = r'(?m)^(\treleaseBanner[ \t]+=[ \t]+)"bedrock-guard v([^"]+)"$'
if len(re.findall(ver_go_pat, main_go)) != 1 or len(re.findall(ban_go_pat, main_go)) != 1:
    raise SystemExit("ERROR: failed to match unique version and releaseBanner definitions in cmd/bedrock-guard/main.go")
main_go_new, n_gv = re.subn(ver_go_pat, rf'\1"{version}"', main_go, count=1)
main_go_new, n_gb = re.subn(ban_go_pat, rf'\1"bedrock-guard v{version}"', main_go_new, count=1)
if n_gv != 1 or n_gb != 1:
    raise SystemExit("ERROR: failed to update version/releaseBanner in cmd/bedrock-guard/main.go")

# Cross-verify rendered coordinates agree across all six release files before committing writes.
m_cfn = re.findall(cfn_pat, cfn_new)
m_cver = re.findall(cver_pat, chart_new)
m_capp = re.findall(capp_pat, chart_new)
v_repo, v_tag, _ = extract_or_rewrite_top_level_image(vals_new)
m_tf = re.findall(tf_pat, tf_new)
m_gv = re.findall(ver_go_pat, main_go_new)
m_gb = re.findall(ban_go_pat, main_go_new)

if not (
    len(m_cfn) == 1
    and len(m_cver) == 1
    and len(m_capp) == 1
    and len(m_tf) == 1
    and len(m_gv) == 1
    and len(m_gb) == 1
):
    raise SystemExit("ERROR: post-transform coordinate verification failed to parse unique rendered release files")

helm_uri = f"{v_repo}:{v_tag}"
if not (m_cfn[0][1] == image_uri and m_tf[0][1] == image_uri and helm_uri == image_uri):
    raise SystemExit(
        f"ERROR: rendered image URI mismatch across manifests: cfn={m_cfn[0][1]} helm={helm_uri} tf={m_tf[0][1]}"
    )
if not (m_cver[0][0] == version and m_capp[0][0] == version):
    raise SystemExit("ERROR: rendered Chart.yaml version/appVersion mismatch")
if not (ver_new.strip() == version and m_gv[0][1] == version and m_gb[0][1] == version):
    raise SystemExit("ERROR: rendered VERSION or cmd/bedrock-guard/main.go version mismatch")

if not dry_run:
    updates = [
        (ver_path, ver_raw, ver_new),
        (main_go_path, main_go, main_go_new),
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
echo "  Binary Ver    : bedrock-guard v${VERSION}"
echo "  Dry Run       : ${DRY_RUN}"
echo ""

if [[ "$DRY_RUN" == "false" ]]; then
  echo "Verified & synchronized release files:"
  echo "  - VERSION"
  echo "  - cmd/bedrock-guard/main.go"
  echo "  - deploy/cloudformation/fargate.yaml"
  echo "  - deploy/helm/bedrock-guard/Chart.yaml"
  echo "  - deploy/helm/bedrock-guard/values.yaml"
  echo "  - deploy/terraform/main.tf"
  echo ""
fi

cat <<EOF
Next fail-fast release publication (run ./scripts/publish-marketplace-release.sh "${RAW_TARGET}" "${VERSION}", or execute this single fail-fast subshell from the repository root):

(
  set -euo pipefail

  RELEASE_PATHS=(
    VERSION
    cmd/bedrock-guard/main.go
    deploy/cloudformation/fargate.yaml
    deploy/helm/bedrock-guard/Chart.yaml
    deploy/helm/bedrock-guard/values.yaml
    deploy/terraform/main.tf
  )

  # 0a. Preflight default Git publication state BEFORE any build or immutable registry promotion
  if [[ -n "\$(git rev-parse --show-prefix)" ]]; then
    echo "FATAL: run release publication from the repository root" >&2
    exit 1
  fi
  CURRENT_BRANCH="\$(git symbolic-ref --quiet --short HEAD || true)"
  if [[ "\${CURRENT_BRANCH}" != "main" ]]; then
    echo "FATAL: default Git release publication requires branch 'main' (current: '\${CURRENT_BRANCH:-detached-HEAD}'); aborting without altering work" >&2
    exit 1
  fi
  LOCAL_HEAD_SHA="\$(git rev-parse --verify HEAD)"
  if ! LS_REMOTE_MAIN="\$(git ls-remote --exit-code --heads origin refs/heads/main 2>&1)"; then
    echo "FATAL: failed to resolve live origin/main before publication: \${LS_REMOTE_MAIN}" >&2
    exit 1
  fi
  REMOTE_MAIN_SHA="\$(printf '%s\n' "\${LS_REMOTE_MAIN}" | awk 'NR==1 {print \$1}')"
  if [[ -z "\${REMOTE_MAIN_SHA}" || "\${LOCAL_HEAD_SHA}" != "\${REMOTE_MAIN_SHA}" ]]; then
    echo "FATAL: local HEAD (\${LOCAL_HEAD_SHA}) is not based on current origin/main (\${REMOTE_MAIN_SHA:-missing}); aborting without altering work" >&2
    exit 1
  fi
  if git show-ref --verify --quiet refs/remotes/origin/main; then
    TRACKING_MAIN_SHA="\$(git rev-parse --verify refs/remotes/origin/main)"
    if [[ "\${LOCAL_HEAD_SHA}" != "\${TRACKING_MAIN_SHA}" ]]; then
      echo "FATAL: local HEAD (\${LOCAL_HEAD_SHA}) disagrees with refs/remotes/origin/main (\${TRACKING_MAIN_SHA}); aborting without altering work" >&2
      exit 1
    fi
  fi
  python3 - "\${RELEASE_PATHS[@]}" <<'PY'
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

  # 0b. Verify binary version and full race-detector test suite on the prepared tree
  test "\$(go run ./cmd/bedrock-guard -version)" = "bedrock-guard v${VERSION}"
  go test -race -count=1 ./...

  # 1. Authenticate Docker & Helm to Seller private staging ECR and AWS Marketplace ECR (us-east-1)
  SELLER_ACCOUNT_ID="\$(aws sts get-caller-identity --query Account --output text)"
  test -n "\${SELLER_ACCOUNT_ID}"
  STAGING_REGISTRY="\${SELLER_ACCOUNT_ID}.dkr.ecr.us-east-1.amazonaws.com"
  STAGING_IMAGE_REPO="\${STAGING_REGISTRY}/bedrock-guard-staging"
  if ! aws ecr describe-repositories --region us-east-1 --repository-names bedrock-guard-staging >/dev/null 2>&1; then
    aws ecr create-repository --region us-east-1 --repository-name bedrock-guard-staging >/dev/null
  fi
  aws ecr get-login-password --region us-east-1 | \\
    docker login --username AWS --password-stdin "\${STAGING_REGISTRY}"
  aws ecr get-login-password --region us-east-1 | \\
    docker login --username AWS --password-stdin ${REGISTRY_HOST}
  aws ecr get-login-password --region us-east-1 | \\
    helm registry login --username AWS --password-stdin ${REGISTRY_HOST}

  # 2. Build multi-arch candidate into Seller staging ECR, capture index digest from BuildKit --metadata-file,
  #    verify both child platform digests + per-platform Trivy/SBOMs, package Helm chart once, and save candidate-attestation.json
  CANDIDATE_DIR="\${BG_CANDIDATE_DIR:-/tmp/bedrock-guard-candidate-${VERSION}}"
  mkdir -p "\${CANDIDATE_DIR}"
  if docker buildx inspect bg-mp-builder >/dev/null 2>&1; then
    docker buildx use bg-mp-builder
  else
    docker buildx create --use --name bg-mp-builder
  fi
  docker buildx build --platform linux/amd64,linux/arm64 \\
    --build-arg RELEASE_VERSION=${VERSION} \\
    --metadata-file "\${CANDIDATE_DIR}/build-metadata.json" \\
    -t "\${STAGING_IMAGE_REPO}:${VERSION}-candidate" \\
    --push .
  CANDIDATE_BUILD_DIGEST="\$(jq -r '.["containerimage.digest"]' "\${CANDIDATE_DIR}/build-metadata.json")"
  test -n "\${CANDIDATE_BUILD_DIGEST}"
  test "\${CANDIDATE_BUILD_DIGEST}" != "null"

  ./scripts/verify-release-artifacts.sh \\
    --manifest-uri "\${STAGING_IMAGE_REPO}@\${CANDIDATE_BUILD_DIGEST}" \\
    --expected-version ${VERSION} \\
    --expected-index-digest "\${CANDIDATE_BUILD_DIGEST}" \\
    --save-candidate-file "\${CANDIDATE_DIR}/candidate-attestation.json" \\
    --out-dir "\${CANDIDATE_DIR}"

  # 3. Confirm Marketplace destination tag is confirmed absent, then promote the EXACT tested index by digest + saved .tgz archive
  ./scripts/verify-release-artifacts.sh \\
    --check-tag-unused "${IMAGE_URI}" \\
    --expected-version "${VERSION}" \\
    --chart-tgz "\${CANDIDATE_DIR}/bedrock-guard-${VERSION}.tgz" \\
    --out-dir "\${CANDIDATE_DIR}/prepush-check" \\
    --skip-govulncheck --skip-trivy

  docker buildx imagetools create \\
    -t "${IMAGE_URI}" \\
    "\${STAGING_IMAGE_REPO}@\${CANDIDATE_BUILD_DIGEST}"
  helm push "\${CANDIDATE_DIR}/bedrock-guard-${VERSION}.tgz" \\
    "${CHART_OCI_PREFIX}"

  # 4. Verify the delivered Marketplace tag & pulled OCI chart layer against the saved pre-promotion candidate attestation
  ./scripts/verify-release-artifacts.sh \\
    --require-candidate-digests \\
    --verify-delivered-tag \\
    --from-candidate-file "\${CANDIDATE_DIR}/candidate-attestation.json" \\
    --manifest-uri "${IMAGE_URI}" \\
    --chart-oci-uri "${CHART_OCI_PREFIX}/bedrock-guard" \\
    --out-dir "\${CANDIDATE_DIR}/verified"

  # 5. Commit ONLY the 6 synchronized release files on main, push refs/heads/main, and verify live remote tip equals release commit
  if [[ "\$(git symbolic-ref --quiet --short HEAD || true)" != "main" ]]; then
    echo "FATAL: refusing to commit release pin outside branch 'main'" >&2
    exit 1
  fi
  if [[ -n "\$(git diff --cached --name-only)" ]]; then
    echo "FATAL: unexpected pre-staged changes in Git index before release commit" >&2
    exit 1
  fi
  git add -- "\${RELEASE_PATHS[@]}"
  git commit --only -m "chore(release): pin AWS Marketplace ECR image URI for v${VERSION}" -- "\${RELEASE_PATHS[@]}"
  RELEASE_COMMIT_SHA="\$(git rev-parse --verify HEAD)"
  git push origin refs/heads/main:refs/heads/main
  REMOTE_TIP_SHA="\$(git ls-remote --exit-code --heads origin refs/heads/main | awk 'NR==1 {print \$1}')"
  if [[ "\${REMOTE_TIP_SHA}" != "\${RELEASE_COMMIT_SHA}" ]]; then
    echo "FATAL: remote origin/main tip (\${REMOTE_TIP_SHA:-empty}) does not equal release commit (\${RELEASE_COMMIT_SHA})" >&2
    exit 1
  fi
)
EOF
