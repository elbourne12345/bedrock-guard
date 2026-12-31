#!/usr/bin/env bash
set -euo pipefail

# verify-release-artifacts.sh
# Enforces TEST_PLAN.md Section 1 blocking release-artifact gates:
#   1. Checked-out release tree agreement: VERSION, cmd/bedrock-guard/main.go,
#      Chart.yaml (version & appVersion), values.yaml (image.tag), CloudFormation,
#      Terraform, and rendered Helm Deployment image tag MUST all match EXPECTED_VERSION
#      (plus optional --require-clean-git-commit for release workflows).
#   2. Fail-closed --check-tag-unused <uri>: ONLY accepts a confirmed OCI missing-tag
#      response; fails on existing tag, 401/403/unauthorized/denied, timeouts, DNS/TCP/TLS
#      errors, 429/5xx, missing CLI, or ambiguous errors.
#   3. govulncheck ./... == 0 reachable vulnerabilities.
#   4. Every platform in the target manifest list (or --amd64-image / --arm64-image)
#      contains a /bedrock-guard ELF binary whose e_machine (62 amd64 / 183 arm64) and
#      embedded version banner ('bedrock-guard v<EXPECTED_VERSION>') match.
#   5. Per-platform Trivy HIGH/CRITICAL scan (== 0 findings) and per-platform SPDX JSON
#      SBOM generated directly against each resolved child platform digest.
#   6. Saved candidate Helm chart archive (--chart-tgz) promotion & pulled OCI chart layer
#      (--chart-oci-uri) byte-for-byte comparison against independently supplied candidate
#      digests (--expected-index-digest and --expected-chart-sha256).

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
MANIFEST_URI=""
AMD64_IMAGE=""
ARM64_IMAGE=""
CHECK_TAG_UNUSED=""
EXPECTED_VERSION=""
EXPECTED_IMAGE_URI=""
EXPECTED_INDEX_DIGEST=""
EXPECTED_CHILD_DIGESTS_JSON=""
CANDIDATE_SOURCE_URI=""
SAVE_CANDIDATE_FILE=""
FROM_CANDIDATE_FILE=""
VERIFY_DELIVERED_TAG="false"
CHART_TGZ_INPUT=""
CHART_OCI_URI=""
EXPECTED_CHART_SHA256=""
REQUIRE_CANDIDATE_DIGESTS="false"
REQUIRE_CLEAN_GIT_COMMIT="false"
HELM_PLAIN_HTTP="false"
OUT_DIR="/tmp/bedrock-guard-release-gates"
SKIP_GOVULNCHECK="false"
SKIP_TRIVY="false"

usage() {
  cat >&2 <<EOF
Usage: $0 [options]
  --manifest-uri <uri>            Remote multi-arch manifest list URI ('<repo>:<ver>' for tag verification or '<repo>@sha256:<hex>' for digest-only candidate checks)
  --amd64-image <ref>             Local or remote linux/amd64 image reference
  --arm64-image <ref>             Local or remote linux/arm64 image reference
  --expected-version <ver>        Expected SemVer tag across binary, manifests, and Helm chart (defaults to ./VERSION)
  --expected-image-uri <uri>      Expected full destination image URI (<host>/<seller>/bedrock-guard:<ver>) across CloudFormation, Terraform, and rendered Helm
  --expected-index-digest <dig>   Expected sha256:<hex> digest of the multi-arch manifest index (from pre-promotion candidate build)
  --save-candidate-file <path>    Save verified pre-promotion candidate attestation JSON (index digest, child digests, chart .tgz & SHA-256)
  --from-candidate-file <path>    Load expected version, index digest, child digests, and chart SHA-256 from a saved candidate attestation JSON (implies --verify-delivered-tag)
  --verify-delivered-tag          Require --manifest-uri to carry the explicit ':<expected-version>' tag (rejects digest-only '@sha256:...' references)
  --chart-tgz <path>              Existing saved candidate bedrock-guard-<ver>.tgz archive to verify (skips repackaging)
  --chart-oci-uri <oci://...>     Remote OCI Helm chart URI (e.g. oci://.../charts/bedrock-guard) to pull & byte-compare
  --expected-chart-sha256 <dig>   Expected sha256:<hex> digest of the candidate/pulled Helm chart .tgz archive
  --require-candidate-digests     Require delivered ':<expected-version>' tag, --expected-index-digest, --chart-oci-uri, and --expected-chart-sha256 (or --chart-tgz)
  --require-clean-git-commit      Require a clean git working tree at HEAD matching --expected-version
  --helm-plain-http               Pass --plain-http to helm pull (for local loopback OCI registry testing)
  --check-tag-unused <uri>        Fail unless <uri> is confirmed absent by the registry (fails on auth/network/ambiguous errors)
  --out-dir <dir>                 Output directory for per-platform SBOMs, packaged Helm chart, and summary JSON
  --skip-govulncheck              Skip govulncheck (when already run in an earlier CI step)
  --skip-trivy                    Skip Trivy scan/SBOM
EOF
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --manifest-uri)
      MANIFEST_URI="$2"; shift 2 ;;
    --amd64-image)
      AMD64_IMAGE="$2"; shift 2 ;;
    --arm64-image)
      ARM64_IMAGE="$2"; shift 2 ;;
    --expected-version)
      EXPECTED_VERSION="$2"; shift 2 ;;
    --expected-image-uri)
      EXPECTED_IMAGE_URI="$2"; shift 2 ;;
    --expected-index-digest)
      EXPECTED_INDEX_DIGEST="$2"; shift 2 ;;
    --save-candidate-file)
      SAVE_CANDIDATE_FILE="$2"; shift 2 ;;
    --from-candidate-file)
      FROM_CANDIDATE_FILE="$2"; shift 2 ;;
    --verify-delivered-tag)
      VERIFY_DELIVERED_TAG="true"; shift ;;
    --chart-tgz)
      CHART_TGZ_INPUT="$2"; shift 2 ;;
    --chart-oci-uri)
      CHART_OCI_URI="$2"; shift 2 ;;
    --expected-chart-sha256)
      EXPECTED_CHART_SHA256="$2"; shift 2 ;;
    --require-candidate-digests)
      REQUIRE_CANDIDATE_DIGESTS="true"; shift ;;
    --require-clean-git-commit)
      REQUIRE_CLEAN_GIT_COMMIT="true"; shift ;;
    --helm-plain-http)
      HELM_PLAIN_HTTP="true"; shift ;;
    --check-tag-unused)
      CHECK_TAG_UNUSED="$2"; shift 2 ;;
    --out-dir)
      OUT_DIR="$2"; shift 2 ;;
    --skip-govulncheck)
      SKIP_GOVULNCHECK="true"; shift ;;
    --skip-trivy)
      SKIP_TRIVY="true"; shift ;;
    -h|--help)
      usage; exit 0 ;;
    *)
      echo "ERROR: unknown argument '$1'" >&2
      usage; exit 1 ;;
  esac
done

if [[ -n "$SAVE_CANDIDATE_FILE" && -n "$FROM_CANDIDATE_FILE" ]]; then
  echo "FATAL: --save-candidate-file and --from-candidate-file are mutually exclusive; qualify the pre-promotion candidate first, promote by digest, then verify the delivered tag against the saved candidate file" >&2
  exit 1
fi

normalize_sha256() {
  local raw="$1"
  local label="$2"
  python3 - "$raw" "$label" <<'PY'
import re, sys
raw, label = sys.argv[1].strip(), sys.argv[2]
if not raw:
    print("")
    raise SystemExit(0)
if not raw.startswith("sha256:"):
    raw = "sha256:" + raw
if not re.match(r"^sha256:[0-9a-f]{64}$", raw):
    raise SystemExit(f"FATAL: invalid {label} '{sys.argv[1]}' (expected sha256:<64-lowercase-hex>)")
print(raw)
PY
}

EXPECTED_INDEX_DIGEST="$(normalize_sha256 "$EXPECTED_INDEX_DIGEST" "--expected-index-digest")"
EXPECTED_CHART_SHA256="$(normalize_sha256 "$EXPECTED_CHART_SHA256" "--expected-chart-sha256")"

if [[ -n "$FROM_CANDIDATE_FILE" ]]; then
  if [[ ! -f "$FROM_CANDIDATE_FILE" ]]; then
    echo "FATAL: --from-candidate-file '${FROM_CANDIDATE_FILE}' does not exist" >&2
    exit 1
  fi
  VERIFY_DELIVERED_TAG="true"
  CANDIDATE_PARSED="$(python3 - "$FROM_CANDIDATE_FILE" <<'PY'
import json, re, sys

path = sys.argv[1]
doc = json.load(open(path, "r", encoding="utf-8"))
ver = str(doc.get("expectedVersion", "")).strip()
idx = str(doc.get("candidateManifestIndexDigest", "")).strip()
chart_sha = str(doc.get("candidateChartSha256", "")).strip()
chart_tgz = str(doc.get("candidateChartTgz", "")).strip()
cand_uri = str(doc.get("candidateManifestUri", "")).strip()
children = doc.get("candidateChildPlatformDigests")

if not ver:
    raise SystemExit(f"FATAL: candidate file '{path}' missing expectedVersion")
if not re.match(r"^sha256:[0-9a-f]{64}$", idx):
    raise SystemExit(f"FATAL: candidate file '{path}' has invalid candidateManifestIndexDigest '{idx}'")
if not re.match(r"^sha256:[0-9a-f]{64}$", chart_sha):
    raise SystemExit(f"FATAL: candidate file '{path}' has invalid candidateChartSha256 '{chart_sha}'")
if not isinstance(children, dict):
    raise SystemExit(f"FATAL: candidate file '{path}' missing candidateChildPlatformDigests object")
for req_plat in ("linux/amd64", "linux/arm64"):
    dig = str(children.get(req_plat, "")).strip()
    if not re.match(r"^sha256:[0-9a-f]{64}$", dig):
        raise SystemExit(f"FATAL: candidate file '{path}' missing valid {req_plat} digest in candidateChildPlatformDigests")

print(ver)
print(idx)
print(chart_sha)
print(chart_tgz)
print(cand_uri)
print(json.dumps(children, sort_keys=True))
PY
)"
  {
    IFS= read -r CAND_FILE_VER
    IFS= read -r CAND_FILE_IDX
    IFS= read -r CAND_FILE_CHART_SHA
    IFS= read -r CAND_FILE_CHART_TGZ
    IFS= read -r CAND_FILE_URI
    IFS= read -r CAND_FILE_CHILDREN_JSON
  } <<< "$CANDIDATE_PARSED"

  if [[ -n "$EXPECTED_VERSION" && "$EXPECTED_VERSION" != "$CAND_FILE_VER" ]]; then
    echo "FATAL: --expected-version '${EXPECTED_VERSION}' disagrees with --from-candidate-file expectedVersion '${CAND_FILE_VER}'" >&2
    exit 1
  fi
  EXPECTED_VERSION="$CAND_FILE_VER"

  if [[ -n "$EXPECTED_INDEX_DIGEST" && "$EXPECTED_INDEX_DIGEST" != "$CAND_FILE_IDX" ]]; then
    echo "FATAL: --expected-index-digest '${EXPECTED_INDEX_DIGEST}' disagrees with --from-candidate-file candidateManifestIndexDigest '${CAND_FILE_IDX}'" >&2
    exit 1
  fi
  EXPECTED_INDEX_DIGEST="$CAND_FILE_IDX"

  if [[ -n "$EXPECTED_CHART_SHA256" && "$EXPECTED_CHART_SHA256" != "$CAND_FILE_CHART_SHA" ]]; then
    echo "FATAL: --expected-chart-sha256 '${EXPECTED_CHART_SHA256}' disagrees with --from-candidate-file candidateChartSha256 '${CAND_FILE_CHART_SHA}'" >&2
    exit 1
  fi
  EXPECTED_CHART_SHA256="$CAND_FILE_CHART_SHA"

  if [[ -z "$CHART_TGZ_INPUT" && -n "$CAND_FILE_CHART_TGZ" && -f "$CAND_FILE_CHART_TGZ" ]]; then
    CHART_TGZ_INPUT="$CAND_FILE_CHART_TGZ"
  fi
  CANDIDATE_SOURCE_URI="$CAND_FILE_URI"
  EXPECTED_CHILD_DIGESTS_JSON="$CAND_FILE_CHILDREN_JSON"
fi

if [[ -z "$EXPECTED_VERSION" ]]; then
  if [[ ! -f "${REPO_ROOT}/VERSION" ]]; then
    echo "FATAL: ${REPO_ROOT}/VERSION missing and --expected-version not supplied" >&2
    exit 1
  fi
  EXPECTED_VERSION="$(tr -d ' \t\r\n' < "${REPO_ROOT}/VERSION")"
fi
if [[ -z "$EXPECTED_VERSION" ]]; then
  echo "FATAL: resolved EXPECTED_VERSION is empty" >&2
  exit 1
fi

SEMVER_RE='^(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)(-[0-9A-Za-z-]+(\.[0-9A-Za-z-]+)*)?$'
if [[ ! "$EXPECTED_VERSION" =~ $SEMVER_RE ]]; then
  echo "FATAL: --expected-version '${EXPECTED_VERSION}' is not a valid 3-part SemVer tag" >&2
  exit 1
fi

if [[ "$REQUIRE_CANDIDATE_DIGESTS" == "true" ]]; then
  VERIFY_DELIVERED_TAG="true"
  if [[ -z "$MANIFEST_URI" || -z "$EXPECTED_INDEX_DIGEST" ]]; then
    echo "FATAL: --require-candidate-digests requires both --manifest-uri and --expected-index-digest (or --from-candidate-file)" >&2
    exit 1
  fi
  if [[ -z "$CHART_OCI_URI" ]]; then
    echo "FATAL: --require-candidate-digests requires --chart-oci-uri" >&2
    exit 1
  fi
  if [[ -z "$EXPECTED_CHART_SHA256" && -z "$CHART_TGZ_INPUT" ]]; then
    echo "FATAL: --require-candidate-digests requires --expected-chart-sha256 and/or --chart-tgz (or --from-candidate-file)" >&2
    exit 1
  fi
fi

if [[ "$VERIFY_DELIVERED_TAG" == "true" && -z "$MANIFEST_URI" ]]; then
  echo "FATAL: delivered-tag verification (--verify-delivered-tag / --require-candidate-digests / --from-candidate-file) requires --manifest-uri '<repo>:${EXPECTED_VERSION}'" >&2
  exit 1
fi

if [[ -n "$SAVE_CANDIDATE_FILE" && -z "$MANIFEST_URI" ]]; then
  echo "FATAL: --save-candidate-file requires --manifest-uri pointing to the pre-promotion multi-arch candidate index" >&2
  exit 1
fi

if [[ -n "$EXPECTED_INDEX_DIGEST" && -z "$MANIFEST_URI" ]]; then
  echo "FATAL: --expected-index-digest requires --manifest-uri" >&2
  exit 1
fi

if [[ -n "$CANDIDATE_SOURCE_URI" && -n "$MANIFEST_URI" && "$MANIFEST_URI" == "$CANDIDATE_SOURCE_URI" ]]; then
  echo "FATAL: --manifest-uri '${MANIFEST_URI}' is identical to candidateManifestUri in '${FROM_CANDIDATE_FILE}'; qualify the pre-promotion staging candidate first instead of comparing a destination tag against itself" >&2
  exit 1
fi

VERIFICATION_MODE="local_or_precheck"
DELIVERED_TAG_VERIFIED="false"
MANIFEST_REPO_BASE=""
PINNED_URI_DIGEST=""

if [[ -n "$MANIFEST_URI" ]]; then
  PARSED_MANIFEST_REF="$(python3 - "$MANIFEST_URI" "$EXPECTED_VERSION" "$VERIFY_DELIVERED_TAG" "$EXPECTED_INDEX_DIGEST" <<'PY'
import re, sys

uri, want_ver, verify_tag_s, expected_idx = sys.argv[1:5]
verify_tag = verify_tag_s == "true"

if not uri or any(ch.isspace() for ch in uri) or "://" in uri:
    raise SystemExit(
        f"FATAL: invalid --manifest-uri '{uri}' (must be an OCI image reference without scheme or whitespace)"
    )

if uri.count("@") > 1:
    raise SystemExit(f"FATAL: invalid --manifest-uri '{uri}' (multiple '@' separators)")

if "@" in uri:
    repo_part, digest_part = uri.split("@", 1)
    if not repo_part or repo_part.endswith("/"):
        raise SystemExit(f"FATAL: invalid --manifest-uri '{uri}' (empty repository before '@')")
    last_seg = repo_part.rsplit("/", 1)[-1]
    if ":" in last_seg:
        raise SystemExit(
            f"FATAL: --manifest-uri '{uri}' combines ':tag' and '@digest'; OCI resolvers ignore ':tag' when '@digest' is present. "
            f"Pass '<repo>:{want_ver}' for tag verification or '<repo>@sha256:<hex>' for digest-only candidate verification."
        )
    if "/" not in repo_part:
        raise SystemExit(f"FATAL: --manifest-uri '{uri}' must include '<registry-or-namespace>/<repo>@sha256:<hex>'")
    if not re.match(r"^sha256:[0-9a-f]{64}$", digest_part):
        raise SystemExit(f"FATAL: --manifest-uri digest '{digest_part}' must be sha256:<64-lowercase-hex>")
    if verify_tag:
        raise SystemExit(
            f"FATAL: delivered-tag verification requires an explicit version tag '<repo>:{want_ver}', got digest-only reference '{uri}'"
        )
    if expected_idx and digest_part != expected_idx:
        raise SystemExit(
            f"FATAL: --manifest-uri digest '{digest_part}' disagrees with --expected-index-digest '{expected_idx}'"
        )
    print(f"digest_only_candidate|{repo_part}|{digest_part}")
else:
    if uri.endswith("/"):
        raise SystemExit(f"FATAL: invalid --manifest-uri '{uri}'")
    last_seg = uri.rsplit("/", 1)[-1]
    if ":" not in last_seg:
        raise SystemExit(
            f"FATAL: --manifest-uri '{uri}' omits an explicit ':{want_ver}' tag (implicit ':latest' is forbidden); "
            f"pass '<repo>:{want_ver}' for tag verification or '<repo>@sha256:<hex>' for digest-only candidate checks"
        )
    if "/" not in uri:
        raise SystemExit(
            f"FATAL: --manifest-uri '{uri}' must include '<registry-or-namespace>/<repo>:{want_ver}'"
        )
    img_name, tag = last_seg.rsplit(":", 1)
    if not img_name:
        raise SystemExit(f"FATAL: invalid --manifest-uri '{uri}' (empty repository name before ':{tag}')")
    if tag != want_ver:
        raise SystemExit(
            f"FATAL: manifest URI tag '{tag}' disagrees with expected release version '{want_ver}'"
        )
    repo_base = uri[: -(len(tag) + 1)]
    print(f"delivered_tag|{repo_base}|")
PY
)"
  IFS='|' read -r VERIFICATION_MODE MANIFEST_REPO_BASE PINNED_URI_DIGEST <<< "$PARSED_MANIFEST_REF"
fi

if [[ -z "$EXPECTED_IMAGE_URI" && "$VERIFICATION_MODE" == "delivered_tag" && "$HELM_PLAIN_HTTP" != "true" ]]; then
  EXPECTED_IMAGE_URI="$MANIFEST_URI"
fi

if [[ -n "$EXPECTED_IMAGE_URI" ]]; then
  if [[ "$EXPECTED_IMAGE_URI" != *"/bedrock-guard:${EXPECTED_VERSION}" ]]; then
    echo "FATAL: --expected-image-uri '${EXPECTED_IMAGE_URI}' must end with '/bedrock-guard:${EXPECTED_VERSION}'" >&2
    exit 1
  fi
  if [[ "$VERIFICATION_MODE" == "delivered_tag" && "$MANIFEST_URI" != "$EXPECTED_IMAGE_URI" ]]; then
    echo "FATAL: --manifest-uri '${MANIFEST_URI}' disagrees with --expected-image-uri '${EXPECTED_IMAGE_URI}'" >&2
    exit 1
  fi
  if [[ -n "$CHECK_TAG_UNUSED" && "$CHECK_TAG_UNUSED" != "$EXPECTED_IMAGE_URI" ]]; then
    echo "FATAL: --check-tag-unused '${CHECK_TAG_UNUSED}' disagrees with --expected-image-uri '${EXPECTED_IMAGE_URI}'" >&2
    exit 1
  fi
  if [[ -n "$CHART_OCI_URI" ]]; then
    WANT_CHART_OCI_URI="oci://${EXPECTED_IMAGE_URI%/bedrock-guard:${EXPECTED_VERSION}}/charts/bedrock-guard"
    if [[ "$CHART_OCI_URI" != "$WANT_CHART_OCI_URI" ]]; then
      echo "FATAL: --chart-oci-uri '${CHART_OCI_URI}' disagrees with expected destination chart URI '${WANT_CHART_OCI_URI}'" >&2
      exit 1
    fi
  fi
fi

GIT_HEAD_SHA=""
if command -v git >/dev/null 2>&1 && git -C "$REPO_ROOT" rev-parse --is-inside-work-tree >/dev/null 2>&1; then
  GIT_HEAD_SHA="$(git -C "$REPO_ROOT" rev-parse HEAD 2>/dev/null || true)"
  if [[ "$REQUIRE_CLEAN_GIT_COMMIT" == "true" ]]; then
    if [[ -z "$GIT_HEAD_SHA" ]]; then
      echo "FATAL: --require-clean-git-commit failed to resolve git HEAD SHA in ${REPO_ROOT}" >&2
      exit 1
    fi
    DIRTY_STATUS="$(git -C "$REPO_ROOT" status --porcelain)"
    if [[ -n "$DIRTY_STATUS" ]]; then
      echo "FATAL: --require-clean-git-commit requires a clean committed release checkout, found uncommitted changes:" >&2
      echo "$DIRTY_STATUS" >&2
      exit 1
    fi
  fi
elif [[ "$REQUIRE_CLEAN_GIT_COMMIT" == "true" ]]; then
  echo "FATAL: --require-clean-git-commit requires a git checkout at ${REPO_ROOT}" >&2
  exit 1
fi

# 1. Verify checked-out release files (VERSION, main.go, Chart.yaml, values.yaml, CloudFormation, Terraform)
#    all agree with EXPECTED_VERSION and full normalized destination image URI before running any registry or packaging step.
echo "==> Verifying checked-out release tree agrees with expected version ${EXPECTED_VERSION}..."
python3 - "$REPO_ROOT" "$EXPECTED_VERSION" "$EXPECTED_IMAGE_URI" <<'PY'
import pathlib, re, sys

root = pathlib.Path(sys.argv[1])
want = sys.argv[2]
want_uri = sys.argv[3].strip()

ver_file = (root / "VERSION").read_text(encoding="utf-8").strip()
if ver_file != want:
    raise SystemExit(
        f"FATAL: checked-out VERSION is '{ver_file}', expected '{want}' (checkout the prepared release commit/tree first)"
    )

main_go = (root / "cmd/bedrock-guard/main.go").read_text(encoding="utf-8")
m_ver = re.findall(r'(?m)^\tversion\s+=\s+"([^"]+)"$', main_go)
m_ban = re.findall(r'(?m)^\treleaseBanner\s+=\s+"bedrock-guard v([^"]+)"$', main_go)
if len(m_ver) != 1 or len(m_ban) != 1 or m_ver[0] != want or m_ban[0] != want:
    raise SystemExit(
        f"FATAL: cmd/bedrock-guard/main.go version/releaseBanner ({m_ver}/{m_ban}) disagrees with expected '{want}'"
    )

chart = (root / "deploy/helm/bedrock-guard/Chart.yaml").read_text(encoding="utf-8")
c_ver = re.findall(r"(?m)^version:\s+(\S+)\s*(?:#.*)?$", chart)
c_app = re.findall(r'(?m)^appVersion:\s+"([^"]+)"\s*(?:#.*)?$', chart)
if len(c_ver) != 1 or len(c_app) != 1 or c_ver[0] != want or c_app[0] != want:
    raise SystemExit(
        f"FATAL: deploy/helm/bedrock-guard/Chart.yaml version/appVersion ({c_ver}/{c_app}) disagrees with expected '{want}'"
    )

vals = (root / "deploy/helm/bedrock-guard/values.yaml").read_text(encoding="utf-8")
in_image = False
v_repo = []
v_tag = []
for line in vals.splitlines():
    s = line.strip()
    if not s or s.startswith("#"):
        continue
    if not line.startswith((" ", "\t")):
        in_image = re.match(r"^image:\s*(?:#.*)?$", line) is not None
        continue
    if in_image:
        mr = re.match(r'^[ \t]+repository:[ \t]+"?([^"\s#]+)"?[ \t]*(?:#.*)?$', line)
        if mr:
            v_repo.append(mr.group(1))
        mt = re.match(r'^[ \t]+tag:[ \t]+"([^"]+)"[ \t]*(?:#.*)?$', line)
        if mt:
            v_tag.append(mt.group(1))

if len(v_tag) != 1 or v_tag[0] != want:
    raise SystemExit(
        f"FATAL: deploy/helm/bedrock-guard/values.yaml image.tag ({v_tag}) disagrees with expected '{want}'"
    )
if len(v_repo) != 1:
    raise SystemExit(
        f"FATAL: deploy/helm/bedrock-guard/values.yaml image.repository ({v_repo}) missing or ambiguous"
    )
helm_uri = f"{v_repo[0]}:{v_tag[0]}"

cfn = (root / "deploy/cloudformation/fargate.yaml").read_text(encoding="utf-8")
m_cfn = re.findall(r'ContainerImageUri:\n[ \t]+Type:[ \t]+String\n[ \t]+Default:[ \t]+"([^"]+)"', cfn)
if len(m_cfn) != 1 or not m_cfn[0].endswith(f":{want}"):
    raise SystemExit(
        f"FATAL: deploy/cloudformation/fargate.yaml ContainerImageUri default ({m_cfn}) does not end with ':{want}'"
    )

tf = (root / "deploy/terraform/main.tf").read_text(encoding="utf-8")
m_tf = re.findall(r'variable[ \t]+"marketplace_ecr_image_uri"[ \t]+\{[^}]*?\bdefault[ \t]+=[ \t]+"([^"]+)"', tf)
if len(m_tf) != 1 or not m_tf[0].endswith(f":{want}"):
    raise SystemExit(
        f"FATAL: deploy/terraform/main.tf marketplace_ecr_image_uri default ({m_tf}) does not end with ':{want}'"
    )

readme = (root / "README.md").read_text(encoding="utf-8")
m_readme = re.findall(
    r'default to the pinned AWS Marketplace ECR image `([^`]+)` \(matching \[`VERSION`\]\(VERSION\)\)',
    readme,
)
if len(m_readme) != 1 or not m_readme[0].endswith(f":{want}"):
    raise SystemExit(
        f"FATAL: README.md documented repository default image ({m_readme}) does not end with ':{want}'"
    )

if m_cfn[0] != helm_uri or m_tf[0] != helm_uri or m_readme[0] != helm_uri:
    raise SystemExit(
        f"FATAL: deployment manifest image URIs disagree across templates/README (cfn='{m_cfn[0]}', tf='{m_tf[0]}', helm='{helm_uri}', readme='{m_readme[0]}')"
    )

if want_uri:
    if m_cfn[0] != want_uri:
        raise SystemExit(
            f"FATAL: deploy/cloudformation/fargate.yaml ContainerImageUri default '{m_cfn[0]}' disagrees with destination image URI '{want_uri}'"
        )
    if m_tf[0] != want_uri:
        raise SystemExit(
            f"FATAL: deploy/terraform/main.tf marketplace_ecr_image_uri default '{m_tf[0]}' disagrees with destination image URI '{want_uri}'"
        )
    if helm_uri != want_uri:
        raise SystemExit(
            f"FATAL: deploy/helm/bedrock-guard/values.yaml image '{helm_uri}' disagrees with destination image URI '{want_uri}'"
        )
    if m_readme[0] != want_uri:
        raise SystemExit(
            f"FATAL: README.md documented repository default image '{m_readme[0]}' disagrees with destination image URI '{want_uri}'"
        )
PY
echo "    OK: README.md, VERSION, main.go, Chart.yaml, values.yaml, fargate.yaml, and main.tf all match ${EXPECTED_VERSION}."

mkdir -p "$OUT_DIR"
PLATFORMS_NDJSON="${OUT_DIR}/verified-platforms.ndjson"
SCANS_NDJSON="${OUT_DIR}/verified-trivy-scans.ndjson"
: > "$PLATFORMS_NDJSON"
: > "$SCANS_NDJSON"

# 2. Fail-closed immutable tag check: ONLY accept a confirmed OCI missing-manifest/tag response.
if [[ -n "$CHECK_TAG_UNUSED" ]]; then
  echo "==> Checking immutable tag protection for ${CHECK_TAG_UNUSED}..."
  if [[ "$CHECK_TAG_UNUSED" == *"@"* ]]; then
    echo "FATAL: --check-tag-unused '${CHECK_TAG_UNUSED}' must specify '<repo>:<semver-tag>', not a '@digest'" >&2
    exit 1
  fi
  CHK_LAST_SEG="${CHECK_TAG_UNUSED##*/}"
  if [[ "$CHK_LAST_SEG" != *":"* ]]; then
    echo "FATAL: --check-tag-unused '${CHECK_TAG_UNUSED}' must include an explicit ':<tag>'" >&2
    exit 1
  fi
  CHK_TAG="${CHK_LAST_SEG##*:}"
  if [[ "$CHK_TAG" != "$EXPECTED_VERSION" ]]; then
    echo "FATAL: --check-tag-unused tag '${CHK_TAG}' disagrees with expected release version '${EXPECTED_VERSION}'" >&2
    exit 1
  fi

  set +e
  INSPECT_OUT="$(docker buildx imagetools inspect --raw "$CHECK_TAG_UNUSED" 2>&1)"
  INSPECT_RC=$?
  set -e

  if [[ "$INSPECT_RC" -eq 0 ]]; then
    echo "FATAL: tag '${CHECK_TAG_UNUSED}' already exists in the registry! Never reuse or overwrite a published tag." >&2
    exit 1
  fi
  if [[ "$INSPECT_RC" -eq 126 || "$INSPECT_RC" -eq 127 ]]; then
    echo "FATAL: failed to execute 'docker buildx imagetools inspect' (exit ${INSPECT_RC}): ${INSPECT_OUT}" >&2
    exit 1
  fi

  python3 - "$CHECK_TAG_UNUSED" "$INSPECT_RC" "$INSPECT_OUT" <<'PY'
import re, sys

uri, rc, out = sys.argv[1], int(sys.argv[2]), sys.argv[3].strip()
if not out:
    raise SystemExit(
        f"FATAL: registry lookup for '{uri}' exited {rc} with empty output; refusing to treat ambiguous error as unused tag"
    )

# Strip occurrences of the target URI (and its /v2/<repo>/manifests/<tag> URL path) before matching status tokens
# so ports like :5000 or 12-digit AWS account IDs containing 401/403/500/503 never collide with HTTP error codes.
scrubbed = out.replace(uri, "<TARGET_URI>")
scrubbed_lower = scrubbed.lower()

phrase_disqualifiers = [
    "unauthorized",
    "authentication required",
    "no basic auth",
    "basic auth",
    "credentials",
    "expired",
    "token",
    "denied",
    "forbidden",
    "too many requests",
    "internal server error",
    "bad gateway",
    "service unavailable",
    "gateway timeout",
    "timeout",
    "timed out",
    "deadline exceeded",
    "connection refused",
    "connection reset",
    "no such host",
    "network is unreachable",
    "temporary failure",
    "dial tcp",
    "failed to do request",
    "tls",
    "x509",
    "certificate",
    "eof",
    "cannot connect to the docker daemon",
    "command not found",
    "executable file not found",
    "unknown flag",
    "unknown shorthand",
    "invalid reference format",
    "name unknown",
    "name_unknown",
    "repository does not exist",
]
for token in phrase_disqualifiers:
    if token in scrubbed_lower:
        raise SystemExit(
            f"FATAL: registry lookup error while checking '{uri}' (matched '{token}', exit {rc}):\n{out}"
        )

m_http = re.search(r"(?:status(?:\s+code)?|http[/\s]\d(?:\.\d)?)[^\n]{0,40}\b(401|403|408|429|500|502|503|504)\b|\b(401|403|429|500|502|503|504)\s+(?:unauthorized|forbidden|too many|internal|bad gateway|service unavailable|gateway timeout)", scrubbed_lower)
if m_http:
    code = m_http.group(1) or m_http.group(2)
    raise SystemExit(
        f"FATAL: registry lookup error (HTTP {code}) while checking '{uri}' (exit {rc}):\n{out}"
    )

escaped_uri = re.escape(uri)
confirmed_missing_patterns = [
    rf"(?:^|:\s+){escaped_uri}:\s*(?:not found|manifest unknown)\s*$",
    rf"manifest\s+for\s+{escaped_uri}\s+not\s+found",
    r"\bmanifest_unknown\b",
    r"\brequested image not found\b",
]
if not any(re.search(pat, out, re.IGNORECASE | re.MULTILINE) for pat in confirmed_missing_patterns):
    raise SystemExit(
        f"FATAL: unconfirmed/ambiguous registry lookup failure for '{uri}' (exit {rc}); refusing to assume tag is unused:\n{out}"
    )
PY
  echo "    OK: tag '${CHECK_TAG_UNUSED}' is confirmed absent in registry."
fi

if [[ "$SKIP_GOVULNCHECK" != "true" ]]; then
  GO_MOD_VER="$(awk '$1=="go"{print $2; exit}' "$REPO_ROOT/go.mod")"
  echo "==> Running govulncheck ./... (GOTOOLCHAIN=go${GO_MOD_VER})"
  (cd "$REPO_ROOT" && GOTOOLCHAIN="go${GO_MOD_VER}" govulncheck ./...)
  echo "    OK: 0 reachable Go vulnerabilities."
fi

check_platform_elf() {
  local img_ref="$1"
  local platform="$2"
  local expected_em="$3"
  local child_digest="${4:-}"
  local tmp_bin
  tmp_bin="$(mktemp "${OUT_DIR}/elf-check-XXXXXX")"
  local cid
  cid="$(docker create --platform "$platform" "$img_ref")"
  docker cp "${cid}:/bedrock-guard" "$tmp_bin"
  docker rm -f "$cid" >/dev/null
  chmod +x "$tmp_bin"

  python3 - "$tmp_bin" "$platform" "$expected_em" "$img_ref" "$EXPECTED_VERSION" "$child_digest" "$PLATFORMS_NDJSON" <<'PY'
import hashlib, json, platform as py_platform, re, struct, subprocess, sys

bin_path, platform, want_em_s, img_ref, want_ver, child_digest, ndjson_path = (
    sys.argv[1],
    sys.argv[2],
    int(sys.argv[3]),
    sys.argv[4],
    sys.argv[5],
    sys.argv[6],
    sys.argv[7],
)
data = open(bin_path, "rb").read()
if len(data) < 20 or data[:4] != b"\x7fELF":
    raise SystemExit(f"FATAL: {img_ref} ({platform}) /bedrock-guard is not a valid ELF binary")
e_machine = struct.unpack("<H", data[18:20])[0]
sha256 = hashlib.sha256(data).hexdigest()
if e_machine != want_em_s:
    raise SystemExit(
        f"FATAL: ELF architecture mismatch in {img_ref} ({platform}): expected e_machine={want_em_s}, got {e_machine}"
    )

want_banner = f"bedrock-guard v{want_ver}"
banners = sorted(
    {
        m.decode("ascii")
        for m in re.findall(
            rb"bedrock-guard v(?:0|[1-9][0-9]*)\.(?:0|[1-9][0-9]*)\.(?:0|[1-9][0-9]*)(?:-[0-9A-Za-z-]+(?:\.[0-9A-Za-z-]+)*)?",
            data,
        )
    }
)
if banners != [want_banner]:
    raise SystemExit(
        f"FATAL: packaged binary version mismatch in {img_ref} ({platform}): expected embedded {[want_banner]}, found {banners}"
    )

host_machine = py_platform.machine().lower()
native_plat = (
    "linux/amd64"
    if py_platform.system() == "Linux" and host_machine in ("x86_64", "amd64")
    else ("linux/arm64" if py_platform.system() == "Linux" and host_machine in ("aarch64", "arm64") else "")
)
executed_output = ""
if platform == native_plat:
    out = subprocess.check_output([bin_path, "-version"], text=True, timeout=5).strip()
    if out != want_banner:
        raise SystemExit(
            f"FATAL: executing {img_ref} ({platform}) -version printed {out!r}, expected {want_banner!r}"
        )
    executed_output = out

rec = {
    "imageRef": img_ref,
    "platform": platform,
    "childDigest": child_digest,
    "elfMachine": e_machine,
    "binarySha256": sha256,
    "binarySizeBytes": len(data),
    "embeddedVersionBanner": want_banner,
    "nativeExecVersionOutput": executed_output,
}
with open(ndjson_path, "a", encoding="utf-8") as fh:
    fh.write(json.dumps(rec) + "\n")

print(
    f"    OK: {img_ref} [{platform}] -> ELF e_machine={e_machine}, version='{want_banner}', binary_sha256={sha256} ({len(data)} bytes)"
)
PY
  rm -f "$tmp_bin"
}

run_platform_trivy_and_sbom() {
  local img_ref="$1"
  local platform="$2"
  local child_digest="${3:-}"
  local plat_slug="${platform//\//-}"
  local sbom_path="${OUT_DIR}/sbom-${plat_slug}.spdx.json"

  echo "==> Running per-platform Trivy HIGH/CRITICAL scan on ${img_ref} [${platform}]..."
  trivy image --platform "$platform" --severity HIGH,CRITICAL --exit-code 1 "$img_ref"

  echo "==> Generating per-platform SPDX JSON SBOM at ${sbom_path} [${platform}]..."
  trivy image --platform "$platform" --format spdx-json --output "$sbom_path" "$img_ref"
  if [[ ! -s "$sbom_path" ]]; then
    echo "FATAL: Trivy produced an empty SPDX SBOM at ${sbom_path}" >&2
    exit 1
  fi
  local sbom_sha
  sbom_sha="sha256:$(sha256sum "$sbom_path" | awk '{print $1}')"
  python3 - "$SCANS_NDJSON" "$platform" "$img_ref" "$child_digest" "$sbom_path" "$sbom_sha" <<'PY'
import json, sys
ndjson_path, platform, img_ref, child_digest, sbom_path, sbom_sha = sys.argv[1:7]
rec = {
    "platform": platform,
    "imageRef": img_ref,
    "childDigest": child_digest,
    "trivyHighCritical": 0,
    "sbomPath": sbom_path,
    "sbomSha256": sbom_sha,
}
with open(ndjson_path, "a", encoding="utf-8") as fh:
    fh.write(json.dumps(rec) + "\n")
PY
  echo "    OK: ${platform} Trivy 0 HIGH/CRITICAL & SPDX SBOM (${sbom_sha})."
}

MANIFEST_DIGEST=""
INDEX_DIGEST_VERIFIED="false"
declare -a RESOLVED_SCAN_SPECS=()

if [[ -n "$MANIFEST_URI" ]]; then
  echo "==> Inspecting every platform in remote manifest list ${MANIFEST_URI} (mode=${VERIFICATION_MODE}, expected version ${EXPECTED_VERSION})..."
  RAW_MANIFEST="$(docker buildx imagetools inspect --raw "$MANIFEST_URI")"
  MANIFEST_DIGEST="sha256:$(printf '%s' "$RAW_MANIFEST" | sha256sum | awk '{print $1}')"
  echo "    Manifest index digest: ${MANIFEST_DIGEST}"

  if [[ -n "$PINNED_URI_DIGEST" && "$MANIFEST_DIGEST" != "$PINNED_URI_DIGEST" ]]; then
    echo "FATAL: remote manifest index digest '${MANIFEST_DIGEST}' does not match digest-pinned --manifest-uri '${PINNED_URI_DIGEST}'" >&2
    exit 1
  fi

  if [[ -n "$EXPECTED_INDEX_DIGEST" ]]; then
    if [[ "$MANIFEST_DIGEST" != "$EXPECTED_INDEX_DIGEST" ]]; then
      echo "FATAL: remote manifest index digest '${MANIFEST_DIGEST}' does not match expected candidate digest '${EXPECTED_INDEX_DIGEST}'" >&2
      exit 1
    fi
    INDEX_DIGEST_VERIFIED="true"
    echo "    OK: remote manifest index digest matches candidate digest (${EXPECTED_INDEX_DIGEST})."
  fi

  PLATFORMS="$(python3 - "$RAW_MANIFEST" "$EXPECTED_CHILD_DIGESTS_JSON" <<'PY'
import json, sys
doc = json.loads(sys.argv[1])
expected_children_raw = sys.argv[2].strip()
expected_children = json.loads(expected_children_raw) if expected_children_raw else {}

manifests = doc.get("manifests")
if not manifests:
    raise SystemExit("FATAL: target URI is a single-arch manifest, not a multi-arch manifest list")
seen = []
resolved_by_plat = {}
for m in manifests:
    p = m.get("platform", {})
    os_name = p.get("os", "")
    arch = p.get("architecture", "")
    if os_name == "unknown" or arch == "unknown" or m.get("artifactType") or "attestation" in str(m.get("annotations", {})):
        raise SystemExit(f"FATAL: manifest list contains disallowed attestation/unknown entry ({os_name}/{arch}); rebuild with --provenance=false --sbom=false")
    digest = m.get("digest", "")
    plat_key = f"{os_name}/{arch}"
    resolved_by_plat[plat_key] = digest
    seen.append(f"{plat_key}@{digest}")
if len(manifests) != 2:
    raise SystemExit(f"FATAL: manifest list must contain exactly 2 platform image manifests (linux/amd64, linux/arm64), found {len(manifests)}")
for req in ("linux/amd64@", "linux/arm64@"):
    if not any(s.startswith(req) for s in seen):
        raise SystemExit(f"FATAL: manifest list missing required platform {req[:-1]} (found: {seen})")
for plat_key, want_dig in expected_children.items():
    got_dig = resolved_by_plat.get(plat_key, "")
    if got_dig != want_dig:
        raise SystemExit(
            f"FATAL: remote child platform digest for {plat_key} ('{got_dig}') does not match candidate attestation digest ('{want_dig}')"
        )
for s in seen:
    print(s)
PY
)"
  REPO_BASE="$MANIFEST_REPO_BASE"
  while IFS= read -r entry; do
    [[ -z "$entry" ]] && continue
    plat="${entry%@*}"
    dig="${entry#*@}"
    case "$plat" in
      linux/amd64) want_em=62 ;;
      linux/arm64) want_em=183 ;;
      *)
        echo "FATAL: unexpected platform '${plat}' in manifest list" >&2
        exit 1 ;;
    esac
    docker pull --platform "$plat" "${REPO_BASE}@${dig}" >/dev/null
    check_platform_elf "${REPO_BASE}@${dig}" "$plat" "$want_em" "$dig"
    RESOLVED_SCAN_SPECS+=("${plat}|${REPO_BASE}@${dig}|${dig}")
  done <<< "$PLATFORMS"

  if [[ "$VERIFICATION_MODE" == "delivered_tag" ]]; then
    DELIVERED_TAG_VERIFIED="true"
  fi
fi

if [[ -n "$AMD64_IMAGE" ]]; then
  echo "==> Verifying linux/amd64 ELF binary & version (${EXPECTED_VERSION}) in ${AMD64_IMAGE}..."
  check_platform_elf "$AMD64_IMAGE" "linux/amd64" 62 ""
  RESOLVED_SCAN_SPECS+=("linux/amd64|${AMD64_IMAGE}|")
fi

if [[ -n "$ARM64_IMAGE" ]]; then
  echo "==> Verifying linux/arm64 ELF binary & version (${EXPECTED_VERSION}) in ${ARM64_IMAGE}..."
  check_platform_elf "$ARM64_IMAGE" "linux/arm64" 183 ""
  RESOLVED_SCAN_SPECS+=("linux/arm64|${ARM64_IMAGE}|")
fi

if [[ "$SKIP_TRIVY" != "true" ]]; then
  for spec in "${RESOLVED_SCAN_SPECS[@]}"; do
    [[ -z "$spec" ]] && continue
    IFS='|' read -r scan_plat scan_ref scan_dig <<< "$spec"
    run_platform_trivy_and_sbom "$scan_ref" "$scan_plat" "$scan_dig"
  done
fi

verify_chart_target_and_archive() {
  local chart_target="$1"
  local archive_path="$2"
  local label="$3"

  helm lint "$chart_target" >/dev/null
  local rendered_single rendered_multi
  rendered_single="$(helm template bedrock-guard "$chart_target")"
  rendered_multi="$(helm template bedrock-guard "$chart_target" \
    --set replicaCount=2 \
    --set env.BG_STATE_BACKEND=dynamodb \
    --set env.BG_DYNAMODB_TABLE=bedrock-guard-ledger)"

  python3 - "$REPO_ROOT/deploy/helm/bedrock-guard" "$archive_path" "$EXPECTED_VERSION" "$EXPECTED_IMAGE_URI" "$rendered_single" "$rendered_multi" "$label" <<'PY'
import pathlib, re, sys, tarfile

chart_dir = pathlib.Path(sys.argv[1])
archive_path, want, want_uri, rendered_single, rendered_multi, label = sys.argv[2:8]
want_uri = want_uri.strip()

archive_files = {}
with tarfile.open(archive_path, "r:gz") as tf:
    for member in tf.getmembers():
        if member.isfile():
            archive_files[member.name] = tf.extractfile(member).read()

for req in ("bedrock-guard/Chart.yaml", "bedrock-guard/values.yaml"):
    if req not in archive_files:
        raise SystemExit(f"FATAL: {label} archive '{archive_path}' missing {req}")

# Every regular file in deploy/helm/bedrock-guard must match the archive's extracted content byte-for-byte.
repo_files = {}
for p in sorted(chart_dir.rglob("*")):
    if p.is_file() and not p.name.startswith("."):
        rel = "bedrock-guard/" + p.relative_to(chart_dir).as_posix()
        repo_files[rel] = p.read_bytes()

if set(repo_files.keys()) != set(archive_files.keys()):
    raise SystemExit(
        f"FATAL: {label} archive file set {sorted(archive_files.keys())} differs from checked-out chart {sorted(repo_files.keys())}"
    )
for rel, expected_bytes in repo_files.items():
    if rel == "bedrock-guard/Chart.yaml":
        # helm package unmarshals and re-marshals Chart.yaml metadata (normalizing quotes/order); semantic fields are checked below.
        continue
    if archive_files[rel] != expected_bytes:
        raise SystemExit(
            f"FATAL: {label} archive file '{rel}' content differs from checked-out deploy/helm/bedrock-guard"
        )

chart_txt = archive_files["bedrock-guard/Chart.yaml"].decode("utf-8")
vals_txt = archive_files["bedrock-guard/values.yaml"].decode("utf-8")

c_name = re.findall(r'(?m)^name:\s+"?([^"\s#]+)"?\s*(?:#.*)?$', chart_txt)
c_ver = re.findall(r'(?m)^version:\s+"?([^"\s#]+)"?\s*(?:#.*)?$', chart_txt)
c_app = re.findall(r'(?m)^appVersion:\s+"?([^"\s#]+)"?\s*(?:#.*)?$', chart_txt)
if c_name != ["bedrock-guard"] or c_ver != [want] or c_app != [want]:
    raise SystemExit(
        f"FATAL: {label} archive Chart.yaml name/version/appVersion ({c_name}/{c_ver}/{c_app}) disagrees with expected 'bedrock-guard'/'{want}'"
    )

in_image = False
v_repo = []
v_tag = []
for line in vals_txt.splitlines():
    s = line.strip()
    if not s or s.startswith("#"):
        continue
    if not line.startswith((" ", "\t")):
        in_image = re.match(r"^image:\s*(?:#.*)?$", line) is not None
        continue
    if in_image:
        mr = re.match(r'^[ \t]+repository:[ \t]+"?([^"\s#]+)"?[ \t]*(?:#.*)?$', line)
        if mr:
            v_repo.append(mr.group(1))
        mt = re.match(r'^[ \t]+tag:[ \t]+"([^"]+)"[ \t]*(?:#.*)?$', line)
        if mt:
            v_tag.append(mt.group(1))

if len(v_repo) != 1 or v_tag != [want]:
    raise SystemExit(
        f"FATAL: {label} archive values.yaml image ({v_repo}:{v_tag}) disagrees with expected tag '{want}'"
    )
archive_image_uri = f"{v_repo[0]}:{v_tag[0]}"
if want_uri and archive_image_uri != want_uri:
    raise SystemExit(
        f"FATAL: {label} archive values.yaml image '{archive_image_uri}' disagrees with destination image URI '{want_uri}'"
    )

for mode_name, rendered in (("single-replica", rendered_single), ("multi-replica", rendered_multi)):
    imgs = re.findall(r'(?m)^\s*image:\s*"?([^"\s]+)"?\s*$', rendered)
    if not imgs:
        raise SystemExit(f"FATAL: {label} {mode_name} helm template produced zero container image lines")
    for img in imgs:
        if img != archive_image_uri:
            raise SystemExit(
                f"FATAL: {label} {mode_name} rendered container image '{img}' does not match chart image '{archive_image_uri}'"
            )
        if want_uri and img != want_uri:
            raise SystemExit(
                f"FATAL: {label} {mode_name} rendered container image '{img}' does not match destination image URI '{want_uri}'"
            )
PY
}

echo "==> Validating Helm chart & candidate archive for version ${EXPECTED_VERSION}..."
helm lint "${REPO_ROOT}/deploy/helm/bedrock-guard"

CHART_TGZ=""
CHART_SHA256=""
PULLED_CHART_TGZ=""
PULLED_CHART_SHA256=""
CHART_DIGEST_VERIFIED="false"
OCI_CHART_LAYER_VERIFIED="false"

if [[ -n "$CHART_TGZ_INPUT" ]]; then
  if [[ ! -f "$CHART_TGZ_INPUT" ]]; then
    echo "FATAL: supplied --chart-tgz '${CHART_TGZ_INPUT}' does not exist" >&2
    exit 1
  fi
  CHART_TGZ="$CHART_TGZ_INPUT"
  verify_chart_target_and_archive "$CHART_TGZ" "$CHART_TGZ" "candidate"
  CHART_SHA256="sha256:$(sha256sum "$CHART_TGZ" | awk '{print $1}')"
  echo "    OK: saved candidate Helm chart archive verified at ${CHART_TGZ} (${CHART_SHA256})"
  if [[ -n "$EXPECTED_CHART_SHA256" ]]; then
    if [[ "$CHART_SHA256" != "$EXPECTED_CHART_SHA256" ]]; then
      echo "FATAL: candidate Helm chart digest '${CHART_SHA256}' does not match --expected-chart-sha256 '${EXPECTED_CHART_SHA256}'" >&2
      exit 1
    fi
    CHART_DIGEST_VERIFIED="true"
  fi
fi

if [[ -n "$CHART_OCI_URI" ]]; then
  echo "==> Pulling OCI Helm chart ${CHART_OCI_URI} (version ${EXPECTED_VERSION}) for byte-level archive comparison..."
  PULL_TMP="$(mktemp -d "${OUT_DIR}/pulled-chart-XXXXXX")"
  PULL_ARGS=("$CHART_OCI_URI" --version "$EXPECTED_VERSION" --destination "$PULL_TMP")
  if [[ "$HELM_PLAIN_HTTP" == "true" ]]; then
    PULL_ARGS+=(--plain-http)
  fi
  helm pull "${PULL_ARGS[@]}" >/dev/null
  PULLED_CHART_TGZ="${PULL_TMP}/bedrock-guard-${EXPECTED_VERSION}.tgz"
  if [[ ! -f "$PULLED_CHART_TGZ" ]]; then
    echo "FATAL: helm pull did not produce expected '${PULLED_CHART_TGZ}'" >&2
    exit 1
  fi
  verify_chart_target_and_archive "$PULLED_CHART_TGZ" "$PULLED_CHART_TGZ" "pulled-oci"
  PULLED_CHART_SHA256="sha256:$(sha256sum "$PULLED_CHART_TGZ" | awk '{print $1}')"

  if [[ -n "$EXPECTED_CHART_SHA256" ]]; then
    if [[ "$PULLED_CHART_SHA256" != "$EXPECTED_CHART_SHA256" ]]; then
      echo "FATAL: pulled OCI chart layer digest '${PULLED_CHART_SHA256}' does not match expected candidate digest '${EXPECTED_CHART_SHA256}'" >&2
      exit 1
    fi
    CHART_DIGEST_VERIFIED="true"
  fi

  if [[ -n "$CHART_TGZ" ]]; then
    if [[ "$PULLED_CHART_SHA256" != "$CHART_SHA256" ]] || ! cmp -s "$CHART_TGZ" "$PULLED_CHART_TGZ"; then
      echo "FATAL: pulled OCI chart archive (${PULLED_CHART_SHA256}) is not byte-identical to candidate archive ${CHART_TGZ} (${CHART_SHA256})! Promote the exact saved candidate .tgz instead of repackaging." >&2
      exit 1
    fi
  else
    CHART_TGZ="${OUT_DIR}/bedrock-guard-${EXPECTED_VERSION}.tgz"
    cp "$PULLED_CHART_TGZ" "$CHART_TGZ"
    CHART_SHA256="$PULLED_CHART_SHA256"
  fi
  OCI_CHART_LAYER_VERIFIED="true"
  echo "    OK: pulled OCI chart layer verified (${PULLED_CHART_SHA256})."
elif [[ -z "$CHART_TGZ" ]]; then
  helm package "${REPO_ROOT}/deploy/helm/bedrock-guard" -d "$OUT_DIR" >/dev/null
  CHART_TGZ="${OUT_DIR}/bedrock-guard-${EXPECTED_VERSION}.tgz"
  if [[ ! -f "$CHART_TGZ" ]]; then
    echo "FATAL: expected packaged chart '${CHART_TGZ}' was not produced" >&2
    exit 1
  fi
  verify_chart_target_and_archive "$CHART_TGZ" "$CHART_TGZ" "packaged-candidate"
  CHART_SHA256="sha256:$(sha256sum "$CHART_TGZ" | awk '{print $1}')"
  echo "    OK: candidate Helm chart packaged & saved for promotion at ${CHART_TGZ} (${CHART_SHA256})"
  if [[ -n "$EXPECTED_CHART_SHA256" ]]; then
    if [[ "$CHART_SHA256" != "$EXPECTED_CHART_SHA256" ]]; then
      echo "FATAL: packaged Helm chart digest '${CHART_SHA256}' does not match --expected-chart-sha256 '${EXPECTED_CHART_SHA256}' (pass --chart-tgz <saved-candidate.tgz> to reuse a previously packaged archive)" >&2
      exit 1
    fi
    CHART_DIGEST_VERIFIED="true"
  fi
fi

python3 - \
  "$OUT_DIR/release-gate-report.json" \
  "$EXPECTED_VERSION" \
  "$GIT_HEAD_SHA" \
  "$VERIFICATION_MODE" \
  "$DELIVERED_TAG_VERIFIED" \
  "$MANIFEST_URI" \
  "$MANIFEST_DIGEST" \
  "$EXPECTED_INDEX_DIGEST" \
  "$INDEX_DIGEST_VERIFIED" \
  "$CHART_TGZ" \
  "$CHART_SHA256" \
  "$CHART_OCI_URI" \
  "$PULLED_CHART_SHA256" \
  "$EXPECTED_CHART_SHA256" \
  "$CHART_DIGEST_VERIFIED" \
  "$OCI_CHART_LAYER_VERIFIED" \
  "$PLATFORMS_NDJSON" \
  "$SCANS_NDJSON" \
  "$SAVE_CANDIDATE_FILE" \
  "$FROM_CANDIDATE_FILE" <<'PY'
import datetime, json, os, sys

(
    out_path,
    expected_ver,
    git_head_sha,
    verification_mode,
    delivered_tag_verified_s,
    manifest_uri,
    manifest_digest,
    expected_index_digest,
    index_verified_s,
    chart_tgz,
    chart_sha,
    chart_oci_uri,
    pulled_chart_sha,
    expected_chart_sha,
    chart_verified_s,
    oci_chart_verified_s,
    platforms_ndjson,
    scans_ndjson,
    save_candidate_file,
    from_candidate_file,
) = sys.argv[1:22]

platforms = []
with open(platforms_ndjson, "r", encoding="utf-8") as fh:
    for line in fh:
        if line.strip():
            platforms.append(json.loads(line))

scans = []
with open(scans_ndjson, "r", encoding="utf-8") as fh:
    for line in fh:
        if line.strip():
            scans.append(json.loads(line))

child_digests = {p["platform"]: p["childDigest"] for p in platforms if p.get("childDigest")}
sbom_by_platform = {s["platform"]: s["sbomSha256"] for s in scans}
now_utc = datetime.datetime.now(datetime.timezone.utc).isoformat()
abs_chart_tgz = os.path.abspath(chart_tgz) if chart_tgz else ""

report = {
    "timestampUtc": now_utc,
    "expectedVersion": expected_ver,
    "gitHeadSha": git_head_sha,
    "verificationMode": verification_mode,
    "deliveredTagVerified": delivered_tag_verified_s == "true",
    "candidateAttestationSource": from_candidate_file,
    "manifestUri": manifest_uri,
    "manifestDigest": manifest_digest,
    "manifestIndexDigest": manifest_digest,
    "expectedIndexDigest": expected_index_digest,
    "candidateIndexDigestVerified": index_verified_s == "true",
    "childPlatformDigests": child_digests,
    "verifiedPlatforms": platforms,
    "perPlatformSecurityScans": scans,
    "sbomSha256ByPlatform": sbom_by_platform,
    "chartPackage": abs_chart_tgz,
    "chartSha256": chart_sha,
    "chartOciUri": chart_oci_uri,
    "pulledChartSha256": pulled_chart_sha,
    "expectedChartSha256": expected_chart_sha,
    "candidateChartDigestVerified": chart_verified_s == "true",
    "ociChartLayerByteIdentical": oci_chart_verified_s == "true",
    "status": "PASS",
}
with open(out_path, "w", encoding="utf-8") as fh:
    json.dump(report, fh, indent=2)
print(f"==> Release gate summary written to {out_path}")

if save_candidate_file:
    for req_plat in ("linux/amd64", "linux/arm64"):
        if not child_digests.get(req_plat):
            raise SystemExit(
                f"FATAL: --save-candidate-file requires verified child digest for {req_plat}, found {child_digests}"
            )
    cand_dir = os.path.dirname(os.path.abspath(save_candidate_file))
    if cand_dir:
        os.makedirs(cand_dir, exist_ok=True)
    attestation = {
        "timestampUtc": now_utc,
        "expectedVersion": expected_ver,
        "gitHeadSha": git_head_sha,
        "verificationMode": verification_mode,
        "candidateManifestUri": manifest_uri,
        "candidateManifestIndexDigest": manifest_digest,
        "candidateChildPlatformDigests": child_digests,
        "candidateChartTgz": abs_chart_tgz,
        "candidateChartSha256": chart_sha,
    }
    with open(save_candidate_file, "w", encoding="utf-8") as fh:
        json.dump(attestation, fh, indent=2)
    print(f"==> Saved pre-promotion candidate attestation to {save_candidate_file}")
PY
