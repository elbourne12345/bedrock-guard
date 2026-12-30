#!/usr/bin/env bash
set -euo pipefail

# verify-release-artifacts.sh
# Enforces TEST_PLAN.md Section 1 blocking release-artifact gates:
#   1. govulncheck ./... == 0 reachable vulnerabilities
#   2. Every platform in the target manifest list (or local --amd64-image / --arm64-image)
#      contains a /bedrock-guard ELF binary whose e_machine matches the platform
#      (linux/amd64 -> 62 EM_X86_64; linux/arm64 -> 183 EM_AARCH64).
#   3. Trivy image scan == 0 HIGH/CRITICAL vulnerabilities + SPDX JSON SBOM output.
#   4. Helm chart lint + template (single-replica & multi-replica DynamoDB) + SHA-256 digest.
#   5. Optional --check-tag-unused <image-uri> guard refusing to reuse or overwrite an existing tag.

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
MANIFEST_URI=""
AMD64_IMAGE=""
ARM64_IMAGE=""
CHECK_TAG_UNUSED=""
EXPECTED_VERSION=""
OUT_DIR="/tmp/bedrock-guard-release-gates"
SKIP_GOVULNCHECK="false"
SKIP_TRIVY="false"

usage() {
  cat >&2 <<EOF
Usage: $0 [options]
  --manifest-uri <uri>       Remote multi-arch manifest list URI to pull and verify every platform
  --amd64-image <ref>        Local or remote linux/amd64 image reference
  --arm64-image <ref>        Local or remote linux/arm64 image reference
  --expected-version <ver>   Expected SemVer tag for packaged /bedrock-guard binary (defaults to ./VERSION)
  --check-tag-unused <uri>   Fail if <uri> already exists in its registry (prevents tag overwrite)
  --out-dir <dir>            Output directory for SBOM, packaged Helm chart, and summary JSON
  --skip-govulncheck         Skip govulncheck (when already run in an earlier CI step)
  --skip-trivy               Skip Trivy scan/SBOM (when run in a dedicated CI step)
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

# When --manifest-uri carries an explicit SemVer tag (e.g. repo:1.0.1), verify it agrees with EXPECTED_VERSION.
if [[ -n "$MANIFEST_URI" && "$MANIFEST_URI" != *"@"* ]]; then
  URI_LAST_SEG="${MANIFEST_URI##*/}"
  if [[ "$URI_LAST_SEG" == *":"* ]]; then
    URI_TAG="${URI_LAST_SEG##*:}"
    SEMVER_RE='^(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)(-[0-9A-Za-z-]+(\.[0-9A-Za-z-]+)*)?$'
    if [[ "$URI_TAG" =~ $SEMVER_RE && "$URI_TAG" != "$EXPECTED_VERSION" ]]; then
      echo "FATAL: manifest URI tag '${URI_TAG}' disagrees with expected release version '${EXPECTED_VERSION}'" >&2
      exit 1
    fi
  fi
fi

mkdir -p "$OUT_DIR"
PLATFORMS_NDJSON="${OUT_DIR}/verified-platforms.ndjson"
: > "$PLATFORMS_NDJSON"

if [[ -n "$CHECK_TAG_UNUSED" ]]; then
  echo "==> Checking immutable tag protection for ${CHECK_TAG_UNUSED}..."
  if docker buildx imagetools inspect "$CHECK_TAG_UNUSED" >/dev/null 2>&1; then
    echo "FATAL: tag '${CHECK_TAG_UNUSED}' already exists in the registry! Never reuse or overwrite a published tag." >&2
    exit 1
  fi
  echo "    OK: tag '${CHECK_TAG_UNUSED}' is unused."
fi

if [[ "$SKIP_GOVULNCHECK" != "true" ]]; then
  echo "==> Running govulncheck ./..."
  (cd "$REPO_ROOT" && govulncheck ./...)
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

MANIFEST_DIGEST=""
if [[ -n "$MANIFEST_URI" ]]; then
  echo "==> Inspecting every platform in remote manifest list ${MANIFEST_URI} (expected version ${EXPECTED_VERSION})..."
  RAW_MANIFEST="$(docker buildx imagetools inspect --raw "$MANIFEST_URI")"
  MANIFEST_DIGEST="sha256:$(printf '%s' "$RAW_MANIFEST" | sha256sum | awk '{print $1}')"
  echo "    Manifest index digest: ${MANIFEST_DIGEST}"

  PLATFORMS="$(python3 - "$RAW_MANIFEST" <<'PY'
import json, sys
doc = json.loads(sys.argv[1])
manifests = doc.get("manifests")
if not manifests:
    raise SystemExit("FATAL: target URI is a single-arch manifest, not a multi-arch manifest list")
seen = []
for m in manifests:
    p = m.get("platform", {})
    os_name = p.get("os", "")
    arch = p.get("architecture", "")
    if os_name == "unknown" or arch == "unknown":
        continue
    digest = m.get("digest", "")
    seen.append(f"{os_name}/{arch}@{digest}")
for req in ("linux/amd64@", "linux/arm64@"):
    if not any(s.startswith(req) for s in seen):
        raise SystemExit(f"FATAL: manifest list missing required platform {req[:-1]} (found: {seen})")
for s in seen:
    print(s)
PY
)"
  REPO_BASE="${MANIFEST_URI%@*}"
  if [[ "${REPO_BASE##*/}" == *":"* ]]; then
    REPO_BASE="${REPO_BASE%:*}"
  fi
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
  done <<< "$PLATFORMS"
fi

if [[ -n "$AMD64_IMAGE" ]]; then
  echo "==> Verifying linux/amd64 ELF binary & version (${EXPECTED_VERSION}) in ${AMD64_IMAGE}..."
  check_platform_elf "$AMD64_IMAGE" "linux/amd64" 62 ""
fi

if [[ -n "$ARM64_IMAGE" ]]; then
  echo "==> Verifying linux/arm64 ELF binary & version (${EXPECTED_VERSION}) in ${ARM64_IMAGE}..."
  check_platform_elf "$ARM64_IMAGE" "linux/arm64" 183 ""
fi

SBOM_SHA256=""
if [[ "$SKIP_TRIVY" != "true" ]]; then
  SCAN_TARGETS=()
  [[ -n "$MANIFEST_URI" ]] && SCAN_TARGETS+=("$MANIFEST_URI")
  [[ -n "$AMD64_IMAGE" ]] && SCAN_TARGETS+=("$AMD64_IMAGE")
  [[ -n "$ARM64_IMAGE" ]] && SCAN_TARGETS+=("$ARM64_IMAGE")
  for target in "${SCAN_TARGETS[@]}"; do
    echo "==> Running Trivy HIGH/CRITICAL scan on ${target}..."
    trivy image --severity HIGH,CRITICAL --exit-code 1 "$target"
  done
  if [[ ${#SCAN_TARGETS[@]} -gt 0 ]]; then
    SBOM_PATH="${OUT_DIR}/sbom.spdx.json"
    echo "==> Generating SPDX JSON SBOM at ${SBOM_PATH}..."
    trivy image --format spdx-json --output "$SBOM_PATH" "${SCAN_TARGETS[0]}"
    SBOM_SHA256="sha256:$(sha256sum "$SBOM_PATH" | awk '{print $1}')"
    echo "    OK: SPDX SBOM generated (${SBOM_SHA256})."
  fi
fi

echo "==> Validating & packaging Helm chart..."
helm lint "${REPO_ROOT}/deploy/helm/bedrock-guard"
helm template bedrock-guard "${REPO_ROOT}/deploy/helm/bedrock-guard" >/dev/null
helm template bedrock-guard "${REPO_ROOT}/deploy/helm/bedrock-guard" \
  --set replicaCount=2 \
  --set env.BG_STATE_BACKEND=dynamodb \
  --set env.BG_DYNAMODB_TABLE=bedrock-guard-ledger >/dev/null
helm package "${REPO_ROOT}/deploy/helm/bedrock-guard" -d "$OUT_DIR" >/dev/null
CHART_TGZ="$(ls -1t "${OUT_DIR}"/bedrock-guard-*.tgz | head -n 1)"
CHART_SHA256="sha256:$(sha256sum "$CHART_TGZ" | awk '{print $1}')"
echo "    OK: Helm chart packaged at ${CHART_TGZ} (${CHART_SHA256})"

python3 - "$OUT_DIR/release-gate-report.json" "$EXPECTED_VERSION" "$MANIFEST_URI" "$MANIFEST_DIGEST" "$SBOM_SHA256" "$CHART_TGZ" "$CHART_SHA256" "$PLATFORMS_NDJSON" <<'PY'
import datetime, json, sys
out_path, expected_ver, manifest_uri, manifest_digest, sbom_sha, chart_tgz, chart_sha, ndjson_path = sys.argv[1:9]
platforms = []
with open(ndjson_path, "r", encoding="utf-8") as fh:
    for line in fh:
        if line.strip():
            platforms.append(json.loads(line))
child_digests = {
    p["platform"]: p["childDigest"]
    for p in platforms
    if p.get("childDigest")
}
report = {
    "timestampUtc": datetime.datetime.now(datetime.timezone.utc).isoformat(),
    "expectedVersion": expected_ver,
    "manifestUri": manifest_uri,
    "manifestDigest": manifest_digest,
    "manifestIndexDigest": manifest_digest,
    "childPlatformDigests": child_digests,
    "verifiedPlatforms": platforms,
    "sbomSha256": sbom_sha,
    "chartPackage": chart_tgz,
    "chartSha256": chart_sha,
    "status": "PASS",
}
with open(out_path, "w", encoding="utf-8") as fh:
    json.dump(report, fh, indent=2)
print(f"==> Release gate summary written to {out_path}")
PY
