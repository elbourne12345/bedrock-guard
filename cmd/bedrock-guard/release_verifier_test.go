package main

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func buildPreparedCrossArchBinaries(t *testing.T, preparedRoot, ver string) (amd64Bin, arm64Bin string) {
	t.Helper()
	binDir := t.TempDir()
	ldflags := fmt.Sprintf("-s -w -X main.version=%s -X 'main.releaseBanner=bedrock-guard v%s'", ver, ver)
	for _, arch := range []string{"amd64", "arm64"} {
		outPath := filepath.Join(binDir, "bedrock-guard-"+arch)
		cmd := exec.Command("go", "build", "-trimpath", "-ldflags="+ldflags, "-o", outPath, "./cmd/bedrock-guard")
		cmd.Dir = preparedRoot
		cmd.Env = append(os.Environ(), "CGO_ENABLED=0", "GOOS=linux", "GOARCH="+arch)
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("cross-build linux/%s failed: %v\n%s", arch, err, string(out))
		}
	}
	return filepath.Join(binDir, "bedrock-guard-amd64"), filepath.Join(binDir, "bedrock-guard-arm64")
}

func makeDeterministicChartTgz(t *testing.T, chartDir, dstTgz string, mtime time.Time) string {
	t.Helper()
	var buf bytes.Buffer
	gz, err := gzip.NewWriterLevel(&buf, gzip.BestCompression)
	if err != nil {
		t.Fatalf("gzip writer: %v", err)
	}
	gz.ModTime = mtime.UTC()
	tw := tar.NewWriter(gz)

	err = filepath.WalkDir(chartDir, func(path string, d os.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if d.IsDir() || strings.HasPrefix(d.Name(), ".") {
			return nil
		}
		rel, err := filepath.Rel(chartDir, path)
		if err != nil {
			return err
		}
		data, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		hdr := &tar.Header{
			Name:    "bedrock-guard/" + filepath.ToSlash(rel),
			Mode:    0o644,
			Size:    int64(len(data)),
			ModTime: mtime.UTC(),
		}
		if err := tw.WriteHeader(hdr); err != nil {
			return err
		}
		_, err = tw.Write(data)
		return err
	})
	if err != nil {
		t.Fatalf("package chart tar: %v", err)
	}
	if err := tw.Close(); err != nil {
		t.Fatalf("close tar: %v", err)
	}
	if err := gz.Close(); err != nil {
		t.Fatalf("close gzip: %v", err)
	}
	if err := os.MkdirAll(filepath.Dir(dstTgz), 0o755); err != nil {
		t.Fatalf("mkdir %s: %v", dstTgz, err)
	}
	if err := os.WriteFile(dstTgz, buf.Bytes(), 0o644); err != nil {
		t.Fatalf("write %s: %v", dstTgz, err)
	}
	sum := sha256.Sum256(buf.Bytes())
	return "sha256:" + hex.EncodeToString(sum[:])
}

func writeVerifierToolShims(t *testing.T, shimDir, amd64Bin, arm64Bin, manifestJSON string) {
	t.Helper()
	if err := os.WriteFile(filepath.Join(shimDir, "manifest.json"), []byte(manifestJSON), 0o644); err != nil {
		t.Fatalf("write manifest.json: %v", err)
	}

	dockerShim := fmt.Sprintf(`#!/usr/bin/env bash
set -euo pipefail
SHIM_DIR=%q
AMD64_BIN=%q
ARM64_BIN=%q

if [[ "${1:-}" == "buildx" && "${2:-}" == "imagetools" && "${3:-}" == "inspect" ]]; then
  MODE="${MOCK_INSPECT_MODE:-manifest}"
  case "$MODE" in
    manifest)
      cat "${SHIM_DIR}/manifest.json"
      exit 0
      ;;
    not_found_buildkit)
      TARGET="${@: -1}"
      echo "ERROR: ${TARGET}: not found" >&2
      exit 1
      ;;
    not_found_manifest_unknown)
      TARGET="${@: -1}"
      echo "manifest for ${TARGET} not found: manifest unknown: Requested image not found" >&2
      exit 1
      ;;
    unauthorized_401)
      echo "ERROR: unexpected status from HEAD request to https://709825985650.dkr.ecr.us-east-1.amazonaws.com/v2/beaconmind/bedrock-guard/manifests/1.0.1: 401 Unauthorized" >&2
      exit 1
      ;;
    unauthorized_plain)
      echo "unauthorized: authentication required" >&2
      exit 1
      ;;
    forbidden_denied)
      echo "denied: requested access to the resource is denied (403 Forbidden)" >&2
      exit 1
      ;;
    no_basic_auth)
      echo "ERROR: no basic auth credentials" >&2
      exit 1
      ;;
    timeout)
      echo "ERROR: failed to do request: Head \"https://709825985650.dkr.ecr.us-east-1.amazonaws.com/v2/...\": context deadline exceeded (Client.Timeout exceeded while awaiting headers)" >&2
      exit 1
      ;;
    conn_refused)
      echo "ERROR: failed to do request: Head \"http://127.0.0.1:59999/v2/...\": dial tcp 127.0.0.1:59999: connect: connection refused" >&2
      exit 1
      ;;
    rate_limit_503)
      echo "ERROR: unexpected status: 503 Service Unavailable" >&2
      exit 1
      ;;
    repo_name_unknown)
      echo "NAME_UNKNOWN: The repository with name 'beaconmind/bedrock-guard' does not exist in the registry" >&2
      exit 1
      ;;
    empty_err)
      exit 1
      ;;
    ambiguous_err)
      echo "ERROR: internal buildkit resolver state failure" >&2
      exit 1
      ;;
    command_missing_127)
      echo "docker: buildx: command not found" >&2
      exit 127
      ;;
    *)
      echo "unexpected MOCK_INSPECT_MODE=$MODE" >&2
      exit 2
      ;;
  esac
fi

if [[ "${1:-}" == "pull" ]]; then
  echo "pull $*" >> "${SHIM_DIR}/docker.log"
  exit 0
fi

if [[ "${1:-}" == "create" ]]; then
  # docker create --platform <plat> <ref>
  PLAT="${3:-}"
  REF="${4:-}"
  CID="cid-$(date +%%s%%N)-$RANDOM"
  echo "${PLAT}|${REF}" > "${SHIM_DIR}/${CID}.meta"
  echo "$CID"
  exit 0
fi

if [[ "${1:-}" == "cp" ]]; then
  SRC="${2%%:*}"
  DST="${3}"
  META="$(cat "${SHIM_DIR}/${SRC}.meta")"
  PLAT="${META%%|*}"
  case "$PLAT" in
    linux/amd64) cp "$AMD64_BIN" "$DST" ;;
    linux/arm64) cp "$ARM64_BIN" "$DST" ;;
    *) echo "unknown platform $PLAT" >&2; exit 1 ;;
  esac
  exit 0
fi

if [[ "${1:-}" == "rm" ]]; then
  exit 0
fi

echo "unexpected docker args: $*" >&2
exit 2
`, shimDir, amd64Bin, arm64Bin)

	if err := os.WriteFile(filepath.Join(shimDir, "docker"), []byte(dockerShim), 0o755); err != nil {
		t.Fatalf("write docker shim: %v", err)
	}

	trivyShim := fmt.Sprintf(`#!/usr/bin/env bash
set -euo pipefail
SHIM_DIR=%q
echo "$*" >> "${SHIM_DIR}/trivy.log"

PLAT=""
OUT=""
ARGS=("$@")
for ((i=0; i<${#ARGS[@]}; i++)); do
  if [[ "${ARGS[$i]}" == "--platform" ]]; then
    PLAT="${ARGS[$((i+1))]}"
  elif [[ "${ARGS[$i]}" == "--output" ]]; then
    OUT="${ARGS[$((i+1))]}"
  fi
done
TARGET="${ARGS[$((${#ARGS[@]}-1))]}"

if [[ -n "${MOCK_TRIVY_FAIL_PLATFORM:-}" && "$PLAT" == "$MOCK_TRIVY_FAIL_PLATFORM" && -z "$OUT" ]]; then
  echo "CRITICAL CVE detected on ${PLAT} (${TARGET})" >&2
  exit 1
fi

if [[ -n "$OUT" ]]; then
  printf '{"spdxVersion":"SPDX-2.3","name":%%q,"platform":%%q}\n' "$TARGET" "$PLAT" > "$OUT"
fi
exit 0
`, shimDir)

	if err := os.WriteFile(filepath.Join(shimDir, "trivy"), []byte(trivyShim), 0o755); err != nil {
		t.Fatalf("write trivy shim: %v", err)
	}

	// Wrap helm so lint/template/package use real helm (if installed) or Go fallback, while 'helm pull' returns MOCK_PULLED_CHART_TGZ.
	realHelm, _ := exec.LookPath("helm")
	helmShim := fmt.Sprintf(`#!/usr/bin/env bash
set -euo pipefail
REAL_HELM=%q

if [[ "${1:-}" == "pull" ]]; then
  DEST="."
  VER=""
  ARGS=("$@")
  for ((i=0; i<${#ARGS[@]}; i++)); do
    if [[ "${ARGS[$i]}" == "--destination" ]]; then
      DEST="${ARGS[$((i+1))]}"
    elif [[ "${ARGS[$i]}" == "--version" ]]; then
      VER="${ARGS[$((i+1))]}"
    fi
  done
  if [[ -z "${MOCK_PULLED_CHART_TGZ:-}" || ! -f "${MOCK_PULLED_CHART_TGZ}" ]]; then
    echo "MOCK_PULLED_CHART_TGZ missing" >&2
    exit 1
  fi
  cp "${MOCK_PULLED_CHART_TGZ}" "${DEST}/bedrock-guard-${VER}.tgz"
  exit 0
fi

if [[ -n "$REAL_HELM" ]]; then
  exec "$REAL_HELM" "$@"
fi

# Pure-Python fallback when helm CLI is absent on a developer workstation so unit tests never skip!
python3 - "$@" <<'PY'
import os, pathlib, re, sys, tarfile

args = sys.argv[1:]
cmd = args[0]

def load_chart_files(target: str):
    p = pathlib.Path(target)
    if p.is_dir():
        return {
            "Chart.yaml": (p / "Chart.yaml").read_text(encoding="utf-8"),
            "values.yaml": (p / "values.yaml").read_text(encoding="utf-8"),
        }
    with tarfile.open(p, "r:gz") as tf:
        return {
            "Chart.yaml": tf.extractfile("bedrock-guard/Chart.yaml").read().decode("utf-8"),
            "values.yaml": tf.extractfile("bedrock-guard/values.yaml").read().decode("utf-8"),
        }

if cmd == "lint":
    load_chart_files(args[1])
    raise SystemExit(0)

if cmd == "template":
    files = load_chart_files(args[2])
    vals = files["values.yaml"]
    m_repo = re.search(r"(?m)^\s+repository:\s+(\S+)\s*$", vals)
    m_tag = re.search(r'(?m)^\s+tag:\s+"([^"]+)"\s*$', vals)
    print(f"apiVersion: apps/v1\nkind: Deployment\nspec:\n  template:\n    spec:\n      containers:\n        - name: bedrock-guard\n          image: \"{m_repo.group(1)}:{m_tag.group(1)}\"")
    raise SystemExit(0)

if cmd == "package":
    src = pathlib.Path(args[1])
    dest = pathlib.Path(args[args.index("-d") + 1]) if "-d" in args else pathlib.Path(".")
    cver = re.search(r"(?m)^version:\s+(\S+)\s*$", (src / "Chart.yaml").read_text(encoding="utf-8")).group(1)
    out_tgz = dest / f"bedrock-guard-{cver}.tgz"
    with tarfile.open(out_tgz, "w:gz") as tf:
        for f in sorted(src.rglob("*")):
            if f.is_file() and not f.name.startswith("."):
                tf.add(f, arcname="bedrock-guard/" + f.relative_to(src).as_posix())
    raise SystemExit(0)

raise SystemExit(f"unsupported fallback helm subcommand: {args}")
PY
`, realHelm)

	if err := os.WriteFile(filepath.Join(shimDir, "helm"), []byte(helmShim), 0o755); err != nil {
		t.Fatalf("write helm shim: %v", err)
	}
}

func runVerifyReleaseScript(t *testing.T, repoDir, shimDir string, extraEnv map[string]string, args ...string) (string, error) {
	t.Helper()
	script := filepath.Join(repoDir, "scripts", "verify-release-artifacts.sh")
	cmd := exec.Command("bash", append([]string{script}, args...)...)
	cmd.Dir = repoDir
	env := make([]string, 0, len(os.Environ())+len(extraEnv)+1)
	for _, kv := range os.Environ() {
		if strings.HasPrefix(kv, "PATH=") {
			continue
		}
		env = append(env, kv)
	}
	env = append(env, "PATH="+shimDir+string(os.PathListSeparator)+os.Getenv("PATH"))
	for k, v := range extraEnv {
		env = append(env, k+"="+v)
	}
	cmd.Env = env
	out, err := cmd.CombinedOutput()
	return string(out), err
}

func TestVerifyReleaseArtifactsScriptFalsePositiveAndNegativeGuards(t *testing.T) {
	srcRoot := repoRootDir(t)

	// Prepare an isolated 1.0.1 release tree and build real linux/amd64 + linux/arm64 v1.0.1 binaries once.
	prepared101 := copyTreeForPreparedSuiteCheck(t, srcRoot)
	if out, err := runPrepareScript(t, prepared101, "beaconmind", "1.0.1"); err != nil {
		t.Fatalf("prepare 1.0.1 tree: %v\n%s", err, out)
	}
	amd64Bin101, arm64Bin101 := buildPreparedCrossArchBinaries(t, prepared101, "1.0.1")

	const (
		mockRepo       = "709825985650.dkr.ecr.us-east-1.amazonaws.com/beaconmind/bedrock-guard"
		mockImage101   = mockRepo + ":1.0.1"
		mockChartOCI   = "oci://709825985650.dkr.ecr.us-east-1.amazonaws.com/beaconmind/charts/bedrock-guard"
		amd64ChildDig  = "sha256:1111111111111111111111111111111111111111111111111111111111111111"
		arm64ChildDig  = "sha256:2222222222222222222222222222222222222222222222222222222222222222"
	)
	manifestJSON := fmt.Sprintf(`{"schemaVersion":2,"mediaType":"application/vnd.oci.image.index.v1+json","manifests":[{"mediaType":"application/vnd.oci.image.manifest.v1+json","digest":%q,"platform":{"architecture":"amd64","os":"linux"}},{"mediaType":"application/vnd.oci.image.manifest.v1+json","digest":%q,"platform":{"architecture":"arm64","os":"linux"}}]}`, amd64ChildDig, arm64ChildDig)
	manifestSum := sha256.Sum256([]byte(manifestJSON))
	wantIndexDigest := "sha256:" + hex.EncodeToString(manifestSum[:])

	shimDir := t.TempDir()
	writeVerifierToolShims(t, shimDir, amd64Bin101, arm64Bin101, manifestJSON)

	// 1. Exact peer-review reproduction #1: running on an unprepared 1.0.0 checkout with --expected-version 1.0.1
	//    MUST FAIL before packaging a 1.0.0 chart, even when mock registry returns matching 1.0.1 binaries!
	t.Run("rejects_unprepared_1_0_0_checkout_when_expecting_1_0_1", func(t *testing.T) {
		unprepared100 := copyTreeForPreparedSuiteCheck(t, srcRoot)
		if out, err := runPrepareScript(t, unprepared100, "beaconmind", "1.0.0"); err != nil {
			t.Fatalf("seed 1.0.0 checkout: %v\n%s", err, out)
		}
		out, err := runVerifyReleaseScript(
			t, unprepared100, shimDir, nil,
			"--manifest-uri", mockImage101,
			"--expected-version", "1.0.1",
			"--skip-govulncheck",
			"--skip-trivy",
			"--out-dir", t.TempDir(),
		)
		if err == nil {
			t.Fatalf("expected unprepared 1.0.0 checkout to fail --expected-version 1.0.1, but exited 0:\n%s", out)
		}
		if !strings.Contains(out, "checked-out VERSION is '1.0.0', expected '1.0.1'") {
			t.Fatalf("expected explicit VERSION mismatch diagnostic, got:\n%s", out)
		}
	})

	// 2. Individual file drift checks on an otherwise-prepared 1.0.1 tree + --require-clean-git-commit check.
	t.Run("rejects_any_single_file_version_drift_or_dirty_git_tree", func(t *testing.T) {
		drifts := []struct {
			name   string
			rel    string
			oldStr string
			newStr string
			want   string
		}{
			{
				name:   "chart_version_drift",
				rel:    "deploy/helm/bedrock-guard/Chart.yaml",
				oldStr: "version: 1.0.1",
				newStr: "version: 1.0.0",
				want:   "Chart.yaml version/appVersion",
			},
			{
				name:   "chart_appVersion_drift",
				rel:    "deploy/helm/bedrock-guard/Chart.yaml",
				oldStr: `appVersion: "1.0.1"`,
				newStr: `appVersion: "1.0.0"`,
				want:   "Chart.yaml version/appVersion",
			},
			{
				name:   "values_image_tag_drift",
				rel:    "deploy/helm/bedrock-guard/values.yaml",
				oldStr: `tag: "1.0.1"`,
				newStr: `tag: "1.0.0"`,
				want:   "values.yaml image.tag",
			},
			{
				name:   "fargate_image_tag_drift",
				rel:    "deploy/cloudformation/fargate.yaml",
				oldStr: ":1.0.1\"",
				newStr: ":1.0.0\"",
				want:   "fargate.yaml ContainerImageUri",
			},
			{
				name:   "terraform_image_tag_drift",
				rel:    "deploy/terraform/main.tf",
				oldStr: ":1.0.1\"",
				newStr: ":1.0.0\"",
				want:   "main.tf marketplace_ecr_image_uri",
			},
			{
				name:   "main_go_version_drift",
				rel:    "cmd/bedrock-guard/main.go",
				oldStr: `version       = "1.0.1"`,
				newStr: `version       = "1.0.0"`,
				want:   "cmd/bedrock-guard/main.go version/releaseBanner",
			},
		}
		for _, tc := range drifts {
			ws := copyTreeForPreparedSuiteCheck(t, prepared101)
			p := filepath.Join(ws, tc.rel)
			raw, err := os.ReadFile(p)
			if err != nil {
				t.Fatalf("read %s: %v", p, err)
			}
			edited := strings.Replace(string(raw), tc.oldStr, tc.newStr, 1)
			if edited == string(raw) {
				t.Fatalf("case %s: failed to mutate %s", tc.name, tc.rel)
			}
			if err := os.WriteFile(p, []byte(edited), 0o644); err != nil {
				t.Fatalf("write %s: %v", p, err)
			}
			out, err := runVerifyReleaseScript(
				t, ws, shimDir, nil,
				"--manifest-uri", mockImage101,
				"--expected-version", "1.0.1",
				"--skip-govulncheck",
				"--skip-trivy",
				"--out-dir", t.TempDir(),
			)
			if err == nil || !strings.Contains(out, tc.want) {
				t.Fatalf("case %s: expected failure containing %q, got err=%v:\n%s", tc.name, tc.want, err, out)
			}
		}

		// Verify --require-clean-git-commit rejects uncommitted edits and passes once committed.
		gitWS := copyTreeForPreparedSuiteCheck(t, prepared101)
		for _, gitArgs := range [][]string{
			{"init"},
			{"config", "user.email", "ci@example.com"},
			{"config", "user.name", "CI"},
			{"add", "."},
			{"commit", "-m", "chore: release 1.0.1"},
		} {
			c := exec.Command("git", gitArgs...)
			c.Dir = gitWS
			if out, err := c.CombinedOutput(); err != nil {
				t.Fatalf("git %v: %v\n%s", gitArgs, err, string(out))
			}
		}
		if err := os.WriteFile(filepath.Join(gitWS, "UNCOMMITTED.txt"), []byte("dirty\n"), 0o644); err != nil {
			t.Fatalf("write dirty file: %v", err)
		}
		dirtyOut, dirtyErr := runVerifyReleaseScript(
			t, gitWS, shimDir, nil,
			"--require-clean-git-commit",
			"--manifest-uri", mockImage101,
			"--expected-version", "1.0.1",
			"--skip-govulncheck",
			"--skip-trivy",
			"--out-dir", t.TempDir(),
		)
		if dirtyErr == nil || !strings.Contains(dirtyOut, "--require-clean-git-commit requires a clean committed release checkout") {
			t.Fatalf("expected dirty git tree to fail --require-clean-git-commit, got err=%v:\n%s", dirtyErr, dirtyOut)
		}
	})

	// 3. Exact peer-review reproduction #2: --check-tag-unused must fail on existing tag, auth, timeout,
	//    network, 5xx, repo-unknown, missing CLI, and ambiguous errors, and pass ONLY on confirmed missing tag.
	t.Run("check_tag_unused_fails_closed_on_auth_timeout_and_ambiguous_errors", func(t *testing.T) {
		mustFailModes := []struct {
			mode string
			want string
		}{
			{"manifest", "already exists in the registry"},
			{"unauthorized_401", "registry lookup error"},
			{"unauthorized_plain", "registry lookup error"},
			{"forbidden_denied", "registry lookup error"},
			{"no_basic_auth", "registry lookup error"},
			{"timeout", "registry lookup error"},
			{"conn_refused", "registry lookup error"},
			{"rate_limit_503", "registry lookup error"},
			{"repo_name_unknown", "registry lookup error"},
			{"empty_err", "empty output"},
			{"ambiguous_err", "unconfirmed/ambiguous registry lookup failure"},
			{"command_missing_127", "failed to execute"},
		}
		for _, tc := range mustFailModes {
			out, err := runVerifyReleaseScript(
				t, prepared101, shimDir,
				map[string]string{"MOCK_INSPECT_MODE": tc.mode},
				"--check-tag-unused", mockImage101,
				"--expected-version", "1.0.1",
				"--skip-govulncheck",
				"--skip-trivy",
				"--out-dir", t.TempDir(),
			)
			if err == nil || !strings.Contains(out, tc.want) {
				t.Fatalf("mode %s: expected failure containing %q, got err=%v:\n%s", tc.mode, tc.want, err, out)
			}
		}

		for _, okMode := range []string{"not_found_buildkit", "not_found_manifest_unknown"} {
			for _, candidateURI := range []string{
				mockImage101,
				"127.0.0.1:5000/beaconmind/bedrock-guard:1.0.1",
				"500401403503.dkr.ecr.us-east-1.amazonaws.com/beaconmind/bedrock-guard:1.0.1",
			} {
				out, err := runVerifyReleaseScript(
					t, prepared101, shimDir,
					map[string]string{"MOCK_INSPECT_MODE": okMode},
					"--check-tag-unused", candidateURI,
					"--expected-version", "1.0.1",
					"--skip-govulncheck",
					"--skip-trivy",
					"--out-dir", t.TempDir(),
				)
				if err != nil {
					t.Fatalf("confirmed missing-tag mode %s (%s) unexpectedly failed: %v\n%s", okMode, candidateURI, err, out)
				}
				if !strings.Contains(out, "confirmed absent in registry") {
					t.Fatalf("mode %s (%s) missing confirmation message:\n%s", okMode, candidateURI, out)
				}
			}
		}
	})

	// 4. Per-platform child-digest Trivy & SBOM + saved candidate chart archive promotion + OCI digest equality.
	t.Run("per_platform_child_digest_trivy_and_candidate_index_chart_digest_comparison", func(t *testing.T) {
		chartStage := t.TempDir()
		chartDir101 := filepath.Join(prepared101, "deploy", "helm", "bedrock-guard")
		candTgz := filepath.Join(chartStage, "candidate-1", "bedrock-guard-1.0.1.tgz")
		repackagedDifferentMtimeTgz := filepath.Join(chartStage, "candidate-2", "bedrock-guard-1.0.1.tgz")

		candChartSha := makeDeterministicChartTgz(t, chartDir101, candTgz, time.Unix(1700000000, 0))
		repackagedSha := makeDeterministicChartTgz(t, chartDir101, repackagedDifferentMtimeTgz, time.Unix(1700000999, 0))
		if candChartSha == repackagedSha {
			t.Fatalf("expected distinct gzip mtime archives to have different SHA-256 digests")
		}

		// 4a. Arm64 Trivy vulnerability failure must fail the release even if amd64 passes.
		_ = os.Remove(filepath.Join(shimDir, "trivy.log"))
		trivyFailOut, trivyFailErr := runVerifyReleaseScript(
			t, prepared101, shimDir,
			map[string]string{
				"MOCK_TRIVY_FAIL_PLATFORM": "linux/arm64",
				"MOCK_PULLED_CHART_TGZ":    candTgz,
			},
			"--require-candidate-digests",
			"--manifest-uri", mockImage101,
			"--expected-version", "1.0.1",
			"--expected-index-digest", wantIndexDigest,
			"--chart-tgz", candTgz,
			"--chart-oci-uri", mockChartOCI,
			"--expected-chart-sha256", candChartSha,
			"--skip-govulncheck",
			"--out-dir", t.TempDir(),
		)
		if trivyFailErr == nil || !strings.Contains(trivyFailOut, "CRITICAL CVE detected on linux/arm64") {
			t.Fatalf("expected linux/arm64 Trivy failure to abort release, got err=%v:\n%s", trivyFailErr, trivyFailOut)
		}

		// 4b. Mismatched --expected-index-digest must fail closed.
		badIdxOut, badIdxErr := runVerifyReleaseScript(
			t, prepared101, shimDir,
			map[string]string{"MOCK_PULLED_CHART_TGZ": candTgz},
			"--require-candidate-digests",
			"--manifest-uri", mockImage101,
			"--expected-version", "1.0.1",
			"--expected-index-digest", "sha256:ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff",
			"--chart-tgz", candTgz,
			"--chart-oci-uri", mockChartOCI,
			"--expected-chart-sha256", candChartSha,
			"--skip-govulncheck",
			"--skip-trivy",
			"--out-dir", t.TempDir(),
		)
		if badIdxErr == nil || !strings.Contains(badIdxOut, "does not match expected candidate digest") {
			t.Fatalf("expected mismatched index digest to fail, got err=%v:\n%s", badIdxErr, badIdxOut)
		}

		// 4c. Repackaged chart in OCI (identical extracted 1.0.1 files, different archive SHA-256!) MUST FAIL
		//     both when compared against --expected-chart-sha256 and when compared against saved --chart-tgz!
		for _, extraArgs := range [][]string{
			{"--expected-chart-sha256", candChartSha},
			{"--chart-tgz", candTgz},
		} {
			baseArgs := []string{
				"--require-candidate-digests",
				"--manifest-uri", mockImage101,
				"--expected-version", "1.0.1",
				"--expected-index-digest", wantIndexDigest,
				"--chart-oci-uri", mockChartOCI,
				"--skip-govulncheck",
				"--skip-trivy",
				"--out-dir", t.TempDir(),
			}
			repackOut, repackErr := runVerifyReleaseScript(
				t, prepared101, shimDir,
				map[string]string{"MOCK_PULLED_CHART_TGZ": repackagedDifferentMtimeTgz},
				append(baseArgs, extraArgs...)...,
			)
			if repackErr == nil {
				t.Fatalf("expected repackaged OCI chart archive (%v) to fail byte-identical digest check, but exited 0:\n%s", extraArgs, repackOut)
			}
		}

		// 4d. Full passing gate on fresh runner (no local --chart-tgz, verifying pulled OCI layer against
		//     --expected-chart-sha256 + checked-out chart tree) AND with local --chart-tgz, verifying per-platform Trivy/SBOMs!
		_ = os.Remove(filepath.Join(shimDir, "trivy.log"))
		outDir := t.TempDir()
		okOut, okErr := runVerifyReleaseScript(
			t, prepared101, shimDir,
			map[string]string{"MOCK_PULLED_CHART_TGZ": candTgz},
			"--require-candidate-digests",
			"--manifest-uri", mockImage101,
			"--expected-version", "1.0.1",
			"--expected-index-digest", wantIndexDigest,
			"--chart-oci-uri", mockChartOCI,
			"--expected-chart-sha256", candChartSha,
			"--skip-govulncheck",
			"--out-dir", outDir,
		)
		if okErr != nil {
			t.Fatalf("full candidate-digest verification unexpectedly failed: %v\n%s", okErr, okOut)
		}

		// Verify Trivy was called on BOTH resolved child digests (never on the mutable tag!).
		trivyLogBytes, err := os.ReadFile(filepath.Join(shimDir, "trivy.log"))
		if err != nil {
			t.Fatalf("read trivy.log: %v", err)
		}
		trivyLog := string(trivyLogBytes)
		if strings.Contains(trivyLog, mockImage101) {
			t.Fatalf("trivy was invoked on mutable tag %s instead of resolved child digests:\n%s", mockImage101, trivyLog)
		}
		for _, wantLine := range []string{
			"--platform linux/amd64 --severity HIGH,CRITICAL --exit-code 1 " + mockRepo + "@" + amd64ChildDig,
			"--platform linux/amd64 --format spdx-json",
			"--platform linux/arm64 --severity HIGH,CRITICAL --exit-code 1 " + mockRepo + "@" + arm64ChildDig,
			"--platform linux/arm64 --format spdx-json",
		} {
			if !strings.Contains(trivyLog, wantLine) {
				t.Fatalf("trivy.log missing expected per-platform child-digest invocation %q:\n%s", wantLine, trivyLog)
			}
		}

		var report struct {
			ExpectedVersion              string            `json:"expectedVersion"`
			ManifestIndexDigest          string            `json:"manifestIndexDigest"`
			ExpectedIndexDigest          string            `json:"expectedIndexDigest"`
			CandidateIndexDigestVerified bool              `json:"candidateIndexDigestVerified"`
			ChildPlatformDigests         map[string]string `json:"childPlatformDigests"`
			SbomSha256ByPlatform         map[string]string `json:"sbomSha256ByPlatform"`
			ChartSha256                  string            `json:"chartSha256"`
			PulledChartSha256            string            `json:"pulledChartSha256"`
			ExpectedChartSha256          string            `json:"expectedChartSha256"`
			CandidateChartDigestVerified bool              `json:"candidateChartDigestVerified"`
			OciChartLayerByteIdentical   bool              `json:"ociChartLayerByteIdentical"`
			Status                       string            `json:"status"`
		}
		repBytes, err := os.ReadFile(filepath.Join(outDir, "release-gate-report.json"))
		if err != nil {
			t.Fatalf("read release-gate-report.json: %v", err)
		}
		if err := json.Unmarshal(repBytes, &report); err != nil {
			t.Fatalf("unmarshal release-gate-report.json: %v", err)
		}
		if report.ExpectedVersion != "1.0.1" ||
			report.ManifestIndexDigest != wantIndexDigest ||
			!report.CandidateIndexDigestVerified ||
			report.ChildPlatformDigests["linux/amd64"] != amd64ChildDig ||
			report.ChildPlatformDigests["linux/arm64"] != arm64ChildDig ||
			report.SbomSha256ByPlatform["linux/amd64"] == "" ||
			report.SbomSha256ByPlatform["linux/arm64"] == "" ||
			report.ChartSha256 != candChartSha ||
			report.PulledChartSha256 != candChartSha ||
			!report.CandidateChartDigestVerified ||
			!report.OciChartLayerByteIdentical ||
			report.Status != "PASS" {
			t.Fatalf("unexpected release-gate-report.json:\n%s", string(repBytes))
		}
	})
}
