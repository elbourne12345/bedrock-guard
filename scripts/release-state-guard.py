#!/usr/bin/env python3
"""
release-state-guard.py

Enforces two release-integrity invariants across publish-marketplace-release.sh,
prepare-marketplace-release.sh, and AWS_MARKETPLACE_DEPLOYMENT.md:

1. Full normalized destination image URI & chart OCI coordinate agreement BEFORE staging:
   Compares <registry-host>/<seller>/bedrock-guard:<version> against VERSION,
   cmd/bedrock-guard/main.go, CloudFormation (ContainerImageUri), Terraform
   (marketplace_ecr_image_uri), Helm Chart.yaml, Helm values.yaml, and rendered
   single-/multi-replica `helm template` Deployment container images.

2. Immutable prepared-file snapshot & Git publication integrity:
   - `record`: Before testing/building, verifies Git branch=='main', no pending Git merge
     or sequencer operation (`git rev-parse --git-path MERGE_HEAD` etc., supporting linked
     worktrees), HEAD==live origin/main, zero pre-staged index entries, and zero unrelated/
     untracked worktree changes (unless --no-git-push), then records base HEAD SHA and
     SHA-256 digests of all 6 release files.
   - `verify-pre-promote`: Before pushing immutable tags to Marketplace ECR, re-verifies all
     6 release file SHA-256 digests and (when Git push is enabled) Git branch, absence of
     pending merge/sequencer state, HEAD, live origin/main, and clean index/worktree.
   - `commit-and-push`: Re-verifies disk hashes + Git state (including absence of pending
     merge/sequencer state), stages the 6 release paths, re-verifies absence of pending
     merge/sequencer state plus the EXACT staged Git index blobs (`:0:<path>`) and disk
     bytes against the recorded pre-test SHA-256 snapshot (unstaging without touching
     working-tree edits or pending merge state on any drift), commits directly from the
     verified index, verifies single parent == base HEAD, pushes `<release_sha>:refs/heads/main`,
     and verifies the live remote origin/main tip equals the release commit SHA.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import pathlib
import re
import subprocess
import sys


RELEASE_PATHS = (
    "README.md",
    "VERSION",
    "cmd/bedrock-guard/main.go",
    "deploy/cloudformation/fargate.yaml",
    "deploy/helm/bedrock-guard/Chart.yaml",
    "deploy/helm/bedrock-guard/values.yaml",
    "deploy/terraform/main.tf",
)

GIT_OPERATION_MARKERS = (
    ("MERGE_HEAD", "pending Git merge"),
    ("CHERRY_PICK_HEAD", "pending Git cherry-pick"),
    ("REVERT_HEAD", "pending Git revert"),
    ("REBASE_HEAD", "in-progress Git rebase"),
    ("rebase-merge", "in-progress Git rebase"),
    ("rebase-apply", "in-progress Git rebase/am"),
    ("BISECT_LOG", "in-progress Git bisect"),
)


def fatal(msg: str) -> "NoReturn":  # type: ignore[name-defined]
    sys.stderr.write(f"FATAL: {msg}\n")
    raise SystemExit(1)


def run_cmd(args: list[str], cwd: pathlib.Path) -> subprocess.CompletedProcess[bytes]:
    return subprocess.run(args, cwd=str(cwd), stdout=subprocess.PIPE, stderr=subprocess.PIPE, check=False)


def sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def extract_top_level_helm_image_uri(vals_text: str) -> tuple[str, str]:
    lines = vals_text.splitlines()
    in_image = False
    repo_vals: list[str] = []
    tag_vals: list[str] = []
    for line in lines:
        stripped = line.strip()
        if not stripped or stripped.startswith("#"):
            continue
        if not line.startswith((" ", "\t")):
            in_image = re.match(r"^image:\s*(?:#.*)?$", line) is not None
            continue
        if in_image:
            m_repo = re.match(r'^[ \t]+repository:[ \t]+"?([^"\s#]+)"?[ \t]*(?:#.*)?$', line)
            if m_repo:
                repo_vals.append(m_repo.group(1))
            m_tag = re.match(r'^[ \t]+tag:[ \t]+"([^"]+)"[ \t]*(?:#.*)?$', line)
            if m_tag:
                tag_vals.append(m_tag.group(1))
    if len(repo_vals) != 1 or len(tag_vals) != 1:
        fatal(f"deploy/helm/bedrock-guard/values.yaml must define unique top-level image.repository and image.tag (got repo={repo_vals}, tag={tag_vals})")
    return repo_vals[0], tag_vals[0]


def verify_deployment_files_match_destination(
    repo_root: pathlib.Path,
    want_ver: str,
    want_image_uri: str,
    want_chart_oci_prefix: str,
) -> dict[str, str]:
    expected_suffix = f"/bedrock-guard:{want_ver}"
    if not want_image_uri.endswith(expected_suffix) or want_image_uri.count("/") < 2:
        fatal(
            f"normalized destination image URI '{want_image_uri}' must match '<registry-host>/<seller>/bedrock-guard:{want_ver}'"
        )
    seller_prefix = want_image_uri[: -len(expected_suffix)]
    expected_chart_prefix = f"oci://{seller_prefix}/charts"
    if want_chart_oci_prefix != expected_chart_prefix:
        fatal(
            f"chart OCI prefix '{want_chart_oci_prefix}' disagrees with destination image prefix '{expected_chart_prefix}'"
        )
    want_repo = f"{seller_prefix}/bedrock-guard"

    raw_by_path: dict[str, bytes] = {}
    hashes: dict[str, str] = {}
    for rel in RELEASE_PATHS:
        p = repo_root / rel
        if not p.is_file() or p.is_symlink():
            fatal(f"required release file missing or symlink: {rel}")
        data = p.read_bytes()
        raw_by_path[rel] = data
        hashes[rel] = sha256_bytes(data)

    ver_txt = raw_by_path["VERSION"].decode("utf-8").strip()
    if ver_txt != want_ver:
        fatal(f"VERSION is '{ver_txt}', expected '{want_ver}'")

    main_go = raw_by_path["cmd/bedrock-guard/main.go"].decode("utf-8")
    m_ver = re.findall(r'(?m)^\tversion\s+=\s+"([^"]+)"$', main_go)
    m_ban = re.findall(r'(?m)^\treleaseBanner\s+=\s+"bedrock-guard v([^"]+)"$', main_go)
    if m_ver != [want_ver] or m_ban != [want_ver]:
        fatal(
            f"cmd/bedrock-guard/main.go version/releaseBanner ({m_ver}/{m_ban}) disagrees with expected '{want_ver}'"
        )

    cfn = raw_by_path["deploy/cloudformation/fargate.yaml"].decode("utf-8")
    m_cfn = re.findall(r'ContainerImageUri:\n[ \t]+Type:[ \t]+String\n[ \t]+Default:[ \t]+"([^"]+)"', cfn)
    if m_cfn != [want_image_uri]:
        fatal(
            f"deploy/cloudformation/fargate.yaml ContainerImageUri default ({m_cfn}) does not match destination image URI '{want_image_uri}'"
        )

    tf = raw_by_path["deploy/terraform/main.tf"].decode("utf-8")
    m_tf = re.findall(
        r'variable[ \t]+"marketplace_ecr_image_uri"[ \t]+\{[^}]*?\bdefault[ \t]+=[ \t]+"([^"]+)"',
        tf,
    )
    if m_tf != [want_image_uri]:
        fatal(
            f"deploy/terraform/main.tf marketplace_ecr_image_uri default ({m_tf}) does not match destination image URI '{want_image_uri}'"
        )

    chart = raw_by_path["deploy/helm/bedrock-guard/Chart.yaml"].decode("utf-8")
    c_name = re.findall(r'(?m)^name:\s+"?([^"\s#]+)"?\s*(?:#.*)?$', chart)
    c_ver = re.findall(r"(?m)^version:\s+(\S+)\s*(?:#.*)?$", chart)
    c_app = re.findall(r'(?m)^appVersion:\s+"([^"]+)"\s*(?:#.*)?$', chart)
    if c_name != ["bedrock-guard"] or c_ver != [want_ver] or c_app != [want_ver]:
        fatal(
            f"deploy/helm/bedrock-guard/Chart.yaml name/version/appVersion ({c_name}/{c_ver}/{c_app}) disagrees with 'bedrock-guard'/'{want_ver}'"
        )

    vals = raw_by_path["deploy/helm/bedrock-guard/values.yaml"].decode("utf-8")
    v_repo, v_tag = extract_top_level_helm_image_uri(vals)
    if v_repo != want_repo or v_tag != want_ver:
        fatal(
            f"deploy/helm/bedrock-guard/values.yaml image '{v_repo}:{v_tag}' does not match destination image URI '{want_image_uri}'"
        )

    readme = raw_by_path["README.md"].decode("utf-8")
    m_rm = re.findall(
        r'default to the pinned AWS Marketplace ECR image `([^`]+)` \(matching \[`VERSION`\]\(VERSION\)\)',
        readme,
    )
    if m_rm != [want_image_uri]:
        fatal(
            f"README.md documented repository default image ({m_rm}) does not match destination image URI '{want_image_uri}'"
        )

    chart_dir = str(repo_root / "deploy/helm/bedrock-guard")
    for mode_name, extra_args in (
        ("single-replica", []),
        (
            "multi-replica",
            [
                "--set",
                "replicaCount=2",
                "--set",
                "env.BG_STATE_BACKEND=dynamodb",
                "--set",
                "env.BG_DYNAMODB_TABLE=bedrock-guard-ledger",
            ],
        ),
    ):
        res = run_cmd(["helm", "template", "bedrock-guard", chart_dir, *extra_args], repo_root)
        if res.returncode != 0:
            fatal(f"helm template ({mode_name}) failed: {res.stderr.decode('utf-8', errors='replace').strip()}")
        rendered = res.stdout.decode("utf-8")
        imgs = re.findall(r'(?m)^\s*image:\s*"?([^"\s]+)"?\s*$', rendered)
        if not imgs:
            fatal(f"helm template ({mode_name}) produced zero container image lines")
        for img in imgs:
            if img != want_image_uri:
                fatal(
                    f"rendered Helm ({mode_name}) container image '{img}' does not match destination image URI '{want_image_uri}'"
                )

    # Confirm none of the 6 files changed on disk while running helm template.
    for rel in RELEASE_PATHS:
        now_sha = sha256_bytes((repo_root / rel).read_bytes())
        if now_sha != hashes[rel]:
            fatal(f"release file '{rel}' changed concurrently during preflight inspection")

    return hashes


def detect_pending_git_operation(repo_root: pathlib.Path) -> str:
    cmd = ["git", "rev-parse"]
    for marker, _ in GIT_OPERATION_MARKERS:
        cmd.extend(["--git-path", marker])
    gp_res = run_cmd(cmd, repo_root)
    if gp_res.returncode != 0:
        detail = (gp_res.stderr or gp_res.stdout).decode("utf-8", errors="replace").strip()
        return f"failed to resolve Git operation paths: {detail}"
    lines = gp_res.stdout.decode("utf-8", errors="surrogateescape").splitlines()
    if len(lines) != len(GIT_OPERATION_MARKERS):
        return (
            f"git rev-parse --git-path returned {len(lines)} lines, "
            f"expected {len(GIT_OPERATION_MARKERS)}"
        )
    for (marker, label), raw_path in zip(GIT_OPERATION_MARKERS, lines):
        if not raw_path:
            return f"git rev-parse --git-path {marker} returned an empty path"
        resolved = repo_root / pathlib.Path(raw_path)
        if os.path.lexists(resolved):
            return (
                f"{label} detected ({marker} present at {raw_path}); "
                "aborting without altering pending Git state, HEAD, or index"
            )
    return ""


def check_git_branch_and_remote_base(repo_root: pathlib.Path, expected_head_sha: str | None) -> str:
    prefix_res = run_cmd(["git", "rev-parse", "--show-prefix"], repo_root)
    if prefix_res.returncode != 0:
        fatal(f"not inside a Git work tree at {repo_root}")
    if prefix_res.stdout.decode("utf-8").strip() != "":
        fatal("run release publication from the repository root")

    br_res = run_cmd(["git", "symbolic-ref", "--quiet", "--short", "HEAD"], repo_root)
    cur_branch = br_res.stdout.decode("utf-8").strip() if br_res.returncode == 0 else ""
    if cur_branch != "main":
        fatal(
            f"default Git release publication requires branch 'main' (current: '{cur_branch or 'detached-HEAD'}'); aborting without altering work"
        )

    pending_op = detect_pending_git_operation(repo_root)
    if pending_op:
        fatal(pending_op)

    head_res = run_cmd(["git", "rev-parse", "--verify", "HEAD"], repo_root)
    if head_res.returncode != 0:
        fatal("failed to resolve local Git HEAD")
    local_head = head_res.stdout.decode("utf-8").strip()
    if expected_head_sha is not None and local_head != expected_head_sha:
        fatal(
            f"local HEAD ({local_head}) drifted from recorded pre-test base HEAD ({expected_head_sha}); preserving edits and stopping Git publication"
        )

    ls_res = run_cmd(["git", "ls-remote", "--exit-code", "--heads", "origin", "refs/heads/main"], repo_root)
    if ls_res.returncode != 0:
        detail = (ls_res.stderr or ls_res.stdout).decode("utf-8", errors="replace").strip()
        fatal(f"failed to resolve live origin/main: {detail}")
    first_line = ls_res.stdout.decode("utf-8").splitlines()[0] if ls_res.stdout else ""
    remote_main = first_line.split()[0] if first_line.split() else ""
    if not remote_main or local_head != remote_main:
        fatal(
            f"local HEAD ({local_head}) is not based on current origin/main ({remote_main or 'missing'}); aborting without altering work"
        )

    show_track = run_cmd(["git", "show-ref", "--verify", "--quiet", "refs/remotes/origin/main"], repo_root)
    if show_track.returncode == 0:
        tr_res = run_cmd(["git", "rev-parse", "--verify", "refs/remotes/origin/main"], repo_root)
        tracking_main = tr_res.stdout.decode("utf-8").strip()
        if local_head != tracking_main:
            fatal(
                f"local HEAD ({local_head}) disagrees with refs/remotes/origin/main ({tracking_main}); aborting without altering work"
            )

    return local_head


def rewrite_top_level_helm_image_from_base(vals_text: str, want_repo: str, want_ver: str) -> str:
    lines = vals_text.splitlines(keepends=True)
    in_image = False
    repo_idxs: list[tuple[int, re.Match[str]]] = []
    tag_idxs: list[tuple[int, re.Match[str]]] = []
    for idx, line in enumerate(lines):
        stripped = line.strip()
        if not stripped or stripped.startswith("#"):
            continue
        if not line.startswith((" ", "\t")):
            in_image = re.match(r"^image:\s*(?:#.*)?$", line.rstrip("\r\n")) is not None
            continue
        if in_image:
            m_repo = re.match(r"^([ \t]+repository:[ \t]+)(\S+)([ \t]*(?:#.*)?\r?\n?)$", line)
            if m_repo:
                repo_idxs.append((idx, m_repo))
            m_tag = re.match(r'^([ \t]+tag:[ \t]+)"([^"]+)"([ \t]*(?:#.*)?\r?\n?)$', line)
            if m_tag:
                tag_idxs.append((idx, m_tag))
    if len(repo_idxs) != 1 or len(tag_idxs) != 1:
        fatal("base commit deploy/helm/bedrock-guard/values.yaml missing unique top-level image.repository / image.tag")
    out_lines = list(lines)
    r_idx, r_m = repo_idxs[0]
    t_idx, t_m = tag_idxs[0]
    out_lines[r_idx] = f"{r_m.group(1)}{want_repo}{r_m.group(3)}"
    out_lines[t_idx] = f'{t_m.group(1)}"{want_ver}"{t_m.group(3)}'
    return "".join(out_lines)


def compute_expected_release_files_from_base_commit(
    repo_root: pathlib.Path,
    base_head_sha: str,
    want_ver: str,
    want_image_uri: str,
) -> dict[str, bytes]:
    expected_suffix = f"/bedrock-guard:{want_ver}"
    if not want_image_uri.endswith(expected_suffix) or want_image_uri.count("/") < 2:
        fatal(f"normalized destination image URI '{want_image_uri}' must match '<registry-host>/<seller>/bedrock-guard:{want_ver}'")
    seller_prefix = want_image_uri[: -len(expected_suffix)]
    want_repo = f"{seller_prefix}/bedrock-guard"

    base_text: dict[str, str] = {}
    for rel in RELEASE_PATHS:
        res = run_cmd(["git", "cat-file", "blob", f"{base_head_sha}:{rel}"], repo_root)
        if res.returncode != 0:
            fatal(f"failed to read base commit blob '{base_head_sha}:{rel}'")
        base_text[rel] = res.stdout.decode("utf-8")

    readme_pat = r'(default to the pinned AWS Marketplace ECR image `)([^`]+)(` \(matching \[`VERSION`\]\(VERSION\)\))'
    readme_exp, n_rm = re.subn(readme_pat, rf"\g<1>{want_image_uri}\g<3>", base_text["README.md"], count=1)
    if n_rm != 1:
        fatal("base commit README.md missing unique documented repository default image pattern")

    ver_exp = f"{want_ver}\n"

    ver_go_pat = r'(?m)^(\tversion[ \t]+=[ \t]+)"([^"]+)"$'
    ban_go_pat = r'(?m)^(\treleaseBanner[ \t]+=[ \t]+)"bedrock-guard v([^"]+)"$'
    main_exp, n_gv = re.subn(ver_go_pat, rf'\1"{want_ver}"', base_text["cmd/bedrock-guard/main.go"], count=1)
    main_exp, n_gb = re.subn(ban_go_pat, rf'\1"bedrock-guard v{want_ver}"', main_exp, count=1)
    if n_gv != 1 or n_gb != 1:
        fatal("base commit cmd/bedrock-guard/main.go missing unique version/releaseBanner definitions")

    cfn_pat = r'(ContainerImageUri:\n[ \t]+Type:[ \t]+String\n[ \t]+Default:[ \t]+)"([^"]+)"'
    cfn_exp, n_cfn = re.subn(cfn_pat, rf'\1"{want_image_uri}"', base_text["deploy/cloudformation/fargate.yaml"], count=1)
    if n_cfn != 1:
        fatal("base commit deploy/cloudformation/fargate.yaml missing unique ContainerImageUri default")

    cver_pat = r"(?m)^version:[ \t]+(\S+)([ \t]*(?:#.*)?)$"
    capp_pat = r'(?m)^appVersion:[ \t]+"([^"]+)"([ \t]*(?:#.*)?)$'
    chart_exp, n_cv = re.subn(cver_pat, rf"version: {want_ver}\2", base_text["deploy/helm/bedrock-guard/Chart.yaml"], count=1)
    chart_exp, n_ca = re.subn(capp_pat, rf'appVersion: "{want_ver}"\2', chart_exp, count=1)
    if n_cv != 1 or n_ca != 1:
        fatal("base commit deploy/helm/bedrock-guard/Chart.yaml missing unique top-level version/appVersion")

    vals_exp = rewrite_top_level_helm_image_from_base(base_text["deploy/helm/bedrock-guard/values.yaml"], want_repo, want_ver)

    tf_pat = r'(variable[ \t]+"marketplace_ecr_image_uri"[ \t]+\{[^}]*?\bdefault[ \t]+=[ \t]+)"([^"]+)"'
    tf_exp, n_tf = re.subn(tf_pat, rf'\1"{want_image_uri}"', base_text["deploy/terraform/main.tf"], count=1)
    if n_tf != 1:
        fatal("base commit deploy/terraform/main.tf missing unique marketplace_ecr_image_uri default")

    return {
        "README.md": readme_exp.encode("utf-8"),
        "VERSION": ver_exp.encode("utf-8"),
        "cmd/bedrock-guard/main.go": main_exp.encode("utf-8"),
        "deploy/cloudformation/fargate.yaml": cfn_exp.encode("utf-8"),
        "deploy/helm/bedrock-guard/Chart.yaml": chart_exp.encode("utf-8"),
        "deploy/helm/bedrock-guard/values.yaml": vals_exp.encode("utf-8"),
        "deploy/terraform/main.tf": tf_exp.encode("utf-8"),
    }


def verify_release_files_match_exact_base_substitution(
    repo_root: pathlib.Path,
    base_head_sha: str,
    want_ver: str,
    want_image_uri: str,
    phase: str,
) -> dict[str, bytes]:
    expected_from_base = compute_expected_release_files_from_base_commit(
        repo_root=repo_root,
        base_head_sha=base_head_sha,
        want_ver=want_ver,
        want_image_uri=want_image_uri,
    )
    for rel in RELEASE_PATHS:
        p = repo_root / rel
        if not p.is_file() or p.is_symlink():
            fatal(f"release file '{rel}' missing or replaced with symlink before {phase}; preserving work and aborting")
        disk_bytes = p.read_bytes()
        if disk_bytes != expected_from_base[rel]:
            fatal(
                f"prepared release file '{rel}' contains non-release modifications relative to base commit {base_head_sha} "
                f"before {phase}; preserving operator working copy and aborting"
            )
    return expected_from_base


def check_git_worktree_only_unstaged_release_files(repo_root: pathlib.Path) -> None:
    allowed = set(RELEASE_PATHS)
    st_res = run_cmd(["git", "status", "--porcelain=v1", "-z", "-uall"], repo_root)
    if st_res.returncode != 0:
        fatal("git status failed")
    entries = [e for e in st_res.stdout.decode("utf-8", errors="surrogateescape").split("\0") if e]
    if not entries:
        fatal("no prepared release file changes found in working tree (run prepare-marketplace-release.sh first)")
    i = 0
    while i < len(entries):
        rec = entries[i]
        xy, path = rec[:2], rec[3:]
        i += 1
        if xy[0] in ("R", "C") and i < len(entries):
            i += 1
        if xy == "??":
            fatal(f"untracked file '{path}' present in working tree; aborting without altering work")
        if xy[0] != " ":
            fatal(f"pre-existing staged/index change '{xy} {path}' detected; aborting without altering index")
        if path not in allowed or xy[1] != "M":
            fatal(f"unrelated working tree change '{xy} {path}' outside the 7 release files; aborting")


def verify_disk_hashes_match_snapshot(repo_root: pathlib.Path, expected_hashes: dict[str, str], phase: str) -> None:
    for rel in RELEASE_PATHS:
        p = repo_root / rel
        if not p.is_file() or p.is_symlink():
            fatal(f"release file '{rel}' missing or replaced with symlink before {phase}; preserving work and aborting")
        got = sha256_bytes(p.read_bytes())
        want = expected_hashes.get(rel, "")
        if got != want:
            fatal(
                f"prepared release file '{rel}' drifted from recorded pre-test snapshot before {phase} "
                f"(recorded sha256:{want}, current sha256:{got}); preserving operator edits and aborting"
            )


def cmd_record(args: argparse.Namespace) -> None:
    repo_root = pathlib.Path.cwd()
    git_push_enabled = not args.no_git_push
    base_head_sha = ""
    if git_push_enabled:
        base_head_sha = check_git_branch_and_remote_base(repo_root, expected_head_sha=None)
        check_git_worktree_only_unstaged_release_files(repo_root)

    hashes = verify_deployment_files_match_destination(
        repo_root=repo_root,
        want_ver=args.expected_version,
        want_image_uri=args.expected_image_uri,
        want_chart_oci_prefix=args.expected_chart_oci_prefix,
    )

    if git_push_enabled:
        # Re-confirm Git HEAD, status, and exact base-commit substitution did not change during coordinate inspection.
        after_head = check_git_branch_and_remote_base(repo_root, expected_head_sha=base_head_sha)
        assert after_head == base_head_sha
        check_git_worktree_only_unstaged_release_files(repo_root)
        verify_release_files_match_exact_base_substitution(
            repo_root=repo_root,
            base_head_sha=base_head_sha,
            want_ver=args.expected_version,
            want_image_uri=args.expected_image_uri,
            phase="record",
        )

    snap_path = pathlib.Path(args.snapshot_file)
    snap_path.parent.mkdir(parents=True, exist_ok=True)
    snapshot = {
        "expectedVersion": args.expected_version,
        "expectedImageUri": args.expected_image_uri,
        "expectedChartOciPrefix": args.expected_chart_oci_prefix,
        "gitPushEnabled": git_push_enabled,
        "baseHeadSha": base_head_sha,
        "releaseFileSha256": hashes,
    }
    snap_path.write_text(json.dumps(snapshot, indent=2) + "\n", encoding="utf-8")


def load_snapshot(path_str: str) -> dict:
    p = pathlib.Path(path_str)
    if not p.is_file():
        fatal(f"release snapshot file '{path_str}' does not exist")
    doc = json.loads(p.read_text(encoding="utf-8"))
    hashes = doc.get("releaseFileSha256")
    if not isinstance(hashes, dict) or set(hashes.keys()) != set(RELEASE_PATHS):
        fatal(f"release snapshot file '{path_str}' has invalid releaseFileSha256 keys")
    return doc


def cmd_verify_pre_promote(args: argparse.Namespace) -> None:
    repo_root = pathlib.Path.cwd()
    snap = load_snapshot(args.snapshot_file)
    expected_hashes: dict[str, str] = snap["releaseFileSha256"]

    verify_disk_hashes_match_snapshot(repo_root, expected_hashes, phase="promotion")
    if snap.get("gitPushEnabled", True):
        base_head = str(snap.get("baseHeadSha", "")).strip()
        want_ver = str(snap.get("expectedVersion", "")).strip()
        want_image_uri = str(snap.get("expectedImageUri", "")).strip()
        if not base_head or not want_ver or not want_image_uri:
            fatal("release snapshot missing baseHeadSha, expectedVersion, or expectedImageUri")
        check_git_branch_and_remote_base(repo_root, expected_head_sha=base_head)
        check_git_worktree_only_unstaged_release_files(repo_root)
        verify_disk_hashes_match_snapshot(repo_root, expected_hashes, phase="promotion")
        verify_release_files_match_exact_base_substitution(
            repo_root=repo_root,
            base_head_sha=base_head,
            want_ver=want_ver,
            want_image_uri=want_image_uri,
            phase="promotion",
        )


def cmd_commit_and_push(args: argparse.Namespace) -> None:
    repo_root = pathlib.Path.cwd()
    snap = load_snapshot(args.snapshot_file)
    if not snap.get("gitPushEnabled", True):
        return

    base_head = str(snap.get("baseHeadSha", "")).strip()
    want_ver = str(snap.get("expectedVersion", "")).strip()
    want_image_uri = str(snap.get("expectedImageUri", "")).strip()
    expected_hashes: dict[str, str] = snap["releaseFileSha256"]
    if not base_head or not want_ver or not want_image_uri:
        fatal("release snapshot missing baseHeadSha, expectedVersion, or expectedImageUri")

    # 1. Pre-staging checks: on ANY drift, abort BEFORE running `git add` so working tree and index remain untouched.
    check_git_branch_and_remote_base(repo_root, expected_head_sha=base_head)
    check_git_worktree_only_unstaged_release_files(repo_root)
    verify_disk_hashes_match_snapshot(repo_root, expected_hashes, phase="git-commit")
    expected_from_base = verify_release_files_match_exact_base_substitution(
        repo_root=repo_root,
        base_head_sha=base_head,
        want_ver=want_ver,
        want_image_uri=want_image_uri,
        phase="git-commit",
    )

    # 2. Stage ONLY the 7 expected release paths.
    add_res = run_cmd(["git", "add", "--", *RELEASE_PATHS], repo_root)
    if add_res.returncode != 0:
        fatal(f"git add failed: {add_res.stderr.decode('utf-8', errors='replace').strip()}")

    def unstage_preserving_worktree_and_abort(reason: str) -> "NoReturn":  # type: ignore[name-defined]
        run_cmd(["git", "reset", "--quiet", "HEAD", "--", *RELEASE_PATHS], repo_root)
        fatal(reason)

    # 3. Verify the EXACT staged index snapshot (:0:<path> blobs), disk hashes, exact base-commit substitutions, HEAD, and absence of any other staged/untracked files.
    br_res = run_cmd(["git", "symbolic-ref", "--quiet", "--short", "HEAD"], repo_root)
    if br_res.returncode != 0 or br_res.stdout.decode("utf-8").strip() != "main":
        unstage_preserving_worktree_and_abort("active Git branch changed away from 'main' during staging; preserving edits and stopping Git publication")

    head_res = run_cmd(["git", "rev-parse", "--verify", "HEAD"], repo_root)
    if head_res.returncode != 0 or head_res.stdout.decode("utf-8").strip() != base_head:
        unstage_preserving_worktree_and_abort("Git HEAD moved during staging; preserving edits and stopping Git publication")

    cached_res = run_cmd(["git", "diff", "--cached", "--name-only", "-z"], repo_root)
    if cached_res.returncode != 0:
        unstage_preserving_worktree_and_abort("git diff --cached failed")
    staged_paths = [p for p in cached_res.stdout.decode("utf-8", errors="surrogateescape").split("\0") if p]
    if not staged_paths or not set(staged_paths).issubset(set(RELEASE_PATHS)):
        unstage_preserving_worktree_and_abort(
            f"staged Git index paths {staged_paths} do not match expected release subset; preserving edits and stopping Git publication"
        )

    for rel in RELEASE_PATHS:
        blob_res = run_cmd(["git", "cat-file", "blob", f":0:{rel}"], repo_root)
        if blob_res.returncode != 0:
            unstage_preserving_worktree_and_abort(f"failed to read staged index blob for '{rel}'")
        disk_bytes = (repo_root / rel).read_bytes()
        staged_sha = sha256_bytes(blob_res.stdout)
        disk_sha = sha256_bytes(disk_bytes)
        want_sha = expected_hashes[rel]
        if staged_sha != want_sha or disk_sha != want_sha:
            unstage_preserving_worktree_and_abort(
                f"staged or working-tree snapshot for '{rel}' drifted from recorded pre-test hash "
                f"(want sha256:{want_sha}, staged sha256:{staged_sha}, disk sha256:{disk_sha}); preserving edits and stopping Git publication"
            )
        if blob_res.stdout != expected_from_base[rel] or disk_bytes != expected_from_base[rel]:
            unstage_preserving_worktree_and_abort(
                f"staged or working-tree snapshot for '{rel}' contains non-release modifications relative to base commit {base_head}; preserving edits and stopping Git publication"
            )

    st_res = run_cmd(["git", "status", "--porcelain=v1", "-z", "-uall"], repo_root)
    if st_res.returncode != 0:
        unstage_preserving_worktree_and_abort("git status failed after staging")
    post_entries = [e for e in st_res.stdout.decode("utf-8", errors="surrogateescape").split("\0") if e]
    allowed_set = set(RELEASE_PATHS)
    idx = 0
    while idx < len(post_entries):
        rec = post_entries[idx]
        xy, path = rec[:2], rec[3:]
        idx += 1
        if xy[0] in ("R", "C") and idx < len(post_entries):
            idx += 1
        if path not in allowed_set or xy != "M ":
            unstage_preserving_worktree_and_abort(
                f"unexpected concurrent working-tree or index entry '{xy} {path}' detected before commit; preserving edits and stopping Git publication"
            )

    pending_op = detect_pending_git_operation(repo_root)
    if pending_op:
        unstage_preserving_worktree_and_abort(pending_op)

    # 4. Commit directly from the verified Git index (no `-- <paths>` re-read from working tree!) and verify commit blobs before pushing.
    commit_msg = f"chore(release): pin AWS Marketplace ECR image URI for v{want_ver}"
    commit_res = run_cmd(["git", "commit", "-m", commit_msg], repo_root)
    if commit_res.returncode != 0:
        fatal(f"git commit failed: {(commit_res.stderr or commit_res.stdout).decode('utf-8', errors='replace').strip()}")

    rel_sha_res = run_cmd(["git", "rev-parse", "--verify", "HEAD"], repo_root)
    if rel_sha_res.returncode != 0:
        fatal("failed to resolve release commit SHA")
    release_commit_sha = rel_sha_res.stdout.decode("utf-8").strip()

    parents_res = run_cmd(["git", "rev-list", "--parents", "-n", "1", release_commit_sha], repo_root)
    parent_tokens = parents_res.stdout.decode("utf-8").strip().split() if parents_res.returncode == 0 else []
    if len(parent_tokens) != 2 or parent_tokens[0] != release_commit_sha or parent_tokens[1] != base_head:
        fatal(
            f"release commit parents ({parent_tokens[1:]}) disagree with recorded base HEAD ({base_head}); refusing to push to origin/main"
        )

    dt_res = run_cmd(["git", "diff-tree", "--no-commit-id", "--name-only", "-r", "-z", release_commit_sha], repo_root)
    committed_paths = [p for p in dt_res.stdout.decode("utf-8", errors="surrogateescape").split("\0") if p]
    if not committed_paths or not set(committed_paths).issubset(allowed_set):
        fatal(f"release commit touched unexpected paths {committed_paths}; refusing to push")
    for rel in RELEASE_PATHS:
        cblob = run_cmd(["git", "cat-file", "blob", f"{release_commit_sha}:{rel}"], repo_root)
        if cblob.returncode != 0 or sha256_bytes(cblob.stdout) != expected_hashes[rel]:
            fatal(f"committed blob for '{rel}' disagrees with recorded pre-test snapshot; refusing to push")

    # 5. Push the exact verified commit SHA (without force) rather than mutable local refs/heads/main, then verify live remote tip.
    push_res = run_cmd(["git", "push", "origin", f"{release_commit_sha}:refs/heads/main"], repo_root)
    if push_res.returncode != 0:
        fatal(f"git push failed: {(push_res.stderr or push_res.stdout).decode('utf-8', errors='replace').strip()}")

    ls_after = run_cmd(["git", "ls-remote", "--exit-code", "--heads", "origin", "refs/heads/main"], repo_root)
    if ls_after.returncode != 0:
        fatal("failed to verify live origin/main tip after git push")
    first_line = ls_after.stdout.decode("utf-8").splitlines()[0] if ls_after.stdout else ""
    remote_tip = first_line.split()[0] if first_line.split() else ""
    if remote_tip != release_commit_sha:
        fatal(
            f"remote origin/main tip ({remote_tip or 'empty'}) does not equal release commit ({release_commit_sha})"
        )


def main() -> None:
    parser = argparse.ArgumentParser(description="AWS Marketplace release coordinate & Git snapshot guard")
    sub = parser.add_subparsers(dest="subcmd", required=True)

    p_rec = sub.add_parser("record")
    p_rec.add_argument("--snapshot-file", required=True)
    p_rec.add_argument("--expected-version", required=True)
    p_rec.add_argument("--expected-image-uri", required=True)
    p_rec.add_argument("--expected-chart-oci-prefix", required=True)
    p_rec.add_argument("--no-git-push", action="store_true")
    p_rec.set_defaults(func=cmd_record)

    p_pre = sub.add_parser("verify-pre-promote")
    p_pre.add_argument("--snapshot-file", required=True)
    p_pre.set_defaults(func=cmd_verify_pre_promote)

    p_com = sub.add_parser("commit-and-push")
    p_com.add_argument("--snapshot-file", required=True)
    p_com.set_defaults(func=cmd_commit_and_push)

    parsed = parser.parse_args()
    parsed.func(parsed)


if __name__ == "__main__":
    main()
