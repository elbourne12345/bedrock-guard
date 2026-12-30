#!/usr/bin/env python3
"""Opt-in Live AWS / Offline Self-Test Endpoint Verifier for bedrock-guard.

Safety & correctness properties:
- Never executes automatically in CI against AWS.
- Strict CLI parser (`allow_abbrev=False`): rejects unknown or abbreviated flags before any network I/O.
- Rejects non-default `--scope` values until all wire protocols carry explicit scope selection, and asserts
  `X-Bedrock-Guard-Scope: default` on every HTTP 200 inference response.
- Rejects non-finite (`NaN`, `Inf`), boolean, string, zero, or negative budget limits on both CLI flags and `/status`.
- Reports `backend=unknown` when `/status` omits `stateBackend` and refuses to pass `dynamodb` or `memory`
  expectations without independent proof (live DynamoDB `GetItem` / paginated `Scan` for `dynamodb`).
- Supports multi-replica load-balanced verification (`--expected-replicas N --replica-endpoints url1,url2,...`),
  aggregating process-local Prometheus counters across all replicas, verifying traffic participation on every replica,
  and auditing exact current-hour DynamoDB buckets, reservation headroom, paginated `op#` records, and TTLs.
"""

from __future__ import annotations

import argparse
import concurrent.futures
import datetime
import json
import math
import re
import struct
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
import zlib
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any, Dict, List, Optional, Tuple

REGION_RE = re.compile(r"^[a-z]{2}(?:-[a-z]+)+-[0-9]+$")
HOUR_BUCKET_RE = re.compile(r"^\d{4}-\d{2}-\d{2}T\d{2}$")
DAY_BUCKET_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
REJECTION_ESTIMATE_RE = re.compile(r"current \$([0-9]+\.[0-9]+) \+ estimated \$([0-9]+\.[0-9]+)")


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        prog="verify-live-endpoint.py",
        description="Verify a bedrock-guard endpoint across boto3/Converse, Anthropic SSE, OpenAI SSE, prompt caching, loop guard, and DynamoDB budget caps.",
        allow_abbrev=False,
    )
    mode = p.add_mutually_exclusive_group(required=True)
    mode.add_argument(
        "--offline-self-test",
        action="store_true",
        help="Run the full verification & negative-safety regression suite against in-process localhost mocks ($0.00, zero AWS access).",
    )
    mode.add_argument(
        "--offline-against-stub-endpoint",
        type=str,
        default="",
        help="Run offline verification against a local 127.0.0.1 bedrock-guard server running in BG_UPSTREAM_MODE=stub ($0.00).",
    )
    mode.add_argument(
        "--confirm-live-aws",
        action="store_true",
        help="Explicit acknowledgement that live Bedrock calls against --endpoint will incur small AWS token charges.",
    )
    p.add_argument("--endpoint", type=str, default="", help="Target bedrock-guard base URL (e.g. http://internal-alb:8080).")
    p.add_argument(
        "--expected-replicas",
        type=int,
        default=1,
        help="Expected number of backing proxy replicas (when > 1, --replica-endpoints must list each replica URL).",
    )
    p.add_argument(
        "--replica-endpoints",
        type=str,
        default="",
        help="Comma-separated direct replica base URLs (e.g. http://10.0.1.10:8080,http://10.0.2.20:8080) for multi-replica counter aggregation and participation checks.",
    )
    p.add_argument("--region", type=str, default="eu-west-2", help="Primary AWS region for SigV4 signing and DynamoDB audit.")
    p.add_argument(
        "--expect-backend",
        choices=("memory", "dynamodb"),
        default="dynamodb",
        help="Expected stateBackend reported by /status (or independently verified via --dynamodb-table).",
    )
    p.add_argument("--dynamodb-table", type=str, default="", help="DynamoDB ledger table name to audit directly via boto3.")
    p.add_argument(
        "--scope",
        type=str,
        default="default",
        help="Budget scope to verify (must be 'default' because unsigned/SigV4 requests route to the default scope).",
    )
    p.add_argument("--model", type=str, default="eu.amazon.nova-lite-v1:0", help="Low-cost model ID for functional & loop checks.")
    p.add_argument(
        "--cache-model",
        type=str,
        default="eu.anthropic.claude-3-5-haiku-20241022-v1:0",
        help="Prompt-caching-capable model ID for --verify-prompt-cache.",
    )
    p.add_argument(
        "--burst-model",
        type=str,
        default="",
        help="Optional model ID for --trip-budget-cap waves (defaults to --cache-model when --verify-prompt-cache is set, otherwise --model).",
    )
    p.add_argument(
        "--max-allowed-hourly-budget-usd",
        type=float,
        default=0.50,
        help="Hard pre-flight safety ceiling in (0.0, 5.0]: abort before sending inference if target scope hourlyLimitUsd exceeds this value.",
    )
    p.add_argument("--verify-prompt-cache", action="store_true", help="Verify auto-injected cachePoint write -> read hit.")
    p.add_argument("--trip-budget-cap", action="store_true", help="Exhaust the small configured hourly cap and verify 429 fail-closed behavior.")
    return p


def validate_endpoint_url(raw: str, require_loopback: bool = False) -> str:
    if not raw or raw != raw.strip():
        raise ValueError("endpoint URL must be non-empty without leading/trailing whitespace")
    parsed = urllib.parse.urlsplit(raw)
    if parsed.scheme not in ("http", "https"):
        raise ValueError(f"endpoint scheme must be http or https, got {parsed.scheme!r}")
    if not parsed.hostname:
        raise ValueError("endpoint must include a valid hostname")
    if parsed.username or parsed.password:
        raise ValueError("endpoint must not contain embedded userinfo credentials")
    if parsed.query or parsed.fragment:
        raise ValueError("endpoint must not include query parameters or fragments")
    if require_loopback and parsed.hostname != "127.0.0.1":
        raise ValueError("offline stub mode only permits http://127.0.0.1:<port> URLs")
    return raw.rstrip("/")


def parse_replica_endpoints(raw: str, expected_replicas: int, primary_endpoint: str, require_loopback: bool) -> List[str]:
    if expected_replicas < 1:
        raise ValueError("--expected-replicas must be >= 1")
    if not raw.strip():
        if expected_replicas > 1:
            raise ValueError(
                f"--expected-replicas={expected_replicas} requires --replica-endpoints with {expected_replicas} distinct replica URLs"
            )
        return [primary_endpoint]
    parts = [item.strip() for item in raw.split(",") if item.strip()]
    if len(parts) != expected_replicas:
        raise ValueError(f"expected {expected_replicas} URLs in --replica-endpoints, got {len(parts)}")
    validated = [validate_endpoint_url(p, require_loopback=require_loopback) for p in parts]
    if len(set(validated)) != len(validated):
        raise ValueError("--replica-endpoints must contain distinct replica URLs")
    return validated


def parse_strict_json_usd(value: Any, field_name: str, require_positive: bool) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise AssertionError(f"SAFETY ABORT: /status {field_name} must be a JSON number, got {type(value).__name__}")
    num = float(value)
    if not math.isfinite(num):
        raise AssertionError(f"SAFETY ABORT: /status {field_name} must be finite, got {value!r}")
    if require_positive and not (num > 0.0):
        raise AssertionError(f"SAFETY ABORT: /status {field_name} must be > 0, got {num}")
    if not require_positive and num < 0.0:
        raise AssertionError(f"SAFETY ABORT: /status {field_name} must be >= 0, got {num}")
    return num


def assert_effective_scope(headers: Dict[str, str], expected_scope: str, context_label: str) -> None:
    got = headers.get("x-bedrock-guard-scope")
    if got != expected_scope:
        raise AssertionError(
            f"SAFETY ABORT: {context_label} routed to scope {got!r} instead of verified scope {expected_scope!r}"
        )


def http_request(
    method: str,
    url: str,
    body: Optional[bytes] = None,
    headers: Optional[Dict[str, str]] = None,
    timeout: float = 30.0,
) -> Tuple[int, Dict[str, str], bytes]:
    req_headers = dict(headers or {})
    req = urllib.request.Request(url=url, data=body, headers=req_headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            norm_headers = {k.lower(): v for k, v in resp.headers.items()}
            return resp.status, norm_headers, resp.read()
    except urllib.error.HTTPError as exc:
        norm_headers = {k.lower(): v for k, v in exc.headers.items()} if exc.headers else {}
        err_body = exc.read() if exc.fp is not None else b""
        return exc.code, norm_headers, err_body


def encode_eventstream_frame(headers: Dict[str, str], payload: bytes) -> bytes:
    hdr_buf = bytearray()
    for k, v in headers.items():
        kb = k.encode("utf-8")
        vb = v.encode("utf-8")
        hdr_buf.append(len(kb))
        hdr_buf.extend(kb)
        hdr_buf.append(7)  # string header value type
        hdr_buf.extend(struct.pack(">H", len(vb)))
        hdr_buf.extend(vb)
    total_len = 16 + len(hdr_buf) + len(payload)
    prelude = struct.pack(">II", total_len, len(hdr_buf))
    prelude_crc = zlib.crc32(prelude) & 0xFFFFFFFF
    msg_without_crc = prelude + struct.pack(">I", prelude_crc) + bytes(hdr_buf) + payload
    msg_crc = zlib.crc32(msg_without_crc) & 0xFFFFFFFF
    return msg_without_crc + struct.pack(">I", msg_crc)


def decode_eventstream_frames(raw: bytes) -> List[Tuple[Dict[str, str], bytes]]:
    frames: List[Tuple[Dict[str, str], bytes]] = []
    pos = 0
    n = len(raw)
    while pos < n:
        if pos + 16 > n:
            raise AssertionError("truncated eventstream prelude")
        total_len, hdr_len, prelude_crc = struct.unpack(">III", raw[pos : pos + 12])
        if total_len < 16 + hdr_len or pos + total_len > n:
            raise AssertionError("invalid eventstream frame lengths")
        calc_pre = zlib.crc32(raw[pos : pos + 8]) & 0xFFFFFFFF
        if calc_pre != prelude_crc:
            raise AssertionError("eventstream prelude CRC mismatch")
        msg_crc = struct.unpack(">I", raw[pos + total_len - 4 : pos + total_len])[0]
        calc_msg = zlib.crc32(raw[pos : pos + total_len - 4]) & 0xFFFFFFFF
        if calc_msg != msg_crc:
            raise AssertionError("eventstream message CRC mismatch")

        hp = pos + 12
        hend = hp + hdr_len
        hdrs: Dict[str, str] = {}
        while hp < hend:
            klen = raw[hp]
            hp += 1
            k = raw[hp : hp + klen].decode("utf-8")
            hp += klen
            htype = raw[hp]
            hp += 1
            if htype != 7:
                raise AssertionError(f"unsupported header type {htype}")
            vlen = struct.unpack(">H", raw[hp : hp + 2])[0]
            hp += 2
            v = raw[hp : hp + vlen].decode("utf-8")
            hp += vlen
            hdrs[k] = v
        payload = raw[hend : pos + total_len - 4]
        frames.append((hdrs, payload))
        pos += total_len
    return frames


def find_scope_budget(status_doc: Dict[str, Any], scope: str) -> Dict[str, Any]:
    budgets = status_doc.get("budgets")
    if not isinstance(budgets, list):
        raise AssertionError("SAFETY ABORT: /status budgets field is missing or not a list")
    for b in budgets:
        if isinstance(b, dict) and b.get("scope") == scope:
            return b
    raise AssertionError(f"scope {scope!r} not found in /status budgets")


def extract_metric_value(metrics_text: str, metric_prefix: str) -> float:
    total = 0.0
    for line in metrics_text.splitlines():
        line = line.strip()
        if not line or line.startswith("#"):
            continue
        if line == metric_prefix or line.startswith(metric_prefix + " ") or line.startswith(metric_prefix + "{"):
            parts = line.split()
            if len(parts) >= 2:
                val = float(parts[-1])
                if not math.isfinite(val):
                    raise AssertionError(f"non-finite metric value in /metrics: {line!r}")
                total += val
    return total


def scrape_cluster_metric(targets: List[str], metric_prefix: str) -> Tuple[float, Dict[str, float]]:
    per_target: Dict[str, float] = {}
    total = 0.0
    for t_url in targets:
        code, _, raw = http_request("GET", f"{t_url}/metrics")
        if code != 200:
            raise AssertionError(f"/metrics on {t_url} returned HTTP {code}")
        v = extract_metric_value(raw.decode("utf-8"), metric_prefix)
        per_target[t_url] = v
        total += v
    return total, per_target


def build_large_cacheable_system_prompt() -> str:
    section = (
        "Bedrock Guard Reference Architecture Specification: "
        "Two-phase micro-USD reservation ledger with atomic DynamoDB revisions, "
        "residency-locked SigV4 regional failover, binary EventStream zero-buffer pass-through, "
        "stateless tool-call loop detection, and lossless cachePoint prompt-cache injection.\n"
    )
    return section * 40  # ~10,360 chars (~2,360 tokens, well above 4,096 chars and 1,024-token cache minimum)


def validate_target_preflight(
    target_url: str,
    scope: str,
    expect_backend: str,
    max_hourly_usd: float,
    require_stub_mode: bool,
    has_independent_ddb_audit: bool,
) -> Tuple[str, int, int, str, str]:
    code, _, health_raw = http_request("GET", f"{target_url}/healthz")
    if code != 200:
        raise AssertionError(f"/healthz on {target_url} returned HTTP {code}")
    health_doc = json.loads(health_raw.decode("utf-8"))
    if require_stub_mode and health_doc.get("upstreamMode") != "stub":
        raise AssertionError(
            f"SAFETY ABORT: offline stub mode requires upstreamMode='stub' on {target_url}, got {health_doc.get('upstreamMode')!r}"
        )

    code, _, status_raw = http_request("GET", f"{target_url}/status")
    if code != 200:
        raise AssertionError(f"/status on {target_url} returned HTTP {code}")
    status_doc = json.loads(status_raw.decode("utf-8"))

    raw_backend = status_doc.get("stateBackend")
    if raw_backend is None:
        reported_backend = "unknown"
        if expect_backend == "dynamodb" and not has_independent_ddb_audit:
            raise AssertionError(
                "SAFETY ABORT: /status omitted stateBackend and no --dynamodb-table audit is active; refusing to report dynamodb PASS without evidence"
            )
        if expect_backend == "memory":
            raise AssertionError(
                "SAFETY ABORT: /status omitted stateBackend; cannot verify memory backend without /status stateBackend"
            )
    else:
        if not isinstance(raw_backend, str) or raw_backend != expect_backend:
            raise AssertionError(f"/status on {target_url} reported stateBackend={raw_backend!r}, expected {expect_backend!r}")
        reported_backend = raw_backend

    b_doc = find_scope_budget(status_doc, scope)
    if b_doc.get("syncError"):
        raise AssertionError(f"/status on {target_url} reported non-empty syncError on scope {scope!r}: {b_doc.get('syncError')}")

    hourly_limit = parse_strict_json_usd(b_doc.get("hourlyLimitUsd"), "hourlyLimitUsd", require_positive=True)
    hourly_limit_micros = int(round(hourly_limit * 1_000_000))
    max_hourly_micros = int(round(max_hourly_usd * 1_000_000))
    if hourly_limit_micros <= 0 or hourly_limit_micros > max_hourly_micros:
        raise AssertionError(
            f"SAFETY ABORT: scope {scope!r} hourlyLimitUsd=${hourly_limit:.6f} ({hourly_limit_micros} micros) on {target_url} "
            f"exceeds --max-allowed-hourly-budget-usd=${max_hourly_usd:.6f} ({max_hourly_micros} micros)"
        )
    daily_limit_micros = 0
    if "dailyLimitUsd" in b_doc and b_doc["dailyLimitUsd"] is not None:
        d_lim = parse_strict_json_usd(b_doc["dailyLimitUsd"], "dailyLimitUsd", require_positive=False)
        daily_limit_micros = int(round(d_lim * 1_000_000))
    parse_strict_json_usd(b_doc.get("hourlySpentUsd", 0.0), "hourlySpentUsd", require_positive=False)

    hour_bucket = str(b_doc.get("hourBucket") or "")
    day_bucket = str(b_doc.get("dayBucket") or "")
    if hour_bucket and not HOUR_BUCKET_RE.match(hour_bucket):
        raise AssertionError(f"invalid hourBucket format {hour_bucket!r} on {target_url}")
    if day_bucket and not DAY_BUCKET_RE.match(day_bucket):
        raise AssertionError(f"invalid dayBucket format {day_bucket!r} on {target_url}")

    code, _, metrics_raw = http_request("GET", f"{target_url}/metrics")
    if code != 200 or b"bedrock_guard_requests_total" not in metrics_raw:
        raise AssertionError(f"/metrics on {target_url} failed or missing bedrock_guard_requests_total")

    return reported_backend, hourly_limit_micros, daily_limit_micros, hour_bucket, day_bucket


def audit_dynamodb_ledger(
    ddb_client: Any,
    table_name: str,
    scope: str,
    expected_hour_buckets: set[str],
    expected_day_buckets: set[str],
    hourly_limit_micros: int,
    rejected_probe_reserve_micros: int,
    expect_cap_tripped: bool,
) -> None:
    now_utc = datetime.datetime.now(datetime.timezone.utc)
    now_unix = int(now_utc.timestamp())
    candidate_hours = set(expected_hour_buckets) | {now_utc.strftime("%Y-%m-%dT%H")}
    candidate_days = set(expected_day_buckets) | {now_utc.strftime("%Y-%m-%d")}

    matched_hour_item: Optional[Dict[str, Any]] = None
    matched_hour_pk = ""
    for hb in sorted(candidate_hours, reverse=True):
        if not hb:
            continue
        pk = f"{scope}|h|{hb}"
        resp = ddb_client.get_item(TableName=table_name, Key={"pk": {"S": pk}}, ConsistentRead=True)
        if "Item" in resp:
            matched_hour_item = resp["Item"]
            matched_hour_pk = pk
            break
    if matched_hour_item is None:
        raise AssertionError(f"DynamoDB GetItem found no current hourly bucket item among {sorted(candidate_hours)} in {table_name}")

    spent_micros = int(matched_hour_item.get("spent_micros", {}).get("N", "-1"))
    rev = int(matched_hour_item.get("rev", {}).get("N", "0"))
    ttl = int(matched_hour_item.get("ttl", {}).get("N", "0"))
    epoch = matched_hour_item.get("epoch", {}).get("S", "")

    if spent_micros <= 0:
        raise AssertionError(f"Expected positive spent_micros on {matched_hour_pk}, got {spent_micros}")
    if rev < 2:
        raise AssertionError(f"Expected rev >= 2 (reserve + settle) on {matched_hour_pk}, got {rev}")
    if not epoch:
        raise AssertionError(f"Missing epoch attribute on {matched_hour_pk}")
    if not (now_unix < ttl <= now_unix + 9 * 86400):
        raise AssertionError(f"Hourly bucket {matched_hour_pk} has invalid TTL {ttl} (now={now_unix})")

    if expect_cap_tripped:
        # Settled spend can legitimately stop below hourly_limit_micros when remaining headroom is smaller than
        # the next request's pre-flight reservation: spent_micros + rejected_probe_reserve_micros > hourly_limit_micros.
        if rejected_probe_reserve_micros <= 0:
            raise AssertionError("Missing rejected probe reservation estimate for DynamoDB headroom check")
        if spent_micros + rejected_probe_reserve_micros <= hourly_limit_micros:
            raise AssertionError(
                f"DynamoDB headroom mismatch on {matched_hour_pk}: spent_micros={spent_micros} + reserve={rejected_probe_reserve_micros} "
                f"<= limit={hourly_limit_micros}"
            )
        if spent_micros > hourly_limit_micros:
            raise AssertionError(
                f"DynamoDB hourly cap breached on {matched_hour_pk}: spent_micros={spent_micros} > limit={hourly_limit_micros}"
            )

    # Verify current daily bucket also exists with valid TTL
    matched_day = False
    for db in sorted(candidate_days, reverse=True):
        if not db:
            continue
        dpk = f"{scope}|d|{db}"
        dresp = ddb_client.get_item(TableName=table_name, Key={"pk": {"S": dpk}}, ConsistentRead=True)
        if "Item" in dresp:
            d_ttl = int(dresp["Item"].get("ttl", {}).get("N", "0"))
            if not (now_unix < d_ttl <= now_unix + 10 * 86400):
                raise AssertionError(f"Daily bucket {dpk} has invalid TTL {d_ttl} (now={now_unix})")
            matched_day = True
            break
    if not matched_day:
        raise AssertionError(f"DynamoDB GetItem found no current daily bucket item among {sorted(candidate_days)} in {table_name}")

    # Paginated Scan across the entire table for op#<id> operation deduplication records & 48h TTLs
    op_count = 0
    scan_kwargs: Dict[str, Any] = {
        "TableName": table_name,
        "FilterExpression": "begins_with(pk, :op_prefix)",
        "ExpressionAttributeValues": {":op_prefix": {"S": "op#"}},
    }
    while True:
        page = ddb_client.scan(**scan_kwargs)
        for item in page.get("Items", []):
            op_pk = item.get("pk", {}).get("S", "")
            op_ttl = int(item.get("ttl", {}).get("N", "0"))
            # StrictOpRetention is 48h; allow up to 49h for clock skew and ensure strictly future
            if not (now_unix < op_ttl <= now_unix + 49 * 3600):
                raise AssertionError(f"Operation record {op_pk} has invalid TTL {op_ttl} (now={now_unix})")
            op_count += 1
        last_key = page.get("LastEvaluatedKey")
        if not last_key:
            break
        scan_kwargs["ExclusiveStartKey"] = last_key

    if op_count < 2:
        raise AssertionError(f"Expected >= 2 valid op# deduplication rows across paginated scan of {table_name}, found {op_count}")


def run_verification(
    endpoint: str,
    replica_targets: List[str],
    expected_replicas: int,
    region: str,
    expect_backend: str,
    scope: str,
    model: str,
    cache_model: str,
    max_hourly_usd: float,
    verify_cache: bool,
    trip_cap: bool,
    dynamodb_table: str,
    use_boto3: bool,
    require_stub_mode: bool = False,
    ddb_client_override: Any = None,
    burst_model_override: str = "",
) -> None:
    # 0. Strict scope & finite ceiling check BEFORE any inference request
    if scope != "default":
        raise AssertionError(
            f"SAFETY ABORT: non-default --scope {scope!r} is not supported because unsigned/SigV4 requests route to 'default'"
        )
    if isinstance(max_hourly_usd, bool) or not math.isfinite(max_hourly_usd) or not (0.0 < max_hourly_usd <= 5.0):
        raise AssertionError(f"SAFETY ABORT: --max-allowed-hourly-budget-usd must be finite in (0.0, 5.0], got {max_hourly_usd!r}")

    has_ddb_audit = bool(dynamodb_table) and (use_boto3 or ddb_client_override is not None)

    # 1. Control plane & safety budget fuse pre-flight check across primary endpoint + all replica endpoints
    check_urls = list(dict.fromkeys([endpoint] + replica_targets))
    observed_hours: set[str] = set()
    observed_days: set[str] = set()
    seen_backends: Dict[str, str] = {}
    seen_hourly_micros: Dict[str, int] = {}
    seen_daily_micros: Dict[str, int] = {}
    for u in check_urls:
        rep_b, h_micros, d_micros, hb, db = validate_target_preflight(
            target_url=u,
            scope=scope,
            expect_backend=expect_backend,
            max_hourly_usd=max_hourly_usd,
            require_stub_mode=require_stub_mode,
            has_independent_ddb_audit=has_ddb_audit,
        )
        seen_backends[u] = rep_b
        seen_hourly_micros[u] = h_micros
        seen_daily_micros[u] = d_micros
        if hb:
            observed_hours.add(hb)
        if db:
            observed_days.add(db)

    if len(set(seen_hourly_micros.values())) != 1:
        raise AssertionError(
            f"SAFETY ABORT: conflicting hourlyLimitUsd across endpoints (micros): {seen_hourly_micros}"
        )
    if len(set(seen_daily_micros.values())) != 1:
        raise AssertionError(
            f"SAFETY ABORT: conflicting dailyLimitUsd across endpoints (micros): {seen_daily_micros}"
        )
    if len(set(seen_backends.values())) != 1:
        raise AssertionError(
            f"SAFETY ABORT: conflicting stateBackend across endpoints: {seen_backends}"
        )

    reported_backend = next(iter(seen_backends.values()))
    hourly_limit_micros = next(iter(seen_hourly_micros.values()))
    hourly_limit = hourly_limit_micros / 1_000_000.0

    mcp_req = json.dumps(
        {"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": {"name": "get_budget_status", "arguments": {}}}
    ).encode("utf-8")
    code, _, mcp_raw = http_request("POST", f"{endpoint}/mcp", body=mcp_req, headers={"Content-Type": "application/json"})
    if code != 200:
        raise AssertionError(f"/mcp returned HTTP {code}")
    mcp_doc = json.loads(mcp_raw.decode("utf-8"))
    if mcp_doc.get("jsonrpc") != "2.0" or "result" not in mcp_doc:
        raise AssertionError("invalid /mcp JSON-RPC response")

    _, reqs_before_per_replica = scrape_cluster_metric(replica_targets, "bedrock_guard_requests_total")
    print(
        f"[PASS] 1/7 Control plane & safety fuse verified across {len(replica_targets)} replica(s) "
        f"(backend={reported_backend}, hourlyLimitUsd=${hourly_limit:.2f})"
    )

    # 2. Native Bedrock Converse, binary ConverseStream & 2-turn toolUse -> toolResult
    if use_boto3:
        import boto3  # type: ignore
        from botocore.config import Config as BotoConfig  # type: ignore

        br = boto3.client(
            "bedrock-runtime",
            region_name=region,
            endpoint_url=endpoint,
            config=BotoConfig(retries={"max_attempts": 1, "mode": "standard"}),
        )
        resp = br.converse(
            modelId=model,
            messages=[{"role": "user", "content": [{"text": "Reply with the exact word READY."}]}],
            inferenceConfig={"maxTokens": 32, "temperature": 0.0},
        )
        resp_hdrs = {k.lower(): v for k, v in (resp.get("ResponseMetadata", {}).get("HTTPHeaders") or {}).items()}
        assert_effective_scope(resp_hdrs, scope, "boto3 converse()")
        if resp.get("usage", {}).get("inputTokens", 0) <= 0:
            raise AssertionError("boto3 converse() reported zero inputTokens")

        s_resp = br.converse_stream(
            modelId=model,
            messages=[{"role": "user", "content": [{"text": "Count 1 2."}]}],
            inferenceConfig={"maxTokens": 32},
        )
        s_hdrs = {k.lower(): v for k, v in (s_resp.get("ResponseMetadata", {}).get("HTTPHeaders") or {}).items()}
        assert_effective_scope(s_hdrs, scope, "boto3 converse_stream()")
        chunks = 0
        stream_tokens = 0
        for ev in s_resp.get("stream", []):
            if "contentBlockDelta" in ev:
                chunks += 1
            if "metadata" in ev:
                stream_tokens = ev["metadata"].get("usage", {}).get("outputTokens", 0)
        if chunks == 0 or stream_tokens <= 0:
            raise AssertionError(f"boto3 converse_stream() missing chunks ({chunks}) or usage ({stream_tokens})")

        tool_spec = {
            "tools": [
                {
                    "toolSpec": {
                        "name": "ping_probe",
                        "description": "Echo probe status",
                        "inputSchema": {"json": {"type": "object", "properties": {"target": {"type": "string"}}, "required": ["target"]}},
                    }
                }
            ],
            "toolChoice": {"tool": {"name": "ping_probe"}},
        }
        t1 = br.converse(
            modelId=model,
            messages=[{"role": "user", "content": [{"text": "Call ping_probe for alb."}]}],
            toolConfig=tool_spec,
            inferenceConfig={"maxTokens": 64},
        )
        assistant_msg = t1["output"]["message"]
        tool_use_id = None
        for blk in assistant_msg.get("content", []):
            if "toolUse" in blk:
                tool_use_id = blk["toolUse"]["toolUseId"]
        if not tool_use_id:
            raise AssertionError("forced toolChoice did not produce toolUse block")

        t2 = br.converse(
            modelId=model,
            messages=[
                {"role": "user", "content": [{"text": "Call ping_probe for alb."}]},
                assistant_msg,
                {"role": "user", "content": [{"toolResult": {"toolUseId": tool_use_id, "content": [{"json": {"ok": True}}]}}]},
            ],
            toolConfig={"tools": tool_spec["tools"]},
            inferenceConfig={"maxTokens": 64},
        )
        if t2.get("usage", {}).get("outputTokens", 0) <= 0:
            raise AssertionError("toolResult follow-up returned zero outputTokens")
    else:
        enc_model = urllib.parse.quote(model, safe="")
        conv_body = json.dumps(
            {"messages": [{"role": "user", "content": [{"text": "ping"}]}], "inferenceConfig": {"maxTokens": 32}}
        ).encode("utf-8")
        code, c_hdrs, raw = http_request(
            "POST", f"{endpoint}/model/{enc_model}/converse", body=conv_body, headers={"Content-Type": "application/json"}
        )
        if code != 200 or json.loads(raw.decode("utf-8")).get("usage", {}).get("inputTokens", 0) <= 0:
            raise AssertionError(f"Converse HTTP check failed ({code})")
        assert_effective_scope(c_hdrs, scope, "POST /model/.../converse")

        code, hdrs, raw_es = http_request(
            "POST", f"{endpoint}/model/{enc_model}/converse-stream", body=conv_body, headers={"Content-Type": "application/json"}
        )
        if code != 200 or "application/vnd.amazon.eventstream" not in hdrs.get("content-type", ""):
            raise AssertionError("ConverseStream missing eventstream content-type")
        assert_effective_scope(hdrs, scope, "POST /model/.../converse-stream")
        frames = decode_eventstream_frames(raw_es)
        if not any(h.get(":event-type") == "metadata" for h, _ in frames):
            raise AssertionError("ConverseStream missing terminal metadata frame")
    print("[PASS] 2/7 Native Bedrock Converse, binary ConverseStream & effective scope verified")

    # 3. Anthropic / Claude Code (/v1/messages SSE)
    anth_body = json.dumps(
        {
            "model": model,
            "max_tokens": 32,
            "stream": True,
            "messages": [{"role": "user", "content": "Reply with OK."}],
        }
    ).encode("utf-8")
    code, hdrs, anth_sse = http_request("POST", f"{endpoint}/v1/messages", body=anth_body, headers={"Content-Type": "application/json"})
    if code != 200 or "text/event-stream" not in hdrs.get("content-type", ""):
        raise AssertionError(f"Anthropic /v1/messages SSE failed ({code})")
    assert_effective_scope(hdrs, scope, "POST /v1/messages")
    anth_text = anth_sse.decode("utf-8")
    for required_ev in ("event: message_start", "event: content_block_delta", "event: message_stop"):
        if required_ev not in anth_text:
            raise AssertionError(f"Anthropic SSE stream missing {required_ev!r}")
    print("[PASS] 3/7 Anthropic / Claude Code (/v1/messages SSE) state machine verified")

    # 4. OpenAI (/v1/models & /v1/chat/completions SSE)
    code, _, models_raw = http_request("GET", f"{endpoint}/v1/models")
    if code != 200 or json.loads(models_raw.decode("utf-8")).get("object") != "list":
        raise AssertionError(f"/v1/models failed ({code})")
    oai_body = json.dumps(
        {
            "model": model,
            "max_tokens": 32,
            "stream": True,
            "messages": [{"role": "user", "content": "Reply with OK."}],
        }
    ).encode("utf-8")
    code, hdrs, oai_sse = http_request("POST", f"{endpoint}/v1/chat/completions", body=oai_body, headers={"Content-Type": "application/json"})
    if code != 200 or "text/event-stream" not in hdrs.get("content-type", ""):
        raise AssertionError(f"OpenAI /v1/chat/completions SSE failed ({code})")
    assert_effective_scope(hdrs, scope, "POST /v1/chat/completions")
    if "data: [DONE]" not in oai_sse.decode("utf-8"):
        raise AssertionError("OpenAI SSE stream missing data: [DONE]")
    print("[PASS] 4/7 OpenAI (/v1/models & /v1/chat/completions SSE) verified")

    # 5. Automatic cachePoint prompt-cache injection (aggregated across all replicas)
    if verify_cache:
        inj_before, _ = scrape_cluster_metric(replica_targets, "bedrock_guard_cache_points_injected_total")
        saved_before, _ = scrape_cluster_metric(replica_targets, "bedrock_guard_cache_saved_usd_total")

        sys_prompt = build_large_cacheable_system_prompt()
        cache_payload = json.dumps(
            {
                "model": cache_model,
                "max_tokens": 32,
                "system": sys_prompt,
                "messages": [{"role": "user", "content": "Summarize the two reservation modes in 4 words."}],
            }
        ).encode("utf-8")
        c1, h1, _ = http_request("POST", f"{endpoint}/v1/messages", body=cache_payload, headers={"Content-Type": "application/json"})
        if c1 != 200:
            raise AssertionError(f"Prompt-cache Call 1 returned HTTP {c1}")
        assert_effective_scope(h1, scope, "Prompt-cache Call 1")
        if h1.get("x-bedrock-guard-cache-injected") != "1":
            raise AssertionError("Expected X-Bedrock-Guard-Cache-Injected: 1 header on large system prompt")
        time.sleep(0.2)
        c2, h2, r2 = http_request("POST", f"{endpoint}/v1/messages", body=cache_payload, headers={"Content-Type": "application/json"})
        if c2 != 200:
            raise AssertionError(f"Prompt-cache Call 2 returned HTTP {c2}")
        assert_effective_scope(h2, scope, "Prompt-cache Call 2")

        inj_after, _ = scrape_cluster_metric(replica_targets, "bedrock_guard_cache_points_injected_total")
        if inj_after - inj_before < 2:
            raise AssertionError(f"Expected cluster-wide cache_points_injected delta >= 2, got {inj_after - inj_before}")

        if not require_stub_mode:
            u2 = json.loads(r2.decode("utf-8")).get("usage", {})
            cache_read = int(u2.get("cache_read_input_tokens") or 0)
            if cache_read <= 0:
                raise AssertionError(f"Expected cache_read_input_tokens > 0 on Call 2, got usage={u2}")
            saved_after, _ = scrape_cluster_metric(replica_targets, "bedrock_guard_cache_saved_usd_total")
            if saved_after - saved_before <= 0.0:
                raise AssertionError("Expected cluster-wide bedrock_guard_cache_saved_usd_total to increase after cache read hit")
            print(f"[PASS] 5/7 Automatic cachePoint injection & upstream cache read hit verified (cache_read_input_tokens={cache_read})")
        else:
            print("[PASS] 5/7 Automatic cachePoint injection header & cluster-wide counter verified (stub upstream)")
    else:
        print("[SKIP] 5/7 Prompt-cache verification (--verify-prompt-cache not requested)")

    # 6. Pre-flight stuck-agent loop breaker ($0.00 spend impact + cluster-wide counter aggregation)
    loop_trips_before, _ = scrape_cluster_metric(replica_targets, "bedrock_guard_loop_trips_total")

    loop_msgs: List[Dict[str, Any]] = [{"role": "user", "content": "Check status repeatedly."}]
    for idx in range(4):
        tid = f"toolu_stuck_{idx}"
        loop_msgs.append(
            {
                "role": "assistant",
                "content": [{"type": "tool_use", "id": tid, "name": "poll_job", "input": {"job_id": "42"}}],
            }
        )
        loop_msgs.append(
            {
                "role": "user",
                "content": [{"type": "tool_result", "tool_use_id": tid, "content": "pending"}],
            }
        )
    loop_body = json.dumps(
        {
            "model": model,
            "max_tokens": 32,
            "tools": [{"name": "poll_job", "description": "Poll", "input_schema": {"type": "object", "properties": {"job_id": {"type": "string"}}}}],
            "messages": loop_msgs,
        }
    ).encode("utf-8")
    l_code, l_hdrs, _ = http_request(
        "POST",
        f"{endpoint}/v1/messages",
        body=loop_body,
        headers={"Content-Type": "application/json", "X-Bedrock-Session-Id": "e2e-stuck-loop"},
    )
    if l_code != 429 or l_hdrs.get("x-bedrock-guard-block-reason") != "loop_breaker":
        raise AssertionError(
            f"Expected HTTP 429 with X-Bedrock-Guard-Block-Reason=loop_breaker, got {l_code} ({l_hdrs.get('x-bedrock-guard-block-reason')})"
        )

    loop_trips_after, _ = scrape_cluster_metric(replica_targets, "bedrock_guard_loop_trips_total")
    if loop_trips_after - loop_trips_before < 1:
        raise AssertionError("Cluster-wide bedrock_guard_loop_trips_total did not increment on stuck tool loop")

    sib_body = json.dumps({"model": model, "max_tokens": 16, "messages": [{"role": "user", "content": "Ping."}]}).encode("utf-8")
    sib_code, sib_hdrs, _ = http_request(
        "POST",
        f"{endpoint}/v1/messages",
        body=sib_body,
        headers={"Content-Type": "application/json", "X-Bedrock-Session-Id": "e2e-healthy-sibling"},
    )
    if sib_code != 200:
        raise AssertionError(f"Healthy sibling session was unexpectedly blocked ({sib_code})")
    assert_effective_scope(sib_hdrs, scope, "Healthy sibling session")
    print("[PASS] 6/7 Stuck-agent loop breaker halted runaway thread (429) while healthy sibling succeeded (200)")

    # 7. Multi-replica USD budget cap trip, ALB replica participation (before direct probes!) & DynamoDB audit
    rejected_probe_reserve_micros = 0
    rej_before = 0.0
    burst_model = (
        "anthropic.claude-opus-4-1-20250805-v1:0"
        if require_stub_mode
        else (burst_model_override or (cache_model if verify_cache else model))
    )
    burst_base = (
        "Provide a concise 120-word explanation of two-phase distributed budget reservations. "
        * (8 if require_stub_mode else 32)
    )

    if trip_cap:
        rej_before, _ = scrape_cluster_metric(replica_targets, "bedrock_guard_budget_rejections_total")

        def validate_stage7_wave_response(
            r_code: int,
            r_hdrs: Dict[str, str],
            r_raw: bytes,
            req_label: str,
        ) -> bool:
            if r_code == 200:
                assert_effective_scope(r_hdrs, scope, req_label)
                return False
            if r_code == 429 and r_hdrs.get("x-bedrock-guard-block-reason") == "budget_exceeded":
                return True
            snippet = r_raw.decode("utf-8", errors="replace")[:200]
            raise AssertionError(
                f"{req_label} returned unexpected HTTP {r_code} "
                f"(block_reason={r_hdrs.get('x-bedrock-guard-block-reason')!r}): {snippet}"
            )

        saw_429 = False
        for wave_idx in range(30):
            with concurrent.futures.ThreadPoolExecutor(max_workers=6) as pool:
                futs = []
                sids = []
                for worker_idx in range(6):
                    sid = f"e2e-cap-burst-{wave_idx}-{worker_idx}"
                    sids.append(sid)
                    req_body = json.dumps(
                        {
                            "model": burst_model,
                            "max_tokens": 512,
                            "messages": [{"role": "user", "content": f"[{sid}] {burst_base}"}],
                        }
                    ).encode("utf-8")
                    futs.append(
                        pool.submit(
                            http_request,
                            "POST",
                            f"{endpoint}/v1/messages",
                            req_body,
                            {"Content-Type": "application/json", "X-Bedrock-Session-Id": sid},
                        )
                    )
                results = [f.result() for f in futs]
            wave_saw_budget_429 = False
            for sid, (c, h, raw_resp) in zip(sids, results):
                if validate_stage7_wave_response(c, h, raw_resp, f"Stage 7 burst ({sid})"):
                    wave_saw_budget_429 = True
            if wave_saw_budget_429:
                saw_429 = True
                break
        if not saw_429:
            raise AssertionError("Budget cap did not trip HTTP 429 (budget_exceeded) within bounded request waves")

        # Concurrent waves reserve max_tokens across 6 in-flight requests simultaneously; when winners settle
        # fewer output tokens than max_tokens, their unused reservation is refunded. Drain any small post-settlement
        # refund headroom sequentially (inFlight=0) until a single sequential request is also rejected with 429.
        settled_429 = False
        for drain_idx in range(12):
            drain_sid = f"e2e-cap-drain-{drain_idx}"
            drain_body = json.dumps(
                {
                    "model": burst_model,
                    "max_tokens": 512,
                    "messages": [{"role": "user", "content": f"[{drain_sid}] {burst_base}"}],
                }
            ).encode("utf-8")
            d_code, d_hdrs, d_raw = http_request(
                "POST",
                f"{endpoint}/v1/messages",
                body=drain_body,
                headers={"Content-Type": "application/json", "X-Bedrock-Session-Id": drain_sid},
            )
            if validate_stage7_wave_response(d_code, d_hdrs, d_raw, f"Stage 7 drain ({drain_sid})"):
                settled_429 = True
                break
        if not settled_429:
            raise AssertionError("Sequential post-settlement drain did not reach settled HTTP 429 (budget_exceeded)")

    # Verify every replica participated in serving ALB traffic BEFORE any direct per-replica probes are sent
    # (direct probes increment each server's request counter even on 429 rejections).
    _, reqs_after_alb_per_replica = scrape_cluster_metric(replica_targets, "bedrock_guard_requests_total")
    for r_url in replica_targets:
        delta_reqs = reqs_after_alb_per_replica[r_url] - reqs_before_per_replica[r_url]
        if delta_reqs <= 0:
            raise AssertionError(
                f"ALB participation failure: replica {r_url} served 0 requests via {endpoint} "
                f"(expected all {expected_replicas} replicas to participate before direct probes)"
            )

    if trip_cap:
        # Separate assertion: confirm post-cap 429 rejection on primary endpoint AND directly on every replica!
        for probe_idx, check_target in enumerate(list(dict.fromkeys([endpoint] + replica_targets))):
            probe_sid = f"e2e-postcap-probe-{probe_idx}"
            probe_payload = json.dumps(
                {
                    "model": burst_model,
                    "max_tokens": 512,
                    "messages": [{"role": "user", "content": f"[{probe_sid}] {burst_base}"}],
                }
            ).encode("utf-8")
            post_code, post_hdrs, post_err_raw = http_request(
                "POST",
                f"{check_target}/v1/chat/completions",
                body=probe_payload,
                headers={"Content-Type": "application/json", "X-Bedrock-Session-Id": probe_sid},
            )
            if post_code != 429 or post_hdrs.get("x-bedrock-guard-block-reason") != "budget_exceeded":
                raise AssertionError(
                    f"Expected post-cap call on {check_target} to fail closed with 429 budget_exceeded, got {post_code}"
                )
            m_est = REJECTION_ESTIMATE_RE.search(post_err_raw.decode("utf-8", errors="replace"))
            if m_est:
                rejected_probe_reserve_micros = max(
                    rejected_probe_reserve_micros,
                    int(round(float(m_est.group(2)) * 1_000_000)),
                )

        rej_after, _ = scrape_cluster_metric(replica_targets, "bedrock_guard_budget_rejections_total")
        if rej_after - rej_before < 1:
            raise AssertionError("Expected cluster-wide bedrock_guard_budget_rejections_total to increment after cap trip")

    # Refresh /status buckets after traffic in case a UTC hour boundary rolled during execution
    _, _, post_status_raw = http_request("GET", f"{endpoint}/status")
    post_b = find_scope_budget(json.loads(post_status_raw.decode("utf-8")), scope)
    if post_b.get("hourBucket"):
        observed_hours.add(str(post_b["hourBucket"]))
    if post_b.get("dayBucket"):
        observed_days.add(str(post_b["dayBucket"]))

    if has_ddb_audit:
        ddb = ddb_client_override
        if ddb is None:
            import boto3  # type: ignore

            ddb = boto3.client("dynamodb", region_name=region)
        audit_dynamodb_ledger(
            ddb_client=ddb,
            table_name=dynamodb_table,
            scope=scope,
            expected_hour_buckets=observed_hours,
            expected_day_buckets=observed_days,
            hourly_limit_micros=hourly_limit_micros,
            rejected_probe_reserve_micros=max(1, rejected_probe_reserve_micros),
            expect_cap_tripped=trip_cap,
        )

    if trip_cap:
        ddb_note = f", DynamoDB table {dynamodb_table} audited" if has_ddb_audit else ""
        print(
            f"[PASS] 7/7 Shared USD budget circuit breaker tripped 429 across all {len(replica_targets)} replica(s){ddb_note}"
        )
    else:
        ddb_note = f" (DynamoDB table {dynamodb_table} independently verified)" if has_ddb_audit else ""
        print(f"[SKIP] 7/7 Budget-cap exhaustion (--trip-budget-cap not requested){ddb_note}")


class _InMemoryDynamoMock:
    """Deterministic in-memory mock of boto3 DynamoDB GetItem + paginated Scan for offline self-tests."""

    def __init__(self, hour_bucket: str, day_bucket: str, spent_micros: int, rev: int) -> None:
        now = int(time.time())
        self.items: Dict[str, Dict[str, Any]] = {
            f"default|h|{hour_bucket}": {
                "pk": {"S": f"default|h|{hour_bucket}"},
                "spent_micros": {"N": str(spent_micros)},
                "rev": {"N": str(rev)},
                "epoch": {"S": "ep1"},
                "ttl": {"N": str(now + 172800)},
            },
            f"default|d|{day_bucket}": {
                "pk": {"S": f"default|d|{day_bucket}"},
                "spent_micros": {"N": str(spent_micros)},
                "rev": {"N": str(rev)},
                "epoch": {"S": "ep1"},
                "ttl": {"N": str(now + 259200)},
            },
        }
        # Populate 5 op# rows across multiple 2-item pages to exercise pagination + TTL validation
        for i in range(5):
            op_pk = f"op#selftest-{i}"
            self.items[op_pk] = {"pk": {"S": op_pk}, "ttl": {"N": str(now + 48 * 3600 - i * 10)}}

    def get_item(self, TableName: str, Key: Dict[str, Any], ConsistentRead: bool = False) -> Dict[str, Any]:
        pk = Key["pk"]["S"]
        if pk in self.items:
            return {"Item": self.items[pk]}
        return {}

    def scan(self, **kwargs: Any) -> Dict[str, Any]:
        keys = sorted(self.items.keys())
        start_idx = 0
        if "ExclusiveStartKey" in kwargs:
            last_pk = kwargs["ExclusiveStartKey"]["pk"]["S"]
            start_idx = keys.index(last_pk) + 1
        page_keys = keys[start_idx : start_idx + 2]  # Force multi-page pagination (2 items/page)
        prefix = kwargs.get("ExpressionAttributeValues", {}).get(":op_prefix", {}).get("S", "")
        matched = [self.items[k] for k in page_keys if k.startswith(prefix)]
        out: Dict[str, Any] = {"Items": matched}
        if start_idx + 2 < len(keys):
            out["LastEvaluatedKey"] = {"pk": {"S": page_keys[-1]}}
        return out


class _SelfTestMockHandler(BaseHTTPRequestHandler):
    lock = threading.Lock()
    requests_total = 0
    inference_attempts = 0
    spent_micros = 0
    hourly_limit_micros = 50_000  # $0.05
    loop_trips = 0
    cache_points_injected = 0
    cache_saved_usd = 0.0
    budget_rejections = 0
    seen_cache_prompts: set[str] = set()
    omit_state_backend = False
    override_budgets: Optional[List[Dict[str, Any]]] = None

    def log_message(self, fmt: str, *args: Any) -> None:
        return

    def _send_json(self, status: int, doc: Any, extra_headers: Optional[Dict[str, str]] = None) -> None:
        raw = json.dumps(doc).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(raw)))
        for k, v in (extra_headers or {}).items():
            self.send_header(k, v)
        self.end_headers()
        self.wfile.write(raw)

    def do_GET(self) -> None:
        cls = type(self)
        now_utc = datetime.datetime.now(datetime.timezone.utc)
        if self.path == "/healthz":
            self._send_json(200, {"status": "ok", "upstreamMode": "bedrock"})
            return
        if self.path == "/status":
            with cls.lock:
                spent_usd = cls.spent_micros / 1_000_000.0
                limit_usd = cls.hourly_limit_micros / 1_000_000.0
                budgets = cls.override_budgets or [
                    {
                        "scope": "default",
                        "hourBucket": now_utc.strftime("%Y-%m-%dT%H"),
                        "hourlySpentUsd": spent_usd,
                        "hourlyLimitUsd": limit_usd,
                        "dayBucket": now_utc.strftime("%Y-%m-%d"),
                        "dailySpentUsd": spent_usd,
                        "dailyLimitUsd": 0.25,
                        "inFlightUsd": 0.0,
                        "cacheSavedUsd": cls.cache_saved_usd,
                        "rejectedRequests": cls.budget_rejections,
                        "syncError": "",
                    }
                ]
            payload: Dict[str, Any] = {"budgets": budgets}
            if not cls.omit_state_backend:
                payload["stateBackend"] = "dynamodb"
            self._send_json(200, payload)
            return
        if self.path == "/metrics":
            with cls.lock:
                text = (
                    f"bedrock_guard_requests_total {cls.requests_total}\n"
                    f"bedrock_guard_loop_trips_total {cls.loop_trips}\n"
                    f"bedrock_guard_cache_points_injected_total {cls.cache_points_injected}\n"
                    f'bedrock_guard_cache_saved_usd_total{{scope="default"}} {cls.cache_saved_usd:.6f}\n'
                    f'bedrock_guard_budget_rejections_total{{scope="default"}} {cls.budget_rejections}\n'
                ).encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "text/plain; version=0.0.4")
            self.send_header("Content-Length", str(len(text)))
            self.end_headers()
            self.wfile.write(text)
            return
        if self.path == "/v1/models":
            self._send_json(200, {"object": "list", "data": [{"id": "eu.amazon.nova-lite-v1:0", "object": "model"}]})
            return
        self._send_json(404, {"error": "not_found"})

    def do_POST(self) -> None:
        cls = type(self)
        clen = int(self.headers.get("Content-Length") or "0")
        raw = self.rfile.read(clen) if clen > 0 else b"{}"
        doc = json.loads(raw.decode("utf-8"))

        if self.path == "/mcp":
            self._send_json(200, {"jsonrpc": "2.0", "id": doc.get("id", 1), "result": {"content": [{"type": "text", "text": "ok"}]}})
            return

        with cls.lock:
            cls.requests_total += 1
            cls.inference_attempts += 1

        scope_hdrs = {"X-Bedrock-Guard-Scope": "default"}

        # Detect 4x identical tool_use loop
        msgs = doc.get("messages") or []
        tool_uses = []
        for m in msgs:
            if isinstance(m.get("content"), list):
                for blk in m["content"]:
                    if isinstance(blk, dict) and blk.get("type") == "tool_use":
                        tool_uses.append((blk.get("name"), json.dumps(blk.get("input"), sort_keys=True)))
        if len(tool_uses) >= 4 and len(set(tool_uses[-4:])) == 1:
            with cls.lock:
                cls.loop_trips += 1
            self._send_json(
                429,
                {"type": "error", "error": {"type": "rate_limit_error", "message": "loop_detected"}},
                extra_headers={"X-Bedrock-Guard-Block-Reason": "loop_breaker"},
            )
            return

        # Check budget cap (simulate reservation > remaining headroom before settled spend equals cap!)
        reserve_cost = 9_000 if int(doc.get("max_tokens") or 32) >= 200 else 500
        settled_cost = 7_000 if reserve_cost == 9_000 else 500
        with cls.lock:
            if cls.spent_micros + reserve_cost > cls.hourly_limit_micros:
                cls.budget_rejections += 1
                msg = (
                    f'bedrock-guard: hourly budget limit ${cls.hourly_limit_micros/1e6:.6f} exceeded for scope "default" '
                    f"(current ${cls.spent_micros/1e6:.6f} + estimated ${reserve_cost/1e6:.6f})"
                )
                self._send_json(
                    429,
                    {"type": "error", "error": {"type": "rate_limit_error", "message": msg}},
                    extra_headers={"X-Bedrock-Guard-Block-Reason": "budget_exceeded"},
                )
                return
            cls.spent_micros += settled_cost

        if self.path.endswith("/converse"):
            self._send_json(
                200,
                {
                    "output": {"message": {"role": "assistant", "content": [{"text": "READY"}]}},
                    "stopReason": "end_turn",
                    "usage": {"inputTokens": 12, "outputTokens": 4, "totalTokens": 16},
                },
                extra_headers=scope_hdrs,
            )
            return

        if self.path.endswith("/converse-stream"):
            f1 = encode_eventstream_frame(
                {":message-type": "event", ":event-type": "contentBlockDelta", ":content-type": "application/json"},
                json.dumps({"contentBlockIndex": 0, "delta": {"text": "1 2"}}).encode("utf-8"),
            )
            f2 = encode_eventstream_frame(
                {":message-type": "event", ":event-type": "metadata", ":content-type": "application/json"},
                json.dumps({"usage": {"inputTokens": 10, "outputTokens": 4, "totalTokens": 14}}).encode("utf-8"),
            )
            payload = f1 + f2
            self.send_response(200)
            self.send_header("Content-Type", "application/vnd.amazon.eventstream")
            self.send_header("X-Bedrock-Guard-Scope", "default")
            self.send_header("Content-Length", str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)
            return

        if self.path == "/v1/messages":
            if doc.get("stream"):
                sse = (
                    'event: message_start\ndata: {"type":"message_start"}\n\n'
                    'event: content_block_delta\ndata: {"type":"content_block_delta","delta":{"type":"text_delta","text":"OK"}}\n\n'
                    'event: message_stop\ndata: {"type":"message_stop"}\n\n'
                ).encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "text/event-stream")
                self.send_header("X-Bedrock-Guard-Scope", "default")
                self.send_header("Content-Length", str(len(sse)))
                self.end_headers()
                self.wfile.write(sse)
                return

            sys_text = doc.get("system") or ""
            extra_hdrs = dict(scope_hdrs)
            usage = {"input_tokens": 20, "output_tokens": 6, "cache_creation_input_tokens": 0, "cache_read_input_tokens": 0}
            if isinstance(sys_text, str) and len(sys_text) >= 4096:
                extra_hdrs["X-Bedrock-Guard-Cache-Injected"] = "1"
                with cls.lock:
                    cls.cache_points_injected += 1
                    if sys_text in cls.seen_cache_prompts:
                        usage["cache_read_input_tokens"] = 1520
                        cls.cache_saved_usd += 0.0011
                    else:
                        cls.seen_cache_prompts.add(sys_text)
                        usage["cache_creation_input_tokens"] = 1520
            self._send_json(
                200,
                {"id": "msg_1", "type": "message", "role": "assistant", "content": [{"type": "text", "text": "OK"}], "usage": usage},
                extra_headers=extra_hdrs,
            )
            return

        if self.path == "/v1/chat/completions":
            sse = (
                'data: {"id":"chatcmpl-1","object":"chat.completion.chunk","choices":[{"index":0,"delta":{"content":"OK"}}]}\n\n'
                "data: [DONE]\n\n"
            ).encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream")
            self.send_header("X-Bedrock-Guard-Scope", "default")
            self.send_header("Content-Length", str(len(sse)))
            self.end_headers()
            self.wfile.write(sse)
            return

        self._send_json(404, {"error": "not_found"})


def _reset_selftest_state() -> None:
    _SelfTestMockHandler.requests_total = 0
    _SelfTestMockHandler.inference_attempts = 0
    _SelfTestMockHandler.spent_micros = 0
    _SelfTestMockHandler.loop_trips = 0
    _SelfTestMockHandler.cache_points_injected = 0
    _SelfTestMockHandler.cache_saved_usd = 0.0
    _SelfTestMockHandler.budget_rejections = 0
    _SelfTestMockHandler.seen_cache_prompts = set()
    _SelfTestMockHandler.omit_state_backend = False
    _SelfTestMockHandler.override_budgets = None


class _SelfTestHTTPServer(ThreadingHTTPServer):
    # Default HTTPServer.request_queue_size is 5, which can RST the 6th concurrent SYN
    # from Stage 7's 6-worker burst on BSD/macOS loopback sockets.
    request_queue_size = 64


def run_offline_self_test() -> None:
    _reset_selftest_state()
    srv = _SelfTestHTTPServer(("127.0.0.1", 0), _SelfTestMockHandler)
    port = srv.server_address[1]
    t = threading.Thread(target=srv.serve_forever, daemon=True)
    t.start()
    try:
        base_url = f"http://127.0.0.1:{port}"

        def expect_preflight_abort(label: str, **overrides: Any) -> None:
            _SelfTestMockHandler.inference_attempts = 0
            kwargs: Dict[str, Any] = {
                "endpoint": base_url,
                "replica_targets": [base_url],
                "expected_replicas": 1,
                "region": "eu-west-2",
                "expect_backend": "dynamodb",
                "scope": "default",
                "model": "eu.amazon.nova-lite-v1:0",
                "cache_model": "eu.anthropic.claude-3-5-haiku-20241022-v1:0",
                "max_hourly_usd": 0.50,
                "verify_cache": False,
                "trip_cap": False,
                "dynamodb_table": "",
                "use_boto3": False,
            }
            kwargs.update(overrides)
            try:
                run_verification(**kwargs)
            except AssertionError:
                if _SelfTestMockHandler.inference_attempts != 0:
                    raise AssertionError(f"{label}: aborted too late after {_SelfTestMockHandler.inference_attempts} inference attempt(s)")
                return
            raise AssertionError(f"{label}: expected pre-flight SAFETY ABORT, but succeeded")

        # 1. Two-scope mismatch regression: default=$25, test=$0.05 with --scope test must abort with 0 inference attempts!
        _SelfTestMockHandler.override_budgets = [
            {"scope": "default", "hourlyLimitUsd": 25.0, "hourlySpentUsd": 0.0, "syncError": ""},
            {"scope": "test", "hourlyLimitUsd": 0.05, "hourlySpentUsd": 0.0, "syncError": ""},
        ]
        expect_preflight_abort("two_scope_mismatch", scope="test")
        expect_preflight_abort("default_25_exceeds_ceiling", scope="default")

        # 2. Non-finite, string, boolean, zero, and negative budget values must all abort with 0 inference attempts!
        expect_preflight_abort("cli_nan_ceiling", max_hourly_usd=float("nan"))
        expect_preflight_abort("cli_inf_ceiling", max_hourly_usd=float("inf"))
        for bad_limit in ("NaN", "0.05", True, False, None, 0.0, -0.05, float("nan"), float("inf")):
            _SelfTestMockHandler.override_budgets = [
                {"scope": "default", "hourlyLimitUsd": bad_limit, "hourlySpentUsd": 0.0, "syncError": ""}
            ]
            expect_preflight_abort(f"bad_status_limit_{bad_limit!r}")

        # 3. Missing stateBackend without independent DynamoDB audit must abort with 0 inference attempts!
        _reset_selftest_state()
        _SelfTestMockHandler.omit_state_backend = True
        expect_preflight_abort("missing_state_backend_without_ddb_evidence", expect_backend="dynamodb", dynamodb_table="")
        expect_preflight_abort("missing_state_backend_expect_memory", expect_backend="memory")

        # 3b. Conflicting caps ($0.05 vs $0.40, both <= $0.50 ceiling) must abort preflight in BOTH replica orders!
        _reset_selftest_state()

        class _Conflict40MockHandler(_SelfTestMockHandler):
            lock = threading.Lock()
            requests_total = 0
            inference_attempts = 0
            spent_micros = 0
            hourly_limit_micros = 400_000  # $0.40
            loop_trips = 0
            cache_points_injected = 0
            cache_saved_usd = 0.0
            budget_rejections = 0
            seen_cache_prompts: set[str] = set()
            omit_state_backend = False
            override_budgets = None

        srv40 = _SelfTestHTTPServer(("127.0.0.1", 0), _Conflict40MockHandler)
        t40 = threading.Thread(target=srv40.serve_forever, daemon=True)
        t40.start()
        try:
            url40 = f"http://127.0.0.1:{srv40.server_address[1]}"
            expect_preflight_abort(
                "conflicting_caps_order_05_40",
                replica_targets=[base_url, url40],
                expected_replicas=2,
                max_hourly_usd=0.50,
            )
            expect_preflight_abort(
                "conflicting_caps_order_40_05",
                replica_targets=[url40, base_url],
                expected_replicas=2,
                max_hourly_usd=0.50,
            )
            if _Conflict40MockHandler.inference_attempts != 0:
                raise AssertionError("conflicting-cap replica received unexpected inference request")
        finally:
            srv40.shutdown()
            srv40.server_close()

        # 4. Full 7-stage end-to-end verification including missing stateBackend independently proven via paginated DynamoDB audit
        #    and settled spend (45,000 micros) stopping below 50,000 cap due to 9,000-micro reservation headroom!
        _reset_selftest_state()
        _SelfTestMockHandler.omit_state_backend = True
        now_utc = datetime.datetime.now(datetime.timezone.utc)
        ddb_mock = _InMemoryDynamoMock(
            hour_bucket=now_utc.strftime("%Y-%m-%dT%H"),
            day_bucket=now_utc.strftime("%Y-%m-%d"),
            spent_micros=45_000,  # < 50,000 limit, but 45,000 + 9,000 reserve > 50,000!
            rev=14,
        )
        run_verification(
            endpoint=base_url,
            replica_targets=[base_url],
            expected_replicas=1,
            region="eu-west-2",
            expect_backend="dynamodb",
            scope="default",
            model="eu.amazon.nova-lite-v1:0",
            cache_model="eu.anthropic.claude-3-5-haiku-20241022-v1:0",
            max_hourly_usd=0.50,
            verify_cache=True,
            trip_cap=True,
            dynamodb_table="bedrock-guard-e2e-ledger",
            use_boto3=False,
            ddb_client_override=ddb_mock,
        )

        # 5. Stage 7 burst and drain responses must fail closed on unexpected 503s or wrong X-Bedrock-Guard-Scope headers,
        #    with each failure reporting the exact injected session ID and specific fault reason!
        global http_request
        orig_http_request = http_request
        for target_sid in ("e2e-cap-burst-0-0", "e2e-cap-drain-0"):
            for fault_mode, expected_snippets in (
                ("503", (f"({target_sid})", "unexpected HTTP 503", "ledger_uncertain")),
                ("wrong_scope_200", (f"({target_sid})", "routed to scope 'other' instead of verified scope 'default'")),
            ):
                _reset_selftest_state()

                def _fault_http_request(
                    method: str,
                    url: str,
                    body: Optional[bytes] = None,
                    headers: Optional[Dict[str, str]] = None,
                    timeout: float = 20.0,
                    _sid: str = target_sid,
                    _mode: str = fault_mode,
                ) -> Tuple[int, Dict[str, str], bytes]:
                    req_sid = (headers or {}).get("X-Bedrock-Session-Id", "")
                    if req_sid == _sid:
                        if _mode == "503":
                            return (
                                503,
                                {"content-type": "application/json", "x-bedrock-guard-block-reason": "ledger_uncertain"},
                                b'{"error":{"message":"ledger unavailable"}}',
                            )
                        return (
                            200,
                            {"content-type": "application/json", "x-bedrock-guard-scope": "other"},
                            b'{"id":"msg_1","type":"message","content":[{"type":"text","text":"OK"}],"usage":{"input_tokens":1,"output_tokens":1}}',
                        )
                    return orig_http_request(method, url, body, headers, timeout)

                http_request = _fault_http_request
                try:
                    caught_msg = ""
                    try:
                        run_verification(
                            endpoint=base_url,
                            replica_targets=[base_url],
                            expected_replicas=1,
                            region="eu-west-2",
                            expect_backend="dynamodb",
                            scope="default",
                            model="eu.amazon.nova-lite-v1:0",
                            cache_model="eu.anthropic.claude-3-5-haiku-20241022-v1:0",
                            max_hourly_usd=0.50,
                            verify_cache=False,
                            trip_cap=True,
                            dynamodb_table="",
                            use_boto3=False,
                        )
                    except AssertionError as exc:
                        caught_msg = str(exc)
                    if not caught_msg:
                        raise AssertionError(f"Stage 7 failed to reject {fault_mode} on {target_sid}!")
                    for want_snip in expected_snippets:
                        if want_snip not in caught_msg:
                            raise AssertionError(
                                f"Stage 7 {fault_mode} on {target_sid} failed for wrong reason: "
                                f"missing {want_snip!r} in {caught_msg!r}"
                            )
                finally:
                    http_request = orig_http_request

        print("OK: offline self-test completed all 7 verification stages and safety regressions ($0.00, zero external calls)")
    finally:
        srv.shutdown()
        srv.server_close()


def main(argv: Optional[List[str]] = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)

    if args.scope != "default":
        print(
            f"ERROR: non-default --scope {args.scope!r} is rejected because unsigned/SigV4 requests route to 'default'",
            file=sys.stderr,
        )
        return 2
    if not REGION_RE.match(args.region):
        print(f"ERROR: invalid AWS region {args.region!r}", file=sys.stderr)
        return 2
    if not math.isfinite(args.max_allowed_hourly_budget_usd) or not (0.0 < args.max_allowed_hourly_budget_usd <= 5.0):
        print("ERROR: --max-allowed-hourly-budget-usd must be a finite number in (0.0, 5.0]", file=sys.stderr)
        return 2

    if args.offline_self_test:
        if args.endpoint or args.replica_endpoints:
            print("ERROR: --endpoint / --replica-endpoints cannot be combined with --offline-self-test", file=sys.stderr)
            return 2
        run_offline_self_test()
        return 0

    if args.offline_against_stub_endpoint:
        if args.endpoint:
            print("ERROR: --endpoint cannot be combined with --offline-against-stub-endpoint", file=sys.stderr)
            return 2
        try:
            stub_url = validate_endpoint_url(args.offline_against_stub_endpoint, require_loopback=True)
            rep_urls = parse_replica_endpoints(
                args.replica_endpoints,
                args.expected_replicas,
                primary_endpoint=stub_url,
                require_loopback=True,
            )
        except ValueError as exc:
            print(f"ERROR: {exc}", file=sys.stderr)
            return 2
        run_verification(
            endpoint=stub_url,
            replica_targets=rep_urls,
            expected_replicas=args.expected_replicas,
            region=args.region,
            expect_backend=args.expect_backend,
            scope=args.scope,
            model=args.model,
            cache_model=args.cache_model,
            max_hourly_usd=args.max_allowed_hourly_budget_usd,
            verify_cache=args.verify_prompt_cache,
            trip_cap=args.trip_budget_cap,
            dynamodb_table="",
            use_boto3=False,
            require_stub_mode=True,
            burst_model_override=args.burst_model.strip(),
        )
        return 0

    try:
        endpoint = validate_endpoint_url(args.endpoint)
        rep_urls = parse_replica_endpoints(
            args.replica_endpoints,
            args.expected_replicas,
            primary_endpoint=endpoint,
            require_loopback=False,
        )
    except ValueError as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 2

    try:
        import boto3  # noqa: F401 # type: ignore
    except ImportError:
        print("ERROR: boto3 is required for --confirm-live-aws mode (pip install boto3)", file=sys.stderr)
        return 2

    run_verification(
        endpoint=endpoint,
        replica_targets=rep_urls,
        expected_replicas=args.expected_replicas,
        region=args.region,
        expect_backend=args.expect_backend,
        scope=args.scope,
        model=args.model,
        cache_model=args.cache_model,
        max_hourly_usd=args.max_allowed_hourly_budget_usd,
        verify_cache=args.verify_prompt_cache,
        trip_cap=args.trip_budget_cap,
        dynamodb_table=args.dynamodb_table.strip(),
        use_boto3=True,
        burst_model_override=args.burst_model.strip(),
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
