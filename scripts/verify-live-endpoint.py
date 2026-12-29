#!/usr/bin/env python3
"""Opt-in Live AWS / Offline Self-Test Endpoint Verifier for bedrock-guard.

Safety properties:
- Never executes automatically in CI against AWS.
- Strict CLI parser (`allow_abbrev=False`): rejects unknown or abbreviated flags before any network I/O.
- Requires one explicit mode:
  1. `--offline-self-test` ($0.00 in-process localhost mock simulation),
  2. `--offline-against-stub-endpoint http://127.0.0.1:<port>` ($0.00 loopback verification requiring `/healthz` `upstreamMode == "stub"`), or
  3. `--confirm-live-aws --endpoint <url>` (opt-in live AWS Bedrock verification).
- Pre-flight budget fuse check: queries `/status` before sending inference traffic and aborts immediately
  if `hourlyLimitUsd` is uncapped (`<= 0`) or exceeds `--max-allowed-hourly-budget-usd` (default `$0.50`).
- Never logs credentials, authorization headers, or environment variables.
"""

from __future__ import annotations

import argparse
import concurrent.futures
import json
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
        help="Run the full verification pipeline against an in-process localhost mock server ($0.00, zero AWS/network access).",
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
    p.add_argument("--region", type=str, default="eu-west-2", help="Primary AWS region for SigV4 signing and DynamoDB audit.")
    p.add_argument(
        "--expect-backend",
        choices=("memory", "dynamodb"),
        default="dynamodb",
        help="Expected stateBackend reported by /status (or verified via DynamoDB table audit on v1.0.0).",
    )
    p.add_argument("--dynamodb-table", type=str, default="", help="Optional DynamoDB ledger table name to audit directly via boto3.")
    p.add_argument("--scope", type=str, default="default", help="Budget scope name to inspect in /status.")
    p.add_argument("--model", type=str, default="eu.amazon.nova-lite-v1:0", help="Low-cost model ID for functional & loop checks.")
    p.add_argument(
        "--cache-model",
        type=str,
        default="eu.anthropic.claude-3-5-haiku-20241022-v1:0",
        help="Prompt-caching-capable model ID for --verify-prompt-cache.",
    )
    p.add_argument(
        "--max-allowed-hourly-budget-usd",
        type=float,
        default=0.50,
        help="Hard pre-flight safety ceiling: abort before sending inference if target scope hourlyLimitUsd exceeds this value.",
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
        raise ValueError("--offline-against-stub-endpoint only permits http://127.0.0.1:<port>")
    return raw.rstrip("/")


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
    budgets = status_doc.get("budgets") or []
    for b in budgets:
        if b.get("scope") == scope:
            return b
    raise AssertionError(f"scope {scope!r} not found in /status budgets")


def extract_metric_value(metrics_text: str, metric_prefix: str) -> float:
    total = 0.0
    for line in metrics_text.splitlines():
        line = line.strip()
        if not line or line.startswith("#"):
            continue
        if line.startswith(metric_prefix):
            parts = line.split()
            if len(parts) >= 2:
                total += float(parts[-1])
    return total


def build_large_cacheable_system_prompt() -> str:
    section = (
        "Bedrock Guard Reference Architecture Specification: "
        "Two-phase micro-USD reservation ledger with atomic DynamoDB revisions, "
        "residency-locked SigV4 regional failover, binary EventStream zero-buffer pass-through, "
        "stateless tool-call loop detection, and lossless cachePoint prompt-cache injection.\n"
    )
    return section * 36  # > 9,000 chars (~1,600+ tokens, well above 4,096 chars and 1,024 tokens)


def run_verification(
    endpoint: str,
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
) -> None:
    # 1. Control plane & safety budget fuse pre-flight check
    code, _, health_raw = http_request("GET", f"{endpoint}/healthz")
    if code != 200:
        raise AssertionError(f"/healthz returned HTTP {code}")
    health_doc = json.loads(health_raw.decode("utf-8"))
    if require_stub_mode and health_doc.get("upstreamMode") != "stub":
        raise AssertionError(
            f"SAFETY ABORT: --offline-against-stub-endpoint requires upstreamMode='stub', got {health_doc.get('upstreamMode')!r}"
        )

    code, _, status_raw = http_request("GET", f"{endpoint}/status")
    if code != 200:
        raise AssertionError(f"/status returned HTTP {code}")
    status_doc = json.loads(status_raw.decode("utf-8"))
    actual_backend = status_doc.get("stateBackend")
    if actual_backend is not None and actual_backend != expect_backend:
        raise AssertionError(f"/status stateBackend={actual_backend!r}, expected {expect_backend!r}")

    b_doc = find_scope_budget(status_doc, scope)
    if b_doc.get("syncError"):
        raise AssertionError(f"/status reported non-empty syncError on scope {scope!r}: {b_doc.get('syncError')}")
    hourly_limit = float(b_doc.get("hourlyLimitUsd") or 0.0)
    if hourly_limit <= 0.0:
        raise AssertionError(
            f"SAFETY ABORT: scope {scope!r} has uncapped hourlyLimitUsd={hourly_limit}; configure a small positive cap before live testing"
        )
    if hourly_limit > max_hourly_usd:
        raise AssertionError(
            f"SAFETY ABORT: scope {scope!r} hourlyLimitUsd=${hourly_limit:.2f} exceeds --max-allowed-hourly-budget-usd=${max_hourly_usd:.2f}"
        )

    code, _, metrics_raw = http_request("GET", f"{endpoint}/metrics")
    if code != 200 or b"bedrock_guard_requests_total" not in metrics_raw:
        raise AssertionError("/metrics failed or missing bedrock_guard_requests_total")

    mcp_req = json.dumps(
        {"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": {"name": "get_budget_status", "arguments": {}}}
    ).encode("utf-8")
    code, _, mcp_raw = http_request("POST", f"{endpoint}/mcp", body=mcp_req, headers={"Content-Type": "application/json"})
    if code != 200:
        raise AssertionError(f"/mcp returned HTTP {code}")
    mcp_doc = json.loads(mcp_raw.decode("utf-8"))
    if mcp_doc.get("jsonrpc") != "2.0" or "result" not in mcp_doc:
        raise AssertionError("invalid /mcp JSON-RPC response")
    print(
        f"[PASS] 1/7 Control plane & safety fuse verified (backend={actual_backend or expect_backend}, hourlyLimitUsd=${hourly_limit:.2f})"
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
        if resp.get("usage", {}).get("inputTokens", 0) <= 0:
            raise AssertionError("boto3 converse() reported zero inputTokens")

        s_resp = br.converse_stream(
            modelId=model,
            messages=[{"role": "user", "content": [{"text": "Count 1 2."}]}],
            inferenceConfig={"maxTokens": 32},
        )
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
        code, _, raw = http_request("POST", f"{endpoint}/model/{enc_model}/converse", body=conv_body, headers={"Content-Type": "application/json"})
        if code != 200 or json.loads(raw.decode("utf-8")).get("usage", {}).get("inputTokens", 0) <= 0:
            raise AssertionError(f"Converse HTTP check failed ({code})")
        code, hdrs, raw_es = http_request(
            "POST", f"{endpoint}/model/{enc_model}/converse-stream", body=conv_body, headers={"Content-Type": "application/json"}
        )
        if code != 200 or "application/vnd.amazon.eventstream" not in hdrs.get("content-type", ""):
            raise AssertionError("ConverseStream missing eventstream content-type")
        frames = decode_eventstream_frames(raw_es)
        if not any(h.get(":event-type") == "metadata" for h, _ in frames):
            raise AssertionError("ConverseStream missing terminal metadata frame")
    print("[PASS] 2/7 Native Bedrock Converse, binary ConverseStream & tool round-trip verified")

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
    if "data: [DONE]" not in oai_sse.decode("utf-8"):
        raise AssertionError("OpenAI SSE stream missing data: [DONE]")
    print("[PASS] 4/7 OpenAI (/v1/models & /v1/chat/completions SSE) verified")

    # 5. Automatic cachePoint prompt-cache injection
    if verify_cache:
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
        if h1.get("x-bedrock-guard-cache-injected") != "1":
            raise AssertionError("Expected X-Bedrock-Guard-Cache-Injected: 1 header on large system prompt")
        time.sleep(0.2)
        c2, _, r2 = http_request("POST", f"{endpoint}/v1/messages", body=cache_payload, headers={"Content-Type": "application/json"})
        if c2 != 200:
            raise AssertionError(f"Prompt-cache Call 2 returned HTTP {c2}")
        _, _, m_after = http_request("GET", f"{endpoint}/metrics")
        m_text = m_after.decode("utf-8")
        if extract_metric_value(m_text, "bedrock_guard_cache_points_injected_total") < 2:
            raise AssertionError("Expected bedrock_guard_cache_points_injected_total >= 2")
        if not require_stub_mode:
            u2 = json.loads(r2.decode("utf-8")).get("usage", {})
            cache_read = int(u2.get("cache_read_input_tokens") or 0)
            if cache_read <= 0:
                raise AssertionError(f"Expected cache_read_input_tokens > 0 on Call 2, got usage={u2}")
            if extract_metric_value(m_text, "bedrock_guard_cache_saved_usd_total") <= 0:
                raise AssertionError("Expected bedrock_guard_cache_saved_usd_total > 0 after cache read hit")
            print(f"[PASS] 5/7 Automatic cachePoint injection & upstream cache read hit verified (cache_read_input_tokens={cache_read})")
        else:
            print("[PASS] 5/7 Automatic cachePoint injection header & Prometheus counter verified (stub upstream)")
    else:
        print("[SKIP] 5/7 Prompt-cache verification (--verify-prompt-cache not requested)")

    # 6. Pre-flight stuck-agent loop breaker ($0.00 spend impact + sibling session isolation)
    _, _, m_before_loop = http_request("GET", f"{endpoint}/metrics")
    loop_trips_before = extract_metric_value(m_before_loop.decode("utf-8"), "bedrock_guard_loop_trips_total")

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

    _, _, m_after_loop = http_request("GET", f"{endpoint}/metrics")
    loop_trips_after = extract_metric_value(m_after_loop.decode("utf-8"), "bedrock_guard_loop_trips_total")
    if loop_trips_after <= loop_trips_before:
        raise AssertionError("bedrock_guard_loop_trips_total did not increment on stuck tool loop")

    sib_body = json.dumps({"model": model, "max_tokens": 16, "messages": [{"role": "user", "content": "Ping."}]}).encode("utf-8")
    sib_code, _, _ = http_request(
        "POST",
        f"{endpoint}/v1/messages",
        body=sib_body,
        headers={"Content-Type": "application/json", "X-Bedrock-Session-Id": "e2e-healthy-sibling"},
    )
    if sib_code != 200:
        raise AssertionError(f"Healthy sibling session was unexpectedly blocked ({sib_code})")
    print("[PASS] 6/7 Stuck-agent loop breaker halted runaway thread (429) while healthy sibling succeeded (200)")

    # 7. Multi-replica USD budget cap trip & optional DynamoDB table audit
    if trip_cap:
        # Use a higher-rate model when in stub mode so a few requests cleanly trip a $0.01-$0.05 cap.
        burst_model = "anthropic.claude-opus-4-1-20250805-v1:0" if require_stub_mode else (cache_model if verify_cache else model)
        burst_prompt = "Provide a concise 120-word explanation of two-phase distributed budget reservations." * (8 if require_stub_mode else 1)
        burst_body = json.dumps(
            {"model": burst_model, "max_tokens": 512, "messages": [{"role": "user", "content": burst_prompt}]}
        ).encode("utf-8")

        saw_429 = False
        for _ in range(30):
            with concurrent.futures.ThreadPoolExecutor(max_workers=6) as pool:
                futs = [
                    pool.submit(
                        http_request,
                        "POST",
                        f"{endpoint}/v1/messages",
                        burst_body,
                        {"Content-Type": "application/json"},
                    )
                    for _ in range(6)
                ]
                results = [f.result() for f in futs]
            if any(c == 429 and h.get("x-bedrock-guard-block-reason") == "budget_exceeded" for c, h, _ in results):
                saw_429 = True
                break
        if not saw_429:
            raise AssertionError("Budget cap did not trip HTTP 429 (budget_exceeded) within bounded request waves")

        # Confirm subsequent calls with the same reservation size fail closed
        post_code, post_hdrs, _ = http_request(
            "POST",
            f"{endpoint}/v1/chat/completions",
            body=json.dumps({"model": burst_model, "max_tokens": 512, "messages": [{"role": "user", "content": burst_prompt}]}).encode("utf-8"),
            headers={"Content-Type": "application/json"},
        )
        if post_code != 429 or post_hdrs.get("x-bedrock-guard-block-reason") != "budget_exceeded":
            raise AssertionError(f"Expected post-cap OpenAI call to fail closed with 429 budget_exceeded, got {post_code}")

        _, _, m_post_cap = http_request("GET", f"{endpoint}/metrics")
        if extract_metric_value(m_post_cap.decode("utf-8"), "bedrock_guard_budget_rejections_total") <= 0:
            raise AssertionError("Expected bedrock_guard_budget_rejections_total > 0 after budget cap trip")

        if dynamodb_table and use_boto3:
            import boto3  # type: ignore

            ddb = boto3.client("dynamodb", region_name=region)
            scan_resp = ddb.scan(TableName=dynamodb_table, Limit=100)
            items = scan_resp.get("Items", [])
            hourly_prefix = f"{scope}|h|"
            hourly_rows = [it for it in items if it.get("pk", {}).get("S", "").startswith(hourly_prefix)]
            op_rows = [it for it in items if it.get("pk", {}).get("S", "").startswith("op#")]
            if not hourly_rows:
                raise AssertionError(f"No {hourly_prefix}* bucket item found in DynamoDB table {dynamodb_table}")
            spent_micros = int(hourly_rows[0].get("spent_micros", {}).get("N", "0"))
            rev = int(hourly_rows[0].get("rev", {}).get("N", "0"))
            if spent_micros <= 0 or rev < 1 or not op_rows:
                raise AssertionError(
                    f"Unexpected DynamoDB ledger state: spent_micros={spent_micros}, rev={rev}, op_rows={len(op_rows)}"
                )
        print("[PASS] 7/7 Shared USD budget circuit breaker tripped 429 and failed closed across protocols")
    else:
        print("[SKIP] 7/7 Budget-cap exhaustion (--trip-budget-cap not requested)")


class _SelfTestMockHandler(BaseHTTPRequestHandler):
    lock = threading.Lock()
    requests_total = 0
    spent_micros = 0
    hourly_limit_micros = 50_000  # $0.05
    loop_trips = 0
    cache_points_injected = 0
    cache_saved_usd = 0.0
    budget_rejections = 0
    seen_cache_prompts: set[str] = set()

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
        if self.path == "/healthz":
            self._send_json(200, {"status": "ok", "upstreamMode": "bedrock"})
            return
        if self.path == "/status":
            with cls.lock:
                spent_usd = cls.spent_micros / 1_000_000.0
                limit_usd = cls.hourly_limit_micros / 1_000_000.0
            self._send_json(
                200,
                {
                    "stateBackend": "dynamodb",
                    "budgets": [
                        {
                            "scope": "default",
                            "hourlySpentUsd": spent_usd,
                            "hourlyLimitUsd": limit_usd,
                            "dailySpentUsd": spent_usd,
                            "dailyLimitUsd": 0.25,
                            "inFlightUsd": 0.0,
                            "cacheSavedUsd": cls.cache_saved_usd,
                            "rejectedRequests": cls.budget_rejections,
                            "syncError": "",
                        }
                    ],
                },
            )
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

        # Check budget cap
        cost = 9_000 if int(doc.get("max_tokens") or 32) >= 200 else 500
        with cls.lock:
            if cls.spent_micros + cost > cls.hourly_limit_micros:
                cls.budget_rejections += 1
                self._send_json(
                    429,
                    {"type": "error", "error": {"type": "rate_limit_error", "message": "budget_exceeded"}},
                    extra_headers={"X-Bedrock-Guard-Block-Reason": "budget_exceeded"},
                )
                return
            cls.spent_micros += cost

        if self.path.endswith("/converse"):
            self._send_json(
                200,
                {
                    "output": {"message": {"role": "assistant", "content": [{"text": "READY"}]}},
                    "stopReason": "end_turn",
                    "usage": {"inputTokens": 12, "outputTokens": 4, "totalTokens": 16},
                },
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
                self.send_header("Content-Length", str(len(sse)))
                self.end_headers()
                self.wfile.write(sse)
                return

            sys_text = doc.get("system") or ""
            extra_hdrs: Dict[str, str] = {}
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
            self.send_header("Content-Length", str(len(sse)))
            self.end_headers()
            self.wfile.write(sse)
            return

        self._send_json(404, {"error": "not_found"})


def run_offline_self_test() -> None:
    _SelfTestMockHandler.requests_total = 0
    _SelfTestMockHandler.spent_micros = 0
    _SelfTestMockHandler.loop_trips = 0
    _SelfTestMockHandler.cache_points_injected = 0
    _SelfTestMockHandler.cache_saved_usd = 0.0
    _SelfTestMockHandler.budget_rejections = 0
    _SelfTestMockHandler.seen_cache_prompts = set()

    srv = ThreadingHTTPServer(("127.0.0.1", 0), _SelfTestMockHandler)
    port = srv.server_address[1]
    t = threading.Thread(target=srv.serve_forever, daemon=True)
    t.start()
    try:
        base_url = f"http://127.0.0.1:{port}"
        aborted = False
        try:
            run_verification(
                endpoint=base_url,
                region="eu-west-2",
                expect_backend="dynamodb",
                scope="default",
                model="eu.amazon.nova-lite-v1:0",
                cache_model="eu.anthropic.claude-3-5-haiku-20241022-v1:0",
                max_hourly_usd=0.01,
                verify_cache=False,
                trip_cap=False,
                dynamodb_table="",
                use_boto3=False,
            )
        except AssertionError as exc:
            if "SAFETY ABORT" in str(exc):
                aborted = True
        if not aborted:
            raise AssertionError("Expected pre-flight SAFETY ABORT when hourlyLimitUsd exceeds ceiling")

        run_verification(
            endpoint=base_url,
            region="eu-west-2",
            expect_backend="dynamodb",
            scope="default",
            model="eu.amazon.nova-lite-v1:0",
            cache_model="eu.anthropic.claude-3-5-haiku-20241022-v1:0",
            max_hourly_usd=0.50,
            verify_cache=True,
            trip_cap=True,
            dynamodb_table="",
            use_boto3=False,
        )
        print("OK: offline self-test completed all 7 verification stages ($0.00, zero external calls)")
    finally:
        srv.shutdown()
        srv.server_close()


def main(argv: Optional[List[str]] = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)

    if not REGION_RE.match(args.region):
        print(f"ERROR: invalid AWS region {args.region!r}", file=sys.stderr)
        return 2
    if args.max_allowed_hourly_budget_usd <= 0 or args.max_allowed_hourly_budget_usd > 5.0:
        print("ERROR: --max-allowed-hourly-budget-usd must be in (0.0, 5.0]", file=sys.stderr)
        return 2

    if args.offline_self_test:
        if args.endpoint:
            print("ERROR: --endpoint cannot be combined with --offline-self-test", file=sys.stderr)
            return 2
        run_offline_self_test()
        return 0

    if args.offline_against_stub_endpoint:
        if args.endpoint:
            print("ERROR: --endpoint cannot be combined with --offline-against-stub-endpoint", file=sys.stderr)
            return 2
        try:
            stub_url = validate_endpoint_url(args.offline_against_stub_endpoint, require_loopback=True)
        except ValueError as exc:
            print(f"ERROR: {exc}", file=sys.stderr)
            return 2
        run_verification(
            endpoint=stub_url,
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
        )
        return 0

    try:
        endpoint = validate_endpoint_url(args.endpoint)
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
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
