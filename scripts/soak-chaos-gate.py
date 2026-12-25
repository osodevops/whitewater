#!/usr/bin/env python3
"""Gated soak + chaos verification harness for a disposable 3-Node RF3 Riverbed.

Drives concurrent batched RF3 appends, durable RF3 FeedReader progress commits,
and tail-following temporary reads while periodically injecting real Docker
faults (follower restart, active range owner restart, and alias-preserving
network partition/heal). Enforces hard durability, convergence, throughput-tail,
and memory-bound invariants, and writes machine-readable JSON + Markdown
verification artifacts.
"""
from __future__ import annotations

import argparse
import base64
import dataclasses
import datetime
import json
import os
import statistics
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request
import uuid
from pathlib import Path
from typing import Any

COMPOSE = "compose.verify.yml"
PROJECT = os.environ.get("SOAK_COMPOSE_PROJECT", "whitewater-soak")
BASE_PORT = int(os.environ.get("SOAK_BASE_PORT", "7781"))
SUBNET = os.environ.get("SOAK_SUBNET", "10.250.246.0/24")
KEY = os.environ.get("WHITEWATER_ADMIN_API_KEY", "whitewater-local-development-admin-key")
ENDPOINTS = [f"http://localhost:{BASE_PORT + i}" for i in range(3)]


@dataclasses.dataclass
class GateThresholds:
    max_data_loss: int = 0
    min_tail_throughput_ratio: float = 0.25
    max_rss_growth_mb: float = 512.0
    max_unrecovered_chaos: int = 0


def evaluate_gate(summary: dict[str, Any], thresholds: GateThresholds | None = None) -> tuple[bool, list[str]]:
    t = thresholds or GateThresholds()
    failures: list[str] = []
    if summary.get("acked_writes", 0) <= 0:
        failures.append("zero acknowledged writes committed during soak")
    missing = int(summary.get("missing_keys", 0))
    if missing > t.max_data_loss:
        failures.append(f"acknowledged data loss detected: {missing} missing keys")
    reader_missing = int(summary.get("reader_missing_keys", 0))
    if reader_missing > t.max_data_loss:
        failures.append(f"durable FeedReader missed {reader_missing} committed keys")
    unrecovered = int(summary.get("chaos_failures", 0))
    if unrecovered > t.max_unrecovered_chaos:
        failures.append(f"{unrecovered} chaos injection(s) failed to converge")
    ratio = float(summary.get("tail_throughput_ratio", 1.0))
    if ratio < t.min_tail_throughput_ratio:
        failures.append(
            f"throughput tail degraded below threshold ({ratio:.2f} < {t.min_tail_throughput_ratio:.2f})"
        )
    rss_growth = float(summary.get("max_rss_growth_mb", 0.0))
    if rss_growth > t.max_rss_growth_mb:
        failures.append(
            f"Node RSS growth exceeded bound ({rss_growth:.1f} MiB > {t.max_rss_growth_mb:.1f} MiB)"
        )
    return (len(failures) == 0), failures


def render_markdown_report(summary: dict[str, Any], passed: bool, failures: list[str]) -> str:
    status = "PASS" if passed else "FAIL"
    lines = [
        f"# Whitewater Soak & Chaos Verification Report ({status})",
        "",
        f"- **Timestamp (UTC):** `{summary['timestamp_utc']}`",
        f"- **Git SHA:** `{summary.get('git_sha', 'unknown')}`",
        f"- **Duration:** `{summary['duration_s']:.1f}s` (target `{summary['target_duration_s']}s`)",
        f"- **Topology:** 3-Node RF3 OpenRaft Control Plane (`{summary['project']}`)",
        f"- **Workload:** `{summary['writers']}` concurrent writers (batch `{summary['batch_size']}`), "
        f"durable RF3 `FeedReader` + tail reader, chaos interval `{summary['chaos_interval_s']}s`",
        "",
        "## Gate Metrics",
        "",
        "| Metric | Value |",
        "| --- | --- |",
        f"| Acknowledged writes | `{summary['acked_writes']:,}` (`{summary['avg_write_rps']:,.1f}` rec/s) |",
        f"| Write batch latency p50 / p95 | `{summary['write_p50_ms']:.1f} ms` / `{summary['write_p95_ms']:.1f} ms` |",
        f"| Temporary full-scan verified keys | `{summary['verified_keys']:,}` (missing: `{summary['missing_keys']}`) |",
        f"| Durable RF3 `FeedReader` verified keys | `{summary['reader_verified_keys']:,}` (missing: `{summary['reader_missing_keys']}`) |",
        f"| Chaos faults injected / recovered | `{summary['chaos_injected']}` / `{summary['chaos_recovered']}` (failures: `{summary['chaos_failures']}`) |",
        f"| Throughput tail stability ratio (last/first half) | `{summary['tail_throughput_ratio']:.2f}` |",
        f"| Peak Node RSS / max RSS growth | `{summary['peak_rss_mb']:.1f} MiB` / `{summary['max_rss_growth_mb']:.1f} MiB` |",
        "",
    ]
    if summary.get("chaos_events"):
        lines += ["## Chaos Fault Timeline", "", "| # | Elapsed (s) | Action | Target | Recovery (s) | Status |", "| --- | --- | --- | --- | --- | --- |"]
        for i, ev in enumerate(summary["chaos_events"], 1):
            lines.append(
                f"| {i} | `{ev['elapsed_s']:.1f}` | `{ev['action']}` | `{ev['target']}` | `{ev['recovery_s']:.2f}` | `{ev['status']}` |"
            )
        lines.append("")
    if failures:
        lines += ["## Gate Failures", ""] + [f"- {f}" for f in failures] + [""]
    else:
        lines += ["## Verdict", "", "All durability, convergence, throughput-tail, and memory-bound soak/chaos gates **PASSED**.", ""]
    return "\n".join(lines)


def _compose_env() -> dict[str, str]:
    env = dict(os.environ)
    env["COMPOSE_PROJECT_NAME"] = PROJECT
    env["WHITEWATER_VERIFY_PORT_1"] = str(BASE_PORT)
    env["WHITEWATER_VERIFY_PORT_2"] = str(BASE_PORT + 1)
    env["WHITEWATER_VERIFY_PORT_3"] = str(BASE_PORT + 2)
    env["WHITEWATER_VERIFY_SUBNET"] = SUBNET
    return env


def compose(*args: str, timeout: int = 300) -> str:
    proc = subprocess.run(
        ["docker", "compose", "-f", COMPOSE, *args],
        env=_compose_env(),
        capture_output=True,
        text=True,
        timeout=timeout,
    )
    if proc.returncode != 0:
        raise RuntimeError(f"docker compose {' '.join(args)} failed:\n{proc.stdout}\n{proc.stderr}")
    return proc.stdout


def http_json(endpoint: str, path: str, method: str = "GET", body: Any = None, timeout: float = 20.0) -> tuple[int, dict[str, Any]]:
    data = json.dumps(body).encode() if body is not None else None
    headers = {"authorization": f"Bearer {KEY}"}
    if data is not None:
        headers["content-type"] = "application/json"
    req = urllib.request.Request(endpoint + path, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return resp.status, json.loads(resp.read())
    except urllib.error.HTTPError as err:
        raw = err.read() or b"{}"
        try:
            return err.code, json.loads(raw)
        except Exception:
            return err.code, {"error": raw.decode(errors="replace")}
    except OSError as err:
        return 0, {"error": str(err)}


def wait_converged(timeout_s: float = 180.0) -> None:
    deadline = time.monotonic() + timeout_s
    seen_tail = None
    last = []
    while time.monotonic() < deadline:
        statuses = []
        for ep in ENDPOINTS:
            st, body = http_json(ep, "/v1/admin/control-plane", "GET", timeout=5.0)
            if st == 200:
                statuses.append(body)
        last = statuses
        if len(statuses) == 3 and all(s.get("leader_id") is not None for s in statuses):
            if seen_tail is not None and all(
                (s.get("last_applied_index") or 0) >= seen_tail for s in statuses
            ):
                return
            seen_tail = max((s.get("last_log_index") or 0) for s in statuses)
        else:
            seen_tail = None
        time.sleep(0.5)
    raise RuntimeError(f"Control Plane did not converge within {timeout_s}s: {last}")


def wcl(script: str, timeout_s: float = 90.0) -> dict[str, Any]:
    req_id = str(uuid.uuid4())
    deadline = time.monotonic() + timeout_s
    last = None
    while time.monotonic() < deadline:
        for ep in ENDPOINTS:
            st, body = http_json(ep, "/v1/admin/wcl", "POST", {"request_id": req_id, "script": script})
            if st == 200:
                return body
            if st == 400:
                raise RuntimeError(f"WCL rejected: {body}")
            last = (st, body)
        time.sleep(0.5)
    raise RuntimeError(f"WCL timed out ({script}): {last}")


def sample_rss_mb() -> dict[str, float]:
    out: dict[str, float] = {}
    ids = compose("ps", "-q").strip().splitlines()
    if not ids:
        return out
    proc = subprocess.run(
        ["docker", "stats", "--no-stream", "--format", "{{.Name}}={{.MemUsage}}", *ids],
        capture_output=True,
        text=True,
        timeout=20,
    )
    if proc.returncode != 0:
        return out
    for line in proc.stdout.splitlines():
        if "=" not in line:
            continue
        name, usage = line.split("=", 1)
        part = usage.split("/")[0].strip()
        try:
            if part.endswith("GiB"):
                out[name] = float(part[:-3]) * 1024.0
            elif part.endswith("MiB"):
                out[name] = float(part[:-3])
            elif part.endswith("KiB"):
                out[name] = float(part[:-3]) / 1024.0
        except ValueError:
            pass
    return out


def inject_chaos_fault(action: str, feed: str) -> tuple[str, float]:
    t0 = time.monotonic()
    if action == "restart_follower":
        target = "node2"
        compose("restart", target)
    elif action == "restart_owner":
        placement = wcl(f"INSPECT PLACEMENT FOR FEED {feed};")["results"][0]["data"]
        owner = placement.get("owner", "control-1")
        target = "node" + owner.split("-")[-1] if owner.startswith("control-") else "node1"
        compose("restart", target)
    elif action == "partition_heal":
        target = "node3"
        net = f"{PROJECT}_default"
        cid = compose("ps", "-q", target).strip()
        subprocess.run(["docker", "network", "disconnect", net, cid], capture_output=True, check=False)
        time.sleep(4.0)
        subprocess.run(
            ["docker", "network", "connect", "--alias", target, net, cid],
            capture_output=True,
            check=False,
        )
    else:
        raise ValueError(f"unknown chaos action: {action}")
    wait_converged(timeout_s=180.0)
    return target, time.monotonic() - t0


def fetch_all_temp(feed: str, timeout_s: float = 180.0) -> set[str]:
    deadline = time.monotonic() + timeout_s
    last_err = None
    while time.monotonic() < deadline:
        keys: set[str] = set()
        cursor = ""
        err = None
        while True:
            st, page = http_json(
                ENDPOINTS[0],
                "/v1/readers/temporary/fetch",
                "POST",
                {"feed": feed, "after": cursor or None, "limit": 1000, "wait_ms": 0},
                timeout=30.0,
            )
            if st != 200:
                err = (st, page)
                break
            recs = page.get("records", [])
            for rec in recs:
                keys.add(base64.b64decode(rec["key_base64"]).decode())
            nxt = page.get("next_cursor") or ""
            if not recs or not nxt or nxt == cursor:
                break
            cursor = nxt
        if err is None:
            return keys
        last_err = err
        time.sleep(1.0)
    raise RuntimeError(f"fetch_all_temp failed: {last_err}")


def drain_durable_reader(reader: str, already_seen: set[str], timeout_s: float = 180.0) -> set[str]:
    seen = set(already_seen)
    deadline = time.monotonic() + timeout_s
    epoch = None
    ep_idx = 0
    while time.monotonic() < deadline:
        if epoch is None:
            for ep in ENDPOINTS:
                st, body = http_json(
                    ep,
                    "/v1/readers/open",
                    "POST",
                    {"request_id": str(uuid.uuid4()), "reader": reader, "capacity": 500},
                )
                if st == 200:
                    epoch = body["session_epoch"]
                    break
            if epoch is None:
                time.sleep(0.5)
                continue
        ep = ENDPOINTS[ep_idx % len(ENDPOINTS)]
        st, page = http_json(
            ep,
            "/v1/readers/fetch",
            "POST",
            {"request_id": str(uuid.uuid4()), "reader": reader, "session_epoch": epoch, "limit": 500, "wait_ms": 0},
            timeout=30.0,
        )
        if st != 200:
            ep_idx += 1
            epoch = None
            time.sleep(0.5)
            continue
        recs = page.get("records", [])
        if not recs:
            if page.get("pacing", {}).get("max_records") == 0:
                retry_ms = page.get("pacing", {}).get("retry_after_ms") or 100
                time.sleep(min(1.0, max(0.05, retry_ms / 1000.0)))
                continue
            return seen
        for rec in recs:
            seen.add(base64.b64decode(rec["key_base64"]).decode())
        cur = page.get("delivered_cursor") or recs[-1]["cursor"]
        ack_ok = False
        for ep in ENDPOINTS:
            ast, _ = http_json(
                ep,
                "/v1/readers/ack",
                "POST",
                {"request_id": str(uuid.uuid4()), "reader": reader, "session_epoch": epoch, "cursor": cur},
            )
            if ast == 200:
                ack_ok = True
                break
        if not ack_ok:
            epoch = None
    return seen


def run_soak(args: argparse.Namespace) -> dict[str, Any]:
    git_sha = subprocess.run(["git", "rev-parse", "--short", "HEAD"], capture_output=True, text=True).stdout.strip() or "unknown"
    build_args = ["up", "-d"] + ([] if args.no_build else ["--build"])
    try:
        compose("down", "-v", "--remove-orphans")
        compose(*build_args, timeout=600)
        wait_converged(timeout_s=240.0)

        suffix = f"{int(time.time())}{uuid.uuid4().hex[:4]}"
        domain = f"soak{suffix}"
        feed = f"{domain}.events"
        reader = f"soakr{suffix}"
        wcl(f"CREATE DOMAIN {domain}; CREATE FEED {feed}; CREATE READER {reader} FROM {feed} START AT BEGINNING;")

        writers_meta: list[tuple[str, int]] = []
        for idx in range(args.writers):
            wname = f"soakw{idx}x{suffix}"
            res = wcl(f"CREATE WRITER {wname} TO {feed}; OPEN WRITER SESSION {wname};")
            writers_meta.append((wname, res["results"][1]["data"]["session_epoch"]))

        stop = threading.Event()
        lock = threading.Lock()
        expected_keys: set[str] = set()
        batch_latencies_ms: list[float] = []
        reader_seen: set[str] = set()
        interval_counts: list[int] = []
        rss_baseline = sample_rss_mb()
        rss_peak = dict(rss_baseline)

        def writer_worker(w_idx: int, wname: str, epoch: int) -> None:
            seq = 0
            while not stop.is_set():
                keys = [f"w{w_idx}-k{seq + i:07d}" for i in range(args.batch_size)]
                seq += args.batch_size
                recs = [
                    {
                        "request_id": str(uuid.uuid4()),
                        "writer": wname,
                        "session_epoch": epoch,
                        "event_time_ns": str(time.time_ns()),
                        "key_base64": base64.b64encode(k.encode()).decode(),
                        "payload_base64": base64.b64encode(b"x" * args.payload_bytes).decode(),
                        "metadata_base64": {},
                    }
                    for k in keys
                ]
                t0 = time.monotonic()
                committed = False
                for attempt in range(20):
                    if stop.is_set():
                        break
                    ep = ENDPOINTS[(w_idx + attempt) % len(ENDPOINTS)]
                    st, body = http_json(ep, "/v1/writers/append-batch", "POST", {"records": recs}, timeout=20.0)
                    if st == 200 and len(body.get("results", [])) == len(recs):
                        committed = True
                        break
                    time.sleep(0.25)
                if committed:
                    elapsed_ms = (time.monotonic() - t0) * 1000.0
                    with lock:
                        expected_keys.update(keys)
                        batch_latencies_ms.append(elapsed_ms)

        def reader_worker() -> None:
            epoch = None
            ep_idx = 0
            while not stop.is_set():
                if epoch is None:
                    for ep in ENDPOINTS:
                        st, body = http_json(
                            ep, "/v1/readers/open", "POST",
                            {"request_id": str(uuid.uuid4()), "reader": reader, "capacity": 256},
                        )
                        if st == 200:
                            epoch = body["session_epoch"]
                            break
                    if epoch is None:
                        time.sleep(0.5)
                        continue
                ep = ENDPOINTS[ep_idx % len(ENDPOINTS)]
                st, page = http_json(
                    ep, "/v1/readers/fetch", "POST",
                    {"request_id": str(uuid.uuid4()), "reader": reader, "session_epoch": epoch, "limit": 256, "wait_ms": 200},
                )
                if st != 200:
                    ep_idx += 1
                    epoch = None
                    time.sleep(0.5)
                    continue
                recs = page.get("records", [])
                if not recs:
                    continue
                cur = page.get("delivered_cursor") or recs[-1]["cursor"]
                ast, _ = http_json(
                    ep, "/v1/readers/ack", "POST",
                    {"request_id": str(uuid.uuid4()), "reader": reader, "session_epoch": epoch, "cursor": cur},
                )
                if ast == 200:
                    with lock:
                        for rec in recs:
                            reader_seen.add(base64.b64decode(rec["key_base64"]).decode())
                else:
                    epoch = None

        threads = [threading.Thread(target=writer_worker, args=(i, wn, ep), daemon=True) for i, (wn, ep) in enumerate(writers_meta)]
        threads.append(threading.Thread(target=reader_worker, daemon=True))
        for th in threads:
            th.start()

        start_t = time.monotonic()
        end_t = start_t + args.duration
        next_chaos = start_t + args.chaos_interval if args.chaos_interval > 0 else float("inf")
        chaos_cycle = ["restart_follower", "restart_owner", "partition_heal"]
        chaos_idx = 0
        chaos_events: list[dict[str, Any]] = []
        last_acked = 0

        while time.monotonic() < end_t:
            time.sleep(min(5.0, max(0.2, end_t - time.monotonic())))
            with lock:
                cur_acked = len(expected_keys)
            interval_counts.append(cur_acked - last_acked)
            last_acked = cur_acked
            for k, v in sample_rss_mb().items():
                rss_peak[k] = max(rss_peak.get(k, 0.0), v)
                rss_baseline.setdefault(k, v)
            now = time.monotonic()
            if now >= next_chaos and (end_t - now) > 15.0:
                action = chaos_cycle[chaos_idx % len(chaos_cycle)]
                chaos_idx += 1
                try:
                    target, rec_s = inject_chaos_fault(action, feed)
                    chaos_events.append({
                        "elapsed_s": round(now - start_t, 2),
                        "action": action,
                        "target": target,
                        "recovery_s": round(rec_s, 2),
                        "status": "recovered",
                    })
                except Exception as exc:
                    chaos_events.append({
                        "elapsed_s": round(now - start_t, 2),
                        "action": action,
                        "target": "unknown",
                        "recovery_s": 0.0,
                        "status": f"failed: {exc}",
                    })
                next_chaos = time.monotonic() + args.chaos_interval

        stop.set()
        for th in threads:
            th.join(timeout=30.0)
        elapsed_total = time.monotonic() - start_t
        wait_converged(timeout_s=180.0)

        verified = fetch_all_temp(feed)
        missing = len(expected_keys - verified)
        final_reader_seen = drain_durable_reader(reader, reader_seen)
        reader_missing = len(expected_keys - final_reader_seen)

        lat_sorted = sorted(batch_latencies_ms) or [0.0]
        p50 = statistics.median(lat_sorted)
        p95 = lat_sorted[min(len(lat_sorted) - 1, int(len(lat_sorted) * 0.95))]
        half = max(1, len(interval_counts) // 2)
        first_avg = sum(interval_counts[:half]) / half if interval_counts else 1.0
        last_avg = sum(interval_counts[half:]) / max(1, len(interval_counts) - half) if interval_counts else 1.0
        tail_ratio = (last_avg / first_avg) if first_avg > 0 else 1.0
        peak_rss = max(rss_peak.values()) if rss_peak else 0.0
        max_growth = max((rss_peak[k] - rss_baseline.get(k, rss_peak[k])) for k in rss_peak) if rss_peak else 0.0

        return {
            "timestamp_utc": datetime.datetime.now(datetime.timezone.utc).isoformat(),
            "git_sha": git_sha,
            "project": PROJECT,
            "target_duration_s": args.duration,
            "duration_s": round(elapsed_total, 2),
            "writers": args.writers,
            "batch_size": args.batch_size,
            "chaos_interval_s": args.chaos_interval,
            "acked_writes": len(expected_keys),
            "avg_write_rps": round(len(expected_keys) / max(0.001, elapsed_total), 2),
            "write_p50_ms": round(p50, 2),
            "write_p95_ms": round(p95, 2),
            "verified_keys": len(verified),
            "missing_keys": missing,
            "reader_verified_keys": len(final_reader_seen),
            "reader_missing_keys": reader_missing,
            "chaos_injected": len(chaos_events),
            "chaos_recovered": sum(1 for e in chaos_events if e["status"] == "recovered"),
            "chaos_failures": sum(1 for e in chaos_events if e["status"] != "recovered"),
            "chaos_events": chaos_events,
            "tail_throughput_ratio": round(tail_ratio, 3),
            "peak_rss_mb": round(peak_rss, 2),
            "max_rss_growth_mb": round(max_growth, 2),
        }
    finally:
        if not args.keep_up:
            subprocess.run(["docker", "compose", "-f", COMPOSE, "down", "-v", "--remove-orphans"], env=_compose_env(), capture_output=True)


def main() -> int:
    ap = argparse.ArgumentParser(description="Gated Whitewater soak + chaos verification harness")
    ap.add_argument("--duration", type=float, default=120.0)
    ap.add_argument("--chaos-interval", type=float, default=40.0)
    ap.add_argument("--writers", type=int, default=4)
    ap.add_argument("--batch-size", type=int, default=64)
    ap.add_argument("--payload-bytes", type=int, default=256)
    ap.add_argument("--no-build", action="store_true")
    ap.add_argument("--keep-up", action="store_true")
    ap.add_argument("--report-json", type=Path, default=None)
    ap.add_argument("--report-md", type=Path, default=None)
    args = ap.parse_args()

    summary = run_soak(args)
    passed, failures = evaluate_gate(summary)
    summary["passed"] = passed
    summary["failures"] = failures

    md = render_markdown_report(summary, passed, failures)
    if args.report_json:
        args.report_json.parent.mkdir(parents=True, exist_ok=True)
        args.report_json.write_text(json.dumps(summary, indent=2) + "\n", encoding="utf-8")
    if args.report_md:
        args.report_md.parent.mkdir(parents=True, exist_ok=True)
        args.report_md.write_text(md, encoding="utf-8")
    print(md)
    return 0 if passed else 1


if __name__ == "__main__":
    raise SystemExit(main())
