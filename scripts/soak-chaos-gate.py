#!/usr/bin/env python3
"""Gated soak + chaos verification harness for a disposable 3-Node RF3 Riverbed.

Drives concurrent batched RF3 appends, durable RF3 FeedReader progress commits,
and full-history temporary read verification while periodically injecting real
Docker faults (follower restart, active range owner restart, and
alias-preserving network partition/heal). Uses compact per-writer bitsets
(`KeyBitset`) and bounded reservoir latency sampling so multi-hour runs stay
under a few MiB of harness memory, enforces hard durability, convergence,
throughput-tail, and memory-bound invariants, and writes machine-readable JSON
+ Markdown verification artifacts.
"""
from __future__ import annotations

import argparse
import base64
import dataclasses
import datetime
import json
import os
import random
import shutil
import signal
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
SOAK_RUST_LOG = os.environ.get("SOAK_RUST_LOG", "whitewater=warn,tower_http=warn")


class KeyBitset:
    """Compact exact key-membership tracker for `w{writer}-k{seq}` soak keys.

    Stores 1 bit per sequence index per writer (~1.25 MiB per 10M keys) rather
    than materializing millions of Python `str` objects in a `set`.
    """

    def __init__(self, writers: int) -> None:
        if writers <= 0:
            raise ValueError("writers must be positive")
        self._bits: list[bytearray] = [bytearray() for _ in range(writers)]
        self._count: int = 0

    @property
    def writers(self) -> int:
        return len(self._bits)

    def _ensure_capacity(self, w_idx: int, bit_index: int) -> bytearray:
        buf = self._bits[w_idx]
        needed = (bit_index >> 3) + 1
        if len(buf) < needed:
            # Grow geometrically to avoid O(n^2) reallocations.
            new_len = max(needed, len(buf) * 2, 1024)
            buf.extend(b"\x00" * (new_len - len(buf)))
        return buf

    def mark_bit(self, w_idx: int, seq: int) -> bool:
        if not (0 <= w_idx < len(self._bits)) or seq < 0:
            return False
        buf = self._ensure_capacity(w_idx, seq)
        byte_i = seq >> 3
        mask = 1 << (seq & 7)
        if buf[byte_i] & mask:
            return False
        buf[byte_i] |= mask
        self._count += 1
        return True

    def mark_range(self, w_idx: int, start_seq: int, count: int) -> int:
        if count <= 0 or not (0 <= w_idx < len(self._bits)) or start_seq < 0:
            return 0
        self._ensure_capacity(w_idx, start_seq + count - 1)
        added = 0
        buf = self._bits[w_idx]
        for seq in range(start_seq, start_seq + count):
            byte_i = seq >> 3
            mask = 1 << (seq & 7)
            if not (buf[byte_i] & mask):
                buf[byte_i] |= mask
                added += 1
        self._count += added
        return added

    @staticmethod
    def parse_key(key: str) -> tuple[int, int] | None:
        if not key.startswith("w"):
            return None
        sep = key.find("-k")
        if sep <= 1:
            return None
        try:
            return int(key[1:sep]), int(key[sep + 2 :])
        except ValueError:
            return None

    def mark_key(self, key: str) -> bool:
        parsed = self.parse_key(key)
        if parsed is None:
            return False
        return self.mark_bit(parsed[0], parsed[1])

    def count(self) -> int:
        return self._count

    def clone(self) -> "KeyBitset":
        copy = KeyBitset(len(self._bits))
        copy._bits = [bytearray(b) for b in self._bits]
        copy._count = self._count
        return copy

    def missing_from(self, observed: "KeyBitset") -> int:
        """Exact number of keys marked in `self` that are absent from `observed`."""
        missing = 0
        for w_idx, exp in enumerate(self._bits):
            obs = observed._bits[w_idx] if w_idx < len(observed._bits) else b""
            exp_len = len(exp)
            obs_len = len(obs)
            common = min(exp_len, obs_len)
            if common:
                e_int = int.from_bytes(exp[:common], "little")
                o_int = int.from_bytes(obs[:common], "little")
                missing += (e_int & ~o_int).bit_count()
            if exp_len > common:
                missing += int.from_bytes(exp[common:], "little").bit_count()
        return missing


class LatencyReservoir:
    """Bounded reservoir sampler (Algorithm R) for p50/p95 batch latencies."""

    def __init__(self, max_samples: int = 20_000, seed: int = 0x50A4) -> None:
        self._max = max(1, max_samples)
        self._rng = random.Random(seed)
        self._samples: list[float] = []
        self._seen: int = 0

    def add(self, value_ms: float) -> None:
        self._seen += 1
        if len(self._samples) < self._max:
            self._samples.append(value_ms)
        else:
            idx = self._rng.randint(0, self._seen - 1)
            if idx < self._max:
                self._samples[idx] = value_ms

    @property
    def sample_count(self) -> int:
        return len(self._samples)

    @property
    def total_seen(self) -> int:
        return self._seen

    def percentiles(self) -> tuple[float, float]:
        if not self._samples:
            return 0.0, 0.0
        ordered = sorted(self._samples)
        p50 = statistics.median(ordered)
        p95 = ordered[min(len(ordered) - 1, int(len(ordered) * 0.95))]
        return float(p50), float(p95)


@dataclasses.dataclass
class GateThresholds:
    max_data_loss: int = 0
    min_tail_throughput_ratio: float = 0.25
    max_rss_growth_mb: float = 512.0
    max_unrecovered_chaos: int = 0


def evaluate_gate(summary: dict[str, Any], thresholds: GateThresholds | None = None) -> tuple[bool, list[str]]:
    t = thresholds or GateThresholds()
    failures: list[str] = []
    if summary.get("interrupted"):
        failures.append("soak run was interrupted by signal before completing target duration")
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
    target_rps = summary.get("target_rps", 0)
    pace_note = f", target pace `{target_rps}` rec/s" if target_rps else ", unthrottled"
    lines = [
        f"# Whitewater Soak & Chaos Verification Report ({status})",
        "",
        f"- **Timestamp (UTC):** `{summary['timestamp_utc']}`",
        f"- **Git SHA:** `{summary.get('git_sha', 'unknown')}`",
        f"- **Duration:** `{summary['duration_s']:.1f}s` (target `{summary['target_duration_s']}s`)",
        f"- **Topology:** 3-Node RF3 OpenRaft Control Plane (`{summary['project']}`)",
        f"- **Workload:** `{summary['writers']}` concurrent writers (batch `{summary['batch_size']}`{pace_note}), "
        f"durable RF3 `FeedReader` + full-scan verifier, chaos interval `{summary['chaos_interval_s']}s`",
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
    env["RUST_LOG"] = SOAK_RUST_LOG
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


def disk_free_gib(path: str = "/") -> float:
    try:
        return shutil.disk_usage(path).free / (1024.0 ** 3)
    except OSError:
        return -1.0


def log(msg: str) -> None:
    ts = datetime.datetime.now(datetime.timezone.utc).strftime("%H:%M:%S")
    print(f"[{ts} UTC] {msg}", flush=True)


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


def fetch_all_temp(feed: str, writers: int, timeout_s: float = 300.0) -> KeyBitset:
    """Resumable full-Feed scan streaming keys directly into a compact KeyBitset."""
    deadline = time.monotonic() + timeout_s
    keys = KeyBitset(writers)
    cursor = ""
    ep_idx = 0
    pages = 0
    last_err = None
    while time.monotonic() < deadline:
        ep = ENDPOINTS[ep_idx % len(ENDPOINTS)]
        st, page = http_json(
            ep,
            "/v1/readers/temporary/fetch",
            "POST",
            {"feed": feed, "after": cursor or None, "limit": 1000, "wait_ms": 0},
            timeout=30.0,
        )
        if st != 200:
            last_err = (ep, st, page)
            ep_idx += 1
            time.sleep(0.5)
            continue
        recs = page.get("records", [])
        for rec in recs:
            keys.mark_key(base64.b64decode(rec["key_base64"]).decode())
        pages += 1
        if pages % 500 == 0:
            log(f"full-scan progress: {keys.count():,} keys verified ({pages} pages)")
        nxt = page.get("next_cursor") or ""
        if not recs or not nxt or nxt == cursor:
            return keys
        cursor = nxt
    raise RuntimeError(f"fetch_all_temp timed out after {keys.count()} keys: {last_err}")


def drain_durable_reader(reader: str, already_seen: KeyBitset, timeout_s: float = 300.0) -> KeyBitset:
    seen = already_seen.clone()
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
                    {"request_id": str(uuid.uuid4()), "reader": reader, "capacity": 1000},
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
            {"request_id": str(uuid.uuid4()), "reader": reader, "session_epoch": epoch, "limit": 1000, "wait_ms": 0},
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
            seen.mark_key(base64.b64decode(rec["key_base64"]).decode())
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


def _write_reports(args: argparse.Namespace, summary: dict[str, Any], passed: bool, failures: list[str]) -> str:
    md = render_markdown_report(summary, passed, failures)
    if args.report_json:
        args.report_json.parent.mkdir(parents=True, exist_ok=True)
        args.report_json.write_text(json.dumps(summary, indent=2) + "\n", encoding="utf-8")
    if args.report_md:
        args.report_md.parent.mkdir(parents=True, exist_ok=True)
        args.report_md.write_text(md, encoding="utf-8")
    return md


def _build_summary(
    *,
    git_sha: str,
    args: argparse.Namespace,
    elapsed_total: float,
    acked_writes: int,
    p50: float,
    p95: float,
    interval_counts: list[int],
    rss_baseline: dict[str, float],
    rss_peak: dict[str, float],
    chaos_events: list[dict[str, Any]],
    verified_keys: int,
    missing_keys: int,
    reader_verified_keys: int,
    reader_missing_keys: int,
    interrupted: bool = False,
) -> dict[str, Any]:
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
        "interrupted": interrupted,
        "writers": args.writers,
        "batch_size": args.batch_size,
        "target_rps": args.target_rps,
        "chaos_interval_s": args.chaos_interval,
        "acked_writes": acked_writes,
        "avg_write_rps": round(acked_writes / max(0.001, elapsed_total), 2),
        "write_p50_ms": round(p50, 2),
        "write_p95_ms": round(p95, 2),
        "verified_keys": verified_keys,
        "missing_keys": missing_keys,
        "reader_verified_keys": reader_verified_keys,
        "reader_missing_keys": reader_missing_keys,
        "chaos_injected": len(chaos_events),
        "chaos_recovered": sum(1 for e in chaos_events if e["status"] == "recovered"),
        "chaos_failures": sum(1 for e in chaos_events if e["status"] != "recovered"),
        "chaos_events": chaos_events,
        "tail_throughput_ratio": round(tail_ratio, 3),
        "peak_rss_mb": round(peak_rss, 2),
        "max_rss_growth_mb": round(max_growth, 2),
    }


def run_soak(args: argparse.Namespace) -> dict[str, Any]:
    git_sha = subprocess.run(["git", "rev-parse", "--short", "HEAD"], capture_output=True, text=True).stdout.strip() or "unknown"
    build_args = ["up", "-d"] + ([] if args.no_build else ["--build"])
    interrupted = threading.Event()

    def _on_signal(signum: int, _frame: Any) -> None:
        log(f"received signal {signum}; draining cleanly to flush soak report...")
        interrupted.set()

    signal.signal(signal.SIGTERM, _on_signal)
    signal.signal(signal.SIGINT, _on_signal)

    try:
        log(f"starting 3-Node RF3 soak cluster ({PROJECT}, disk_free={disk_free_gib():.1f} GiB)...")
        compose("down", "-v", "--remove-orphans")
        compose(*build_args, timeout=900)
        if args.prune_build_cache and not args.no_build:
            subprocess.run(["docker", "builder", "prune", "--all", "--force"], capture_output=True, check=False)
            log(f"pruned Docker build cache (disk_free={disk_free_gib():.1f} GiB)")
        wait_converged(timeout_s=240.0)
        log("3-Node RF3 Control Plane converged; initializing soak feed, writers, and durable reader")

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
        expected_keys = KeyBitset(args.writers)
        reader_seen = KeyBitset(args.writers)
        latencies = LatencyReservoir(max_samples=20_000)
        interval_counts: list[int] = []
        rss_baseline = sample_rss_mb()
        rss_peak = dict(rss_baseline)
        payload_b64 = base64.b64encode(b"x" * args.payload_bytes).decode()
        per_writer_batch_interval = (
            (args.batch_size * args.writers) / float(args.target_rps)
            if args.target_rps and args.target_rps > 0
            else 0.0
        )

        def writer_worker(w_idx: int, wname: str, epoch: int) -> None:
            seq = 0
            next_due = time.monotonic() + (per_writer_batch_interval * w_idx / max(1, args.writers))
            while not stop.is_set():
                if per_writer_batch_interval > 0.0:
                    delay = next_due - time.monotonic()
                    if delay > 0.0 and stop.wait(delay):
                        break
                    next_due = max(time.monotonic(), next_due) + per_writer_batch_interval
                batch_start = seq
                keys = [f"w{w_idx}-k{batch_start + i:07d}" for i in range(args.batch_size)]
                seq += args.batch_size
                recs = [
                    {
                        "request_id": str(uuid.uuid4()),
                        "writer": wname,
                        "session_epoch": epoch,
                        "event_time_ns": str(time.time_ns()),
                        "key_base64": base64.b64encode(k.encode()).decode(),
                        "payload_base64": payload_b64,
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
                        expected_keys.mark_range(w_idx, batch_start, args.batch_size)
                        latencies.add(elapsed_ms)

        def reader_worker() -> None:
            epoch = None
            ep_idx = 0
            while not stop.is_set():
                if epoch is None:
                    for ep in ENDPOINTS:
                        st, body = http_json(
                            ep, "/v1/readers/open", "POST",
                            {"request_id": str(uuid.uuid4()), "reader": reader, "capacity": 1000},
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
                    {"request_id": str(uuid.uuid4()), "reader": reader, "session_epoch": epoch, "limit": 1000, "wait_ms": 200},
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
                            reader_seen.mark_key(base64.b64decode(rec["key_base64"]).decode())
                else:
                    epoch = None

        threads = [threading.Thread(target=writer_worker, args=(i, wn, ep), daemon=True) for i, (wn, ep) in enumerate(writers_meta)]
        threads.append(threading.Thread(target=reader_worker, daemon=True))
        for th in threads:
            th.start()

        start_t = time.monotonic()
        end_t = start_t + args.duration
        next_chaos = start_t + args.chaos_interval if args.chaos_interval > 0 else float("inf")
        next_progress = start_t + min(args.progress_interval, max(5.0, args.duration / 4.0))
        next_checkpoint = start_t + 300.0
        chaos_cycle = ["restart_follower", "restart_owner", "partition_heal"]
        chaos_idx = 0
        chaos_events: list[dict[str, Any]] = []
        last_acked = 0

        log(
            f"soak started: duration={args.duration:.0f}s writers={args.writers} "
            f"batch={args.batch_size} target_rps={args.target_rps or 'unthrottled'} "
            f"chaos_interval={args.chaos_interval:.0f}s"
        )

        while time.monotonic() < end_t and not interrupted.is_set():
            time.sleep(min(5.0, max(0.2, end_t - time.monotonic())))
            with lock:
                cur_acked = expected_keys.count()
                cur_reader = reader_seen.count()
            interval_counts.append(cur_acked - last_acked)
            last_acked = cur_acked
            for k, v in sample_rss_mb().items():
                rss_peak[k] = max(rss_peak.get(k, 0.0), v)
                rss_baseline.setdefault(k, v)
            now = time.monotonic()
            if now >= next_progress:
                elapsed = max(0.001, now - start_t)
                peak_mb = max(rss_peak.values()) if rss_peak else 0.0
                recovered = sum(1 for e in chaos_events if e["status"] == "recovered")
                log(
                    f"progress +{elapsed:.0f}s/{args.duration:.0f}s | acked={cur_acked:,} "
                    f"({cur_acked / elapsed:,.1f} rec/s) | reader_seen={cur_reader:,} | "
                    f"chaos={recovered}/{len(chaos_events)} | peak_rss={peak_mb:.1f}MiB | "
                    f"disk_free={disk_free_gib():.1f}GiB"
                )
                next_progress = now + args.progress_interval
            if now >= next_checkpoint and (args.report_json or args.report_md):
                with lock:
                    snap_acked = expected_keys.count()
                    snap_reader = reader_seen.count()
                    snap_p50, snap_p95 = latencies.percentiles()
                partial = _build_summary(
                    git_sha=git_sha,
                    args=args,
                    elapsed_total=now - start_t,
                    acked_writes=snap_acked,
                    p50=snap_p50,
                    p95=snap_p95,
                    interval_counts=list(interval_counts),
                    rss_baseline=rss_baseline,
                    rss_peak=rss_peak,
                    chaos_events=list(chaos_events),
                    verified_keys=0,
                    missing_keys=0,
                    reader_verified_keys=snap_reader,
                    reader_missing_keys=0,
                    interrupted=False,
                )
                _write_reports(args, partial, True, [])
                next_checkpoint = now + 300.0
            if now >= next_chaos and (end_t - now) > 15.0 and not interrupted.is_set():
                action = chaos_cycle[chaos_idx % len(chaos_cycle)]
                chaos_idx += 1
                log(f"chaos #{chaos_idx} injecting {action} at +{now - start_t:.1f}s...")
                try:
                    target, rec_s = inject_chaos_fault(action, feed)
                    chaos_events.append({
                        "elapsed_s": round(now - start_t, 2),
                        "action": action,
                        "target": target,
                        "recovery_s": round(rec_s, 2),
                        "status": "recovered",
                    })
                    log(f"chaos #{chaos_idx} {action} ({target}) recovered in {rec_s:.2f}s")
                except Exception as exc:
                    chaos_events.append({
                        "elapsed_s": round(now - start_t, 2),
                        "action": action,
                        "target": "unknown",
                        "recovery_s": 0.0,
                        "status": f"failed: {exc}",
                    })
                    log(f"chaos #{chaos_idx} {action} FAILED: {exc}")
                next_chaos = time.monotonic() + args.chaos_interval

        stop.set()
        for th in threads:
            th.join(timeout=30.0)
        elapsed_total = time.monotonic() - start_t
        acked_total = expected_keys.count()
        log(f"writers stopped after {elapsed_total:.1f}s ({acked_total:,} acked writes); converging and verifying...")
        wait_converged(timeout_s=180.0)

        scan_timeout = max(300.0, acked_total / 1500.0)
        verified = fetch_all_temp(feed, args.writers, timeout_s=scan_timeout)
        missing = expected_keys.missing_from(verified)
        log(f"temporary full-scan complete: {verified.count():,} verified, {missing} missing")

        final_reader_seen = drain_durable_reader(reader, reader_seen, timeout_s=scan_timeout)
        reader_missing = expected_keys.missing_from(final_reader_seen)
        log(f"durable FeedReader drain complete: {final_reader_seen.count():,} verified, {reader_missing} missing")

        final_p50, final_p95 = latencies.percentiles()
        return _build_summary(
            git_sha=git_sha,
            args=args,
            elapsed_total=elapsed_total,
            acked_writes=acked_total,
            p50=final_p50,
            p95=final_p95,
            interval_counts=interval_counts,
            rss_baseline=rss_baseline,
            rss_peak=rss_peak,
            chaos_events=chaos_events,
            verified_keys=verified.count(),
            missing_keys=missing,
            reader_verified_keys=final_reader_seen.count(),
            reader_missing_keys=reader_missing,
            interrupted=interrupted.is_set(),
        )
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
    ap.add_argument("--target-rps", type=float, default=0.0, help="Target total records/sec across all writers (0 = unthrottled)")
    ap.add_argument("--progress-interval", type=float, default=60.0, help="Seconds between live progress lines")
    ap.add_argument("--no-build", action="store_true")
    ap.add_argument("--prune-build-cache", action="store_true", help="Run `docker builder prune -af` after building the image")
    ap.add_argument("--keep-up", action="store_true")
    ap.add_argument("--report-json", type=Path, default=None)
    ap.add_argument("--report-md", type=Path, default=None)
    args = ap.parse_args()

    summary = run_soak(args)
    passed, failures = evaluate_gate(summary)
    summary["passed"] = passed
    summary["failures"] = failures

    md = _write_reports(args, summary, passed, failures)
    print(md, flush=True)
    return 0 if passed else 1


if __name__ == "__main__":
    raise SystemExit(main())
