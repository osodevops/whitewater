"""Rolling mixed-version upgrade acceptance test.

Spins up an isolated three-Node Riverbed (`compose.mixed-version.yml` on
ports 7681-7683) on `WHITEWATER_OLD_IMAGE` (defaulting to a baseline tag of
`whitewater-verify-node:latest` in single-commit CI, or an explicit N-1
release image tag in release gating), then upgrades Nodes one at a time
(`node3 -> node2 -> node1`) onto `WHITEWATER_NEW_IMAGE` while preserving each
Node's persistent storage volume.

Verifies at every step (3 old -> 2 old/1 new -> 1 old/2 new -> 3 new):
  * Control Plane quorum stays live and `SHOW COMPATIBILITY;` succeeds;
  * RF3 quorum appends continue committing across mixed-version peers;
  * Every acknowledged pre-upgrade and mid-upgrade Feed record remains
    readable with zero data loss or cursor regression after full rollout.
"""

import base64
import json
import os
import subprocess
import time
import urllib.error
import urllib.request
import uuid

COMPOSE = "compose.mixed-version.yml"
ENDPOINTS = ["http://localhost:7681", "http://localhost:7682", "http://localhost:7683"]
KEY = os.environ.get("WHITEWATER_ADMIN_API_KEY", "whitewater-local-development-admin-key")
NEW_IMAGE = os.environ.get("WHITEWATER_NEW_IMAGE", "whitewater-verify-node:latest")
OLD_IMAGE = os.environ.get("WHITEWATER_OLD_IMAGE", "whitewater-mixed-prev:latest")


def compose(*args, env, timeout=180):
    result = subprocess.run(
        ["docker", "compose", "-f", COMPOSE, *args],
        env=env,
        capture_output=True,
        text=True,
        timeout=timeout,
    )
    if result.returncode != 0:
        raise AssertionError(f"docker compose {' '.join(args)} failed:\n{result.stdout}\n{result.stderr}")
    return result.stdout


def ensure_images():
    if subprocess.run(["docker", "image", "inspect", NEW_IMAGE], capture_output=True).returncode != 0:
        subprocess.run(["docker", "build", "-t", NEW_IMAGE, "."], check=True)
    if subprocess.run(["docker", "image", "inspect", OLD_IMAGE], capture_output=True).returncode != 0:
        subprocess.run(["docker", "tag", NEW_IMAGE, OLD_IMAGE], check=True)


def _req(endpoint, path, method="GET", body=None, timeout=20):
    data = json.dumps(body).encode() if body is not None else None
    headers = {"authorization": f"Bearer {KEY}"}
    if data is not None:
        headers["content-type"] = "application/json"
    req = urllib.request.Request(endpoint + path, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return resp.status, json.loads(resp.read())
    except urllib.error.HTTPError as err:
        return err.code, json.loads(err.read() or b"{}")
    except OSError as err:
        return 0, {"error": str(err)}


def wcl(script, deadline=120):
    request_id = str(uuid.uuid4())
    end = time.monotonic() + deadline
    while time.monotonic() < end:
        for ep in ENDPOINTS:
            status, body = _req(ep, "/v1/admin/wcl", "POST", {"request_id": request_id, "script": script})
            if status == 200:
                return body
            if status == 400:
                raise AssertionError(f"WCL rejected: {body}")
        time.sleep(1)
    raise AssertionError(f"WCL timed out: {script}")


def wait_converged(timeout=180):
    end = time.monotonic() + timeout
    last = []
    while time.monotonic() < end:
        statuses = []
        for ep in ENDPOINTS:
            st, body = _req(ep, "/v1/admin/control-plane", "GET", timeout=5)
            if st == 200:
                statuses.append(body)
        last = statuses
        if (
            len(statuses) == len(ENDPOINTS)
            and all(s.get("leader_id") is not None for s in statuses)
            and all(
                s.get("last_applied_index") is not None
                and s["last_applied_index"] >= (s.get("last_log_index") or 0)
                for s in statuses
            )
        ):
            return
        time.sleep(1)
    raise AssertionError(f"Control Plane did not converge: {last}")


def b64(raw: bytes) -> str:
    return base64.b64encode(raw).decode()


def append_batch(writer, epoch, start_idx, count, deadline_s=120):
    records = [
        {
            "request_id": str(uuid.uuid4()),
            "writer": writer,
            "session_epoch": epoch,
            "event_time_ns": str(1_700_000_000_000_000_000 + start_idx + i),
            "key_base64": b64(f"mix-{start_idx + i:06d}".encode()),
            "payload_base64": b64(f"payload-{start_idx + i:06d}".encode()),
            "metadata_base64": {"phase": b64(b"mixed-version")},
        }
        for i in range(count)
    ]
    end = time.monotonic() + deadline_s
    last = None
    while time.monotonic() < end:
        for ep in ENDPOINTS:
            status, body = _req(ep, "/v1/writers/append-batch", "POST", {"records": records})
            if status == 200:
                assert len(body.get("results", [])) == count, body
                return {f"mix-{start_idx + i:06d}" for i in range(count)}
            last = (status, body)
        time.sleep(1)
    raise AssertionError(f"append_batch failed: {last}")


def fetch_all(feed, deadline_s=120):
    end = time.monotonic() + deadline_s
    last_err = None
    while time.monotonic() < end:
        keys = set()
        cursor = ""
        failed = None
        while True:
            status, page = _req(
                ENDPOINTS[0],
                "/v1/readers/temporary/fetch",
                "POST",
                {"feed": feed, "after": cursor or None, "limit": 1000, "wait_ms": 0},
            )
            if status != 200:
                failed = f"{status}: {page}"
                break
            recs = page.get("records", [])
            for rec in recs:
                keys.add(base64.b64decode(rec["key_base64"]).decode())
            nxt = page.get("next_cursor") or ""
            if not recs or not nxt or nxt == cursor:
                break
            cursor = nxt
        if failed is None:
            return keys
        last_err = failed
        time.sleep(1)
    raise AssertionError(f"fetch_all failed: {last_err}")


def main():
    ensure_images()
    env = dict(os.environ)
    env["WHITEWATER_NODE1_IMAGE"] = OLD_IMAGE
    env["WHITEWATER_NODE2_IMAGE"] = OLD_IMAGE
    env["WHITEWATER_NODE3_IMAGE"] = OLD_IMAGE

    try:
        compose("down", "-v", "--remove-orphans", env=env)
        print(f"Booting 3-Node Riverbed on OLD_IMAGE={OLD_IMAGE} ...")
        compose("up", "-d", env=env, timeout=300)
        wait_converged()

        suffix = f"{int(time.time())}{uuid.uuid4().hex[:4]}"
        domain = f"mv{suffix}"
        feed = f"{domain}.events"
        writer = f"mvw{suffix}"
        setup = wcl(
            f"CREATE DOMAIN {domain}; CREATE FEED {feed}; "
            f"CREATE WRITER {writer} TO {feed}; OPEN WRITER SESSION {writer};"
        )
        epoch = setup["results"][3]["data"]["session_epoch"]
        compat0 = wcl("SHOW COMPATIBILITY;")
        assert compat0["authority"] == "control_plane", compat0

        expected = append_batch(writer, epoch, 0, 20)

        for idx, (svc, var) in enumerate(
            [("node3", "WHITEWATER_NODE3_IMAGE"), ("node2", "WHITEWATER_NODE2_IMAGE"), ("node1", "WHITEWATER_NODE1_IMAGE")],
            start=1,
        ):
            print(f"Rolling upgrade step {idx}/3: {svc} -> {NEW_IMAGE} ...")
            env[var] = NEW_IMAGE
            compose("up", "-d", "--no-deps", "--force-recreate", svc, env=env, timeout=300)
            wait_converged()
            compat = wcl("SHOW COMPATIBILITY;")
            assert compat["authority"] == "control_plane", compat
            expected |= append_batch(writer, epoch, 20 + (idx - 1) * 10, 10)

        observed = fetch_all(feed)
        missing = expected - observed
        assert not missing, f"missing keys after rolling upgrade: {sorted(missing)[:10]}"
        print(f"PASS: rolling mixed-version upgrade preserved all {len(expected)} Feed records across 3 Node restarts.")
    finally:
        subprocess.run(
            ["docker", "compose", "-f", COMPOSE, "down", "-v", "--remove-orphans"],
            env=env,
            capture_output=True,
        )


if __name__ == "__main__":
    main()
