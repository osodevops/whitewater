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
OLD_REF = os.environ.get("WHITEWATER_OLD_REF", "").strip()
REQUIRE_DISTINCT_OLD = os.environ.get("WHITEWATER_REQUIRE_DISTINCT_OLD", "0") == "1"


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


def image_id(ref: str) -> str | None:
    proc = subprocess.run(
        ["docker", "image", "inspect", "--format", "{{.Id}}", ref],
        capture_output=True,
        text=True,
    )
    return proc.stdout.strip() if proc.returncode == 0 else None


def build_image_from_git_ref(git_ref: str, tag: str) -> None:
    import shutil, tempfile
    if subprocess.run(["git", "cat-file", "-e", f"{git_ref}^{{commit}}"], capture_output=True).returncode != 0:
        subprocess.run(["git", "fetch", "--no-tags", "origin", git_ref], capture_output=True)
        if subprocess.run(["git", "cat-file", "-e", f"{git_ref}^{{commit}}"], capture_output=True).returncode != 0:
            subprocess.run(["git", "fetch", "--unshallow"], capture_output=True)
    tmp = tempfile.mkdtemp(prefix="ww-old-ref-")
    try:
        arch = subprocess.run(["git", "archive", git_ref], capture_output=True, check=True)
        tar_proc = subprocess.run(["tar", "-x", "-C", tmp], input=arch.stdout, capture_output=True)
        if tar_proc.returncode != 0:
            raise AssertionError(f"git archive extract failed for {git_ref}: {tar_proc.stderr.decode(errors='replace')}")
        print(f"Building N-1 image {tag} from git ref {git_ref} ...")
        subprocess.run(["docker", "build", "-t", tag, tmp], check=True)
    finally:
        shutil.rmtree(tmp, ignore_errors=True)


def ensure_images():
    new_id = image_id(NEW_IMAGE)
    if new_id is None:
        subprocess.run(["docker", "build", "-t", NEW_IMAGE, "."], check=True)
        new_id = image_id(NEW_IMAGE)

    old_id = image_id(OLD_IMAGE)
    if old_id is None and "/" in OLD_IMAGE:
        print(f"Pulling N-1 release image {OLD_IMAGE} ...")
        pull = subprocess.run(["docker", "pull", OLD_IMAGE], capture_output=True, text=True)
        if pull.returncode == 0:
            old_id = image_id(OLD_IMAGE)
        else:
            print(f"Registry pull for {OLD_IMAGE} unavailable ({pull.stderr.strip()[:200]})")

    if (old_id is None or (REQUIRE_DISTINCT_OLD and old_id == new_id)) and OLD_REF:
        build_image_from_git_ref(OLD_REF, OLD_IMAGE)
        old_id = image_id(OLD_IMAGE)

    if old_id is None:
        if REQUIRE_DISTINCT_OLD:
            raise AssertionError(
                f"WHITEWATER_REQUIRE_DISTINCT_OLD=1 but N-1 image {OLD_IMAGE!r} could not be pulled or built from WHITEWATER_OLD_REF={OLD_REF!r}"
            )
        subprocess.run(["docker", "tag", NEW_IMAGE, OLD_IMAGE], check=True)
        old_id = image_id(OLD_IMAGE)

    if REQUIRE_DISTINCT_OLD and old_id == new_id:
        raise AssertionError(
            f"WHITEWATER_REQUIRE_DISTINCT_OLD=1 violated: OLD_IMAGE ({OLD_IMAGE}) and NEW_IMAGE ({NEW_IMAGE}) resolve to identical ID {new_id}"
        )
    print(f"Mixed-version upgrade images: OLD={OLD_IMAGE} ({old_id[:19]}) -> NEW={NEW_IMAGE} ({new_id[:19]})")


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
        enc_feed = f"{domain}.secret"
        writer = f"mvw{suffix}"
        enc_writer = f"mvew{suffix}"
        reader = f"mvr{suffix}"
        setup = wcl(
            f"CREATE DOMAIN {domain}; CREATE FEED {feed}; CREATE FEED {enc_feed} ENCRYPTED; "
            f"CREATE WRITER {writer} TO {feed}; OPEN WRITER SESSION {writer}; "
            f"CREATE WRITER {enc_writer} TO {enc_feed}; OPEN WRITER SESSION {enc_writer}; "
            f"CREATE READER {reader} FROM {feed} START AT BEGINNING;"
        )
        epoch = setup["results"][4]["data"]["session_epoch"]
        enc_epoch = setup["results"][6]["data"]["session_epoch"]
        compat0 = wcl("SHOW COMPATIBILITY;")
        assert compat0["authority"] == "control_plane", compat0

        expected = append_batch(writer, epoch, 0, 20)
        enc_expected = append_batch(enc_writer, enc_epoch, 1000, 5)

        def post_any(path, body, deadline_s=90):
            end = time.monotonic() + deadline_s
            last = None
            while time.monotonic() < end:
                for ep in ENDPOINTS:
                    st, b = _req(ep, path, "POST", body)
                    if st == 200:
                        return b
                    if st in (400, 404, 409):
                        raise AssertionError(f"{path} refused ({st}): {b}")
                    last = (st, b)
                time.sleep(1)
            raise AssertionError(f"{path} timed out: {last}")

        open_body = post_any("/v1/readers/open", {"request_id": str(uuid.uuid4()), "reader": reader, "capacity": 10})
        r_epoch = open_body["session_epoch"]
        f_body = post_any("/v1/readers/fetch", {
            "request_id": str(uuid.uuid4()), "reader": reader, "session_epoch": r_epoch, "limit": 10, "wait_ms": 0
        })
        assert len(f_body.get("records", [])) == 10, f_body
        pre_reader_keys = {base64.b64decode(r["key_base64"]).decode() for r in f_body["records"]}
        ack_cursor = f_body.get("delivered_cursor") or f_body["records"][-1]["cursor"]
        post_any("/v1/readers/ack", {
            "request_id": str(uuid.uuid4()), "reader": reader, "session_epoch": r_epoch, "cursor": ack_cursor
        })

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
        enc_observed = fetch_all(enc_feed)
        enc_missing = enc_expected - enc_observed
        assert not enc_missing, f"missing encrypted Feed keys after rolling upgrade: {sorted(enc_missing)[:10]}"
        # Verify durable FeedReader resumed cleanly after N-1 -> N rolling upgrade (migrated frontier!)
        reopen_body = post_any("/v1/readers/open", {"request_id": str(uuid.uuid4()), "reader": reader, "capacity": 100})
        post_epoch = reopen_body["session_epoch"]
        post_reader_keys = set()
        for _ in range(10):
            pf_body = post_any("/v1/readers/fetch", {
                "request_id": str(uuid.uuid4()), "reader": reader, "session_epoch": post_epoch, "limit": 100, "wait_ms": 0
            })
            recs = pf_body.get("records", [])
            if not recs:
                break
            for rec in recs:
                post_reader_keys.add(base64.b64decode(rec["key_base64"]).decode())
            cur = pf_body.get("delivered_cursor") or recs[-1]["cursor"]
            post_any("/v1/readers/ack", {
                "request_id": str(uuid.uuid4()), "reader": reader, "session_epoch": post_epoch, "cursor": cur
            })
        assert (pre_reader_keys | post_reader_keys) == expected, (
            f"durable Reader missed keys across N-1 -> N upgrade: {sorted(expected - (pre_reader_keys | post_reader_keys))[:10]}"
        )
        assert not (pre_reader_keys & post_reader_keys), (
            f"durable Reader re-delivered already-acked keys after N-1 -> N upgrade: {sorted(pre_reader_keys & post_reader_keys)[:10]}"
        )
        print(f"PASS: rolling N-1 -> N mixed-version upgrade preserved {len(expected)} plain + {len(enc_expected)} encrypted records and migrated durable Reader frontier.")
    finally:
        subprocess.run(
            ["docker", "compose", "-f", COMPOSE, "down", "-v", "--remove-orphans"],
            env=env,
            capture_output=True,
        )


if __name__ == "__main__":
    main()
