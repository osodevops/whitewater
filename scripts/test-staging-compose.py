"""Live Docker acceptance test for the formalized staging Riverbed (`compose.staging.yml`).

Verifies:
  1. `compose.staging.yml` fails closed when WHITEWATER_ADMIN_API_KEY /
     WHITEWATER_CONTROL_PLANE_KEY are unset.
  2. `scripts/init-staging.py` provisions a staging CA, pinned BLAKE3 mTLS
     certs for control-1..3, a TLS proxy cert, and strong random secrets.
  3. The three-Node mTLS staging Riverbed + optional Caddy `--profile tls-proxy`
     boots cleanly on isolated ports (7481-7483 HTTP, 7581-7583 mTLS, 8483 HTTPS)
     under project `whitewater-staging-test`.
  4. Default dev API keys and unauthenticated requests are refused (401/403).
  5. Public listener refuses `/internal/*` routes (404 downgrade guard) and the
     mTLS port rejects uncertified TLS clients.
  6. Verified HTTPS traffic (`https://localhost:8483` pinned to `.staging-certs-test/ca.pem`)
     succeeds end-to-end for WCL Domain/Feed/Writer creation, RF3 quorum append,
     committed Feed read, and crash-consistent backup.
"""

import base64
import json
import os
import pathlib
import shutil
import ssl
import subprocess
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid

ROOT = pathlib.Path(__file__).resolve().parent.parent
COMPOSE_FILE = "compose.staging.yml"
PROJECT = "whitewater-staging-test"
CERTS_DIR = ".staging-certs-test"
ENV_FILE = ".env.staging.test"
IMAGE = os.environ.get("WHITEWATER_STAGING_TEST_IMAGE", "whitewater-verify-node:latest")

HTTP_PORTS = (7481, 7482, 7483)
MTLS_PORTS = (7581, 7582, 7583)
TLS_PORT = 8483
HTTPS_ENDPOINT = f"https://127.0.0.1:{TLS_PORT}"


def parse_env_file(path: pathlib.Path) -> dict[str, str]:
    values: dict[str, str] = {}
    for raw in path.read_text(encoding="utf-8").splitlines():
        line = raw.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        k, v = line.split("=", 1)
        values[k.strip()] = v.strip()
    return values


def compose_cmd(*args: str, env: dict[str, str], check: bool = True) -> subprocess.CompletedProcess:
    cmd = [
        "docker", "compose",
        "-f", COMPOSE_FILE,
        "-p", PROJECT,
        "--env-file", ENV_FILE,
        "--profile", "tls-proxy",
        *args,
    ]
    proc = subprocess.run(cmd, cwd=ROOT, env=env, capture_output=True, text=True)
    if check and proc.returncode != 0:
        raise AssertionError(
            f"command failed ({proc.returncode}): {' '.join(cmd)}\n"
            f"STDOUT:\n{proc.stdout}\nSTDERR:\n{proc.stderr}"
        )
    return proc


def assert_fails_closed_without_secrets() -> None:
    clean_env = {
        k: v for k, v in os.environ.items()
        if k not in ("WHITEWATER_ADMIN_API_KEY", "WHITEWATER_CONTROL_PLANE_KEY")
    }
    proc = subprocess.run(
        ["docker", "compose", "-f", COMPOSE_FILE, "config"],
        cwd=ROOT,
        env=clean_env,
        capture_output=True,
        text=True,
    )
    if proc.returncode == 0:
        raise AssertionError("compose.staging.yml did not fail closed without secrets")


def https_request(
    path: str,
    *,
    ctx: ssl.SSLContext,
    method: str = "GET",
    key: str | None = None,
    body: dict | None = None,
    timeout: int = 30,
) -> tuple[int, dict]:
    data = json.dumps(body).encode("utf-8") if body is not None else None
    headers = {}
    if key is not None:
        headers["authorization"] = f"Bearer {key}"
    if data is not None:
        headers["content-type"] = "application/json"
    req = urllib.request.Request(f"{HTTPS_ENDPOINT}{path}", data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, context=ctx, timeout=timeout) as resp:
            raw = resp.read()
            return resp.status, (json.loads(raw) if raw else {})
    except urllib.error.HTTPError as err:
        raw = err.read()
        try:
            payload = json.loads(raw) if raw else {}
        except ValueError:
            payload = {"raw": raw.decode("utf-8", errors="replace")}
        return err.code, payload


def wait_healthy(ctx: ssl.SSLContext, admin_key: str, timeout_s: int = 180) -> None:
    deadline = time.monotonic() + timeout_s
    last_err = None
    while time.monotonic() < deadline:
        try:
            # Verify all 3 Nodes individually + the HTTPS front-door + Control Plane leader.
            nodes_ok = all(
                urllib.request.urlopen(f"http://127.0.0.1:{p}/health", timeout=3).status == 200
                for p in HTTP_PORTS
            )
            if nodes_ok:
                st, _ = https_request("/health", ctx=ctx, timeout=5)
                cp_st, cp_body = https_request(
                    "/v1/admin/control-plane", ctx=ctx, key=admin_key, timeout=5
                )
                if st == 200 and cp_st == 200 and cp_body.get("leader_id") is not None:
                    return
        except Exception as err:
            last_err = err
        time.sleep(1)
    raise AssertionError(f"staging Riverbed did not become healthy within {timeout_s}s: {last_err}")


def main() -> int:
    assert_fails_closed_without_secrets()

    certs_path = ROOT / CERTS_DIR
    env_path = ROOT / ENV_FILE
    if certs_path.exists():
        shutil.rmtree(certs_path)
    if env_path.exists():
        env_path.unlink()

    subprocess.run(
        [
            sys.executable,
            str(ROOT / "scripts/init-staging.py"),
            "--certs-dir", CERTS_DIR,
            "--env-file", ENV_FILE,
            "--force",
        ],
        cwd=ROOT,
        check=True,
    )

    secrets_env = parse_env_file(env_path)
    admin_key = secrets_env["WHITEWATER_ADMIN_API_KEY"]
    assert admin_key.startswith("ww_stg_admin_")

    # Ensure the Node image exists locally (reuse verify image when already built).
    if subprocess.run(["docker", "image", "inspect", IMAGE], capture_output=True).returncode != 0:
        subprocess.run(["docker", "build", "-t", IMAGE, "."], cwd=ROOT, check=True)

    run_env = dict(os.environ)
    run_env.update(secrets_env)
    run_env["WHITEWATER_IMAGE"] = IMAGE
    run_env["WHITEWATER_STAGING_CERTS_DIR"] = CERTS_DIR
    run_env["WHITEWATER_STAGING_PORT_1"] = str(HTTP_PORTS[0])
    run_env["WHITEWATER_STAGING_PORT_2"] = str(HTTP_PORTS[1])
    run_env["WHITEWATER_STAGING_PORT_3"] = str(HTTP_PORTS[2])
    run_env["WHITEWATER_STAGING_MTLS_PORT_1"] = str(MTLS_PORTS[0])
    run_env["WHITEWATER_STAGING_MTLS_PORT_2"] = str(MTLS_PORTS[1])
    run_env["WHITEWATER_STAGING_MTLS_PORT_3"] = str(MTLS_PORTS[2])
    run_env["WHITEWATER_STAGING_TLS_PORT"] = str(TLS_PORT)

    ctx = ssl.create_default_context(cafile=str(certs_path / "ca.pem"))

    compose_cmd("down", "-v", env=run_env, check=False)
    try:
        compose_cmd("up", "-d", "--no-build", env=run_env)
        wait_healthy(ctx, admin_key)

        # 1. Auth enforcement: no key & default dev key must fail closed.
        st_noauth, _ = https_request("/v1/admin/control-plane", ctx=ctx)
        assert st_noauth in (401, 403), f"expected auth refusal, got {st_noauth}"
        st_devkey, _ = https_request(
            "/v1/admin/control-plane",
            ctx=ctx,
            key="whitewater-local-development-admin-key",
        )
        assert st_devkey in (401, 403), f"default dev key was accepted: {st_devkey}"

        # 2. Public listener must NOT expose /internal/* routes (mTLS downgrade guard).
        st_internal, _ = https_request("/internal/active-range/pressure", ctx=ctx, key=admin_key)
        assert st_internal == 404, f"expected 404 on public /internal/*, got {st_internal}"

        # 3. Inter-Node mTLS port must refuse uncertified TLS clients.
        unverified = ssl._create_unverified_context()
        try:
            urllib.request.urlopen(
                f"https://127.0.0.1:{MTLS_PORTS[0]}/internal/active-range/pressure",
                timeout=5,
                context=unverified,
            )
            raise AssertionError("mTLS listener accepted an uncertified client")
        except (urllib.error.URLError, ssl.SSLError, ConnectionError, OSError):
            pass

        # 4. End-to-end RF3 write + read + backup over verified HTTPS front-door.
        domain = f"stg{uuid.uuid4().hex[:10]}"
        feed = f"{domain}.orders"
        writer = f"{domain}.writer"
        wcl_script = (
            f"CREATE DOMAIN {domain}; "
            f"CREATE FEED {feed}; "
            f"CREATE WRITER {writer} TO {feed}; "
            f"OPEN WRITER SESSION {writer};"
        )
        st, body = https_request(
            "/v1/admin/wcl",
            ctx=ctx,
            method="POST",
            key=admin_key,
            body={"request_id": str(uuid.uuid4()), "script": wcl_script},
        )
        assert st == 200, f"WCL failed: {st} {body}"
        epoch = body["results"][-1]["data"]["session_epoch"]

        payload_bytes = b'{"order_id":"stg-1","amount":42}'
        st, appended = https_request(
            "/v1/writers/append",
            ctx=ctx,
            method="POST",
            key=admin_key,
            body={
                "request_id": str(uuid.uuid4()),
                "writer": writer,
                "session_epoch": epoch,
                "key_base64": base64.b64encode(b"order-1").decode("ascii"),
                "payload_base64": base64.b64encode(payload_bytes).decode("ascii"),
            },
        )
        assert st == 200 and appended.get("cursor"), f"append failed: {st} {appended}"

        query = urllib.parse.urlencode({"feed": feed, "limit": 10})
        st, fetched = https_request(f"/v1/feeds/records?{query}", ctx=ctx, key=admin_key)
        assert st == 200, f"read failed: {st} {fetched}"
        records = fetched if isinstance(fetched, list) else fetched.get("records", [])
        assert len(records) == 1, f"expected 1 record, got {records}"
        assert base64.b64decode(records[0]["payload_base64"]) == payload_bytes

        # 5. Crash-consistent backup to the staging backup volume.
        backup_dest = f"/var/lib/whitewater-backups/smoke-{uuid.uuid4().hex[:8]}"
        st, backup = https_request(
            "/v1/admin/backup",
            ctx=ctx,
            method="POST",
            key=admin_key,
            body={"destination": backup_dest},
        )
        assert st == 200, f"backup failed: {st} {backup}"

        print("PASS: formalized staging Riverbed (mTLS + HTTPS proxy + RF3 write/read + backup)")
        return 0
    finally:
        compose_cmd("down", "-v", env=run_env, check=False)
        if certs_path.exists():
            shutil.rmtree(certs_path, ignore_errors=True)
        if env_path.exists():
            try:
                env_path.unlink()
            except OSError:
                pass


if __name__ == "__main__":
    raise SystemExit(main())
