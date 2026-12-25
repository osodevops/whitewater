#!/usr/bin/env python3
"""Bootstrap secrets and pinned inter-Node mTLS material for compose.staging.yml.

Creates:
  * `<certs-dir>/ca.pem` + `ca.key` — staging internal CA
  * `<certs-dir>/control-{1,2,3}.pem` + `.key` + `.env` — per-Node mTLS
    certificates, private keys, and pinned `WHITEWATER_SUBSCRIPTION_MTLS_*`
    environment files (BLAKE3-256 of each leaf DER certificate, matching
    Whitewater's `blake3::hash(cert.der())` verifier).
  * `<certs-dir>/proxy.pem` + `proxy.key` — HTTPS certificate signed by the
    staging CA for the optional `--profile tls-proxy` Caddy front-door.
  * `<env-file>` (default `.env.staging`) — cryptographically strong random
    `WHITEWATER_ADMIN_API_KEY` and `WHITEWATER_CONTROL_PLANE_KEY` values.

Uses host `openssl` when available, falling back to Docker `alpine/openssl`.
Existing material is preserved unless `--force` is passed.
"""

from __future__ import annotations

import argparse
import base64
import os
import pathlib
import secrets
import shutil
import stat
import struct
import subprocess
import sys
import tempfile

# --- Pure-Python BLAKE3-256 (spec-compliant, zero external deps) ---

_IV = (
    0x6A09E667, 0xBB67AE85, 0x3C6EF372, 0xA54FF53A,
    0x510E527F, 0x9B05688C, 0x1F83D9AB, 0x5BE0CD19,
)
_MSG_PERM = (2, 6, 3, 10, 7, 0, 4, 13, 1, 11, 12, 5, 9, 14, 15, 8)
_CHUNK_START = 1 << 0
_CHUNK_END = 1 << 1
_PARENT = 1 << 2
_ROOT = 1 << 3
_M32 = 0xFFFFFFFF


def _rotr32(x: int, n: int) -> int:
    return ((x >> n) | ((x << (32 - n)) & _M32)) & _M32


def _g(s: list[int], a: int, b: int, c: int, d: int, mx: int, my: int) -> None:
    s[a] = (s[a] + s[b] + mx) & _M32
    s[d] = _rotr32(s[d] ^ s[a], 16)
    s[c] = (s[c] + s[d]) & _M32
    s[b] = _rotr32(s[b] ^ s[c], 12)
    s[a] = (s[a] + s[b] + my) & _M32
    s[d] = _rotr32(s[d] ^ s[a], 8)
    s[c] = (s[c] + s[d]) & _M32
    s[b] = _rotr32(s[b] ^ s[c], 7)


def _round(s: list[int], m: list[int]) -> None:
    _g(s, 0, 4, 8, 12, m[0], m[1])
    _g(s, 1, 5, 9, 13, m[2], m[3])
    _g(s, 2, 6, 10, 14, m[4], m[5])
    _g(s, 3, 7, 11, 15, m[6], m[7])
    _g(s, 0, 5, 10, 15, m[8], m[9])
    _g(s, 1, 6, 11, 12, m[10], m[11])
    _g(s, 2, 7, 8, 13, m[12], m[13])
    _g(s, 3, 4, 9, 14, m[14], m[15])


def _compress(
    cv: tuple[int, ...], block: bytes, counter: int, block_len: int, flags: int
) -> list[int]:
    m = list(struct.unpack("<16I", block.ljust(64, b"\x00")))
    s = [
        cv[0], cv[1], cv[2], cv[3], cv[4], cv[5], cv[6], cv[7],
        _IV[0], _IV[1], _IV[2], _IV[3],
        counter & _M32, (counter >> 32) & _M32, block_len, flags,
    ]
    for r in range(7):
        _round(s, m)
        if r < 6:
            m = [m[i] for i in _MSG_PERM]
    for i in range(8):
        s[i] ^= s[i + 8]
        s[i + 8] ^= cv[i]
    return s


def blake3_hex(data: bytes) -> str:
    """Return the lowercase 64-char BLAKE3-256 hex digest of `data`."""

    def chunk_output(chunk: bytes, counter: int) -> tuple[tuple[int, ...], bytes, int, int, int]:
        cv = _IV
        if not chunk:
            return (cv, b"", counter, 0, _CHUNK_START | _CHUNK_END)
        blocks = [chunk[i : i + 64] for i in range(0, len(chunk), 64)]
        for idx, blk in enumerate(blocks[:-1]):
            fl = _CHUNK_START if idx == 0 else 0
            cv = tuple(_compress(cv, blk, counter, len(blk), fl)[:8])
        last = blocks[-1]
        fl = _CHUNK_END | (_CHUNK_START if len(blocks) == 1 else 0)
        return (cv, last, counter, len(last), fl)

    def output_cv(out: tuple[tuple[int, ...], bytes, int, int, int]) -> tuple[int, ...]:
        return tuple(_compress(*out)[:8])

    def parent_output(left: tuple[int, ...], right: tuple[int, ...]) -> tuple[tuple[int, ...], bytes, int, int, int]:
        blk = struct.pack("<8I8I", *left, *right)
        return (_IV, blk, 0, 64, _PARENT)

    if len(data) <= 1024:
        cv, blk, ctr, blen, fl = chunk_output(data, 0)
        words = _compress(cv, blk, ctr, blen, fl | _ROOT)[:8]
        return struct.pack("<8I", *words).hex()

    stack: list[tuple[int, ...]] = []
    chunks = [data[i : i + 1024] for i in range(0, len(data), 1024)]
    for idx, ch in enumerate(chunks[:-1]):
        cv = output_cv(chunk_output(ch, idx))
        total = idx + 1
        while (total & 1) == 0:
            cv = output_cv(parent_output(stack.pop(), cv))
            total >>= 1
        stack.append(cv)
    out = chunk_output(chunks[-1], len(chunks) - 1)
    while stack:
        out = parent_output(stack.pop(), output_cv(out))
    cv, blk, ctr, blen, fl = out
    words = _compress(cv, blk, ctr, blen, fl | _ROOT)[:8]
    return struct.pack("<8I", *words).hex()


def pem_to_der(pem_text: str) -> bytes:
    lines = [
        ln.strip()
        for ln in pem_text.splitlines()
        if ln.strip() and not ln.strip().startswith("-----")
    ]
    return base64.b64decode("".join(lines))


def _run_openssl(args: list[str], workdir: pathlib.Path) -> None:
    env = dict(os.environ)
    env["MSYS_NO_PATHCONV"] = "1"
    openssl = shutil.which("openssl")
    if openssl:
        proc = subprocess.run(
            [openssl, *args],
            cwd=workdir,
            env=env,
            capture_output=True,
            text=True,
        )
        if proc.returncode != 0:
            raise RuntimeError(f"openssl {' '.join(args)} failed:\n{proc.stderr}")
        return

    docker = shutil.which("docker")
    if not docker:
        raise RuntimeError("Neither `openssl` nor `docker` was found on PATH.")
    proc = subprocess.run(
        [
            docker,
            "run",
            "--rm",
            "-v",
            f"{workdir.resolve().as_posix()}:/work",
            "-w",
            "/work",
            "alpine/openssl",
            *args,
        ],
        env=env,
        capture_output=True,
        text=True,
    )
    if proc.returncode != 0:
        raise RuntimeError(f"docker alpine/openssl {' '.join(args)} failed:\n{proc.stderr}")


def _chmod_private(path: pathlib.Path) -> None:
    try:
        os.chmod(path, stat.S_IRUSR | stat.S_IWUSR)
    except OSError:
        pass


def _chmod_readable(path: pathlib.Path) -> None:
    try:
        os.chmod(path, stat.S_IRUSR | stat.S_IWUSR | stat.S_IRGRP | stat.S_IROTH)
    except OSError:
        pass


def generate_staging_material(
    certs_dir: pathlib.Path,
    env_file: pathlib.Path,
    nodes: list[str],
    mtls_port: int = 7271,
    proxy_hosts: list[str] | None = None,
    days: int = 365,
    force: bool = False,
) -> dict[str, str]:
    """Generate staging CA, per-Node pinned mTLS certs/env, proxy cert, and .env file."""
    certs_dir.mkdir(parents=True, exist_ok=True)
    ca_pem = certs_dir / "ca.pem"
    if ca_pem.exists() and not force:
        raise FileExistsError(
            f"{ca_pem} already exists; pass --force to regenerate staging certificates."
        )
    if env_file.exists() and not force:
        raise FileExistsError(
            f"{env_file} already exists; pass --force to overwrite staging secrets."
        )

    proxy_hosts = proxy_hosts or ["localhost", "127.0.0.1"]

    with tempfile.TemporaryDirectory(prefix="ww-staging-pki-") as tmp:
        work = pathlib.Path(tmp)
        # 1. Staging CA (ECDSA P-256)
        (work / "ca.ext").write_text(
            "[req]\n"
            "distinguished_name = dn\n"
            "x509_extensions = v3_ca\n"
            "[dn]\n"
            "[v3_ca]\n"
            "basicConstraints = critical,CA:TRUE\n"
            "keyUsage = critical,keyCertSign,cRLSign\n"
            "subjectKeyIdentifier = hash\n",
            encoding="utf-8",
        )
        _run_openssl(
            ["ecparam", "-name", "prime256v1", "-genkey", "-noout", "-out", "ca.key"],
            work,
        )
        _run_openssl(
            [
                "req", "-x509", "-new", "-sha256",
                "-key", "ca.key",
                "-days", str(days),
                "-subj", "/CN=whitewater-staging-ca",
                "-extensions", "v3_ca",
                "-config", "ca.ext",
                "-out", "ca.pem",
            ],
            work,
        )

        # 2. Per-Node mTLS leaf certificates (serverAuth + clientAuth)
        pins: dict[str, str] = {}
        endpoints: list[str] = []
        for node in nodes:
            ext_file = work / f"{node}.ext"
            ext_file.write_text(
                "basicConstraints = CA:FALSE\n"
                "keyUsage = critical,digitalSignature,keyEncipherment\n"
                "extendedKeyUsage = serverAuth,clientAuth\n"
                f"subjectAltName = DNS:{node}\n",
                encoding="utf-8",
            )
            _run_openssl(["ecparam", "-name", "prime256v1", "-genkey", "-noout", "-out", f"{node}.key"], work)
            _run_openssl(["req", "-new", "-sha256", "-key", f"{node}.key", "-subj", f"/CN={node}", "-out", f"{node}.csr"], work)
            _run_openssl(
                [
                    "x509", "-req", "-sha256", "-in", f"{node}.csr",
                    "-CA", "ca.pem", "-CAkey", "ca.key", "-CAcreateserial",
                    "-days", str(days), "-extfile", f"{node}.ext", "-out", f"{node}.pem",
                ],
                work,
            )
            der = pem_to_der((work / f"{node}.pem").read_text(encoding="utf-8"))
            pins[node] = blake3_hex(der)
            endpoints.append(f"{node}@https://{node}:{mtls_port}")

        # 3. Optional HTTPS front-door certificate for `--profile tls-proxy`
        sans = []
        for host in proxy_hosts:
            h = host.strip()
            if not h:
                continue
            if all(ch in "0123456789." for ch in h) or ":" in h:
                sans.append(f"IP:{h}")
            else:
                sans.append(f"DNS:{h}")
        (work / "proxy.ext").write_text(
            "basicConstraints = CA:FALSE\n"
            "keyUsage = critical,digitalSignature,keyEncipherment\n"
            "extendedKeyUsage = serverAuth\n"
            f"subjectAltName = {','.join(sans)}\n",
            encoding="utf-8",
        )
        _run_openssl(["ecparam", "-name", "prime256v1", "-genkey", "-noout", "-out", "proxy.key"], work)
        _run_openssl(["req", "-new", "-sha256", "-key", "proxy.key", "-subj", "/CN=whitewater-staging-proxy", "-out", "proxy.csr"], work)
        _run_openssl(
            [
                "x509", "-req", "-sha256", "-in", "proxy.csr",
                "-CA", "ca.pem", "-CAkey", "ca.key", "-CAcreateserial",
                "-days", str(days), "-extfile", "proxy.ext", "-out", "proxy.pem",
            ],
            work,
        )

        shutil.copyfile(work / "ca.pem", certs_dir / "ca.pem")
        shutil.copyfile(work / "ca.key", certs_dir / "ca.key")
        _chmod_readable(certs_dir / "ca.pem")
        _chmod_private(certs_dir / "ca.key")

        for name in [*nodes, "proxy"]:
            shutil.copyfile(work / f"{name}.pem", certs_dir / f"{name}.pem")
            shutil.copyfile(work / f"{name}.key", certs_dir / f"{name}.key")
            _chmod_readable(certs_dir / f"{name}.pem")
            _chmod_readable(certs_dir / f"{name}.key")

        pin_line = ",".join(f"{node}@{pins[node]}" for node in nodes)
        endpoint_line = ",".join(endpoints)
        for node in nodes:
            node_env = (
                f"WHITEWATER_SUBSCRIPTION_MTLS_BIND=0.0.0.0:{mtls_port}\n"
                f"WHITEWATER_SUBSCRIPTION_MTLS_CERT=/certs/{node}.pem\n"
                f"WHITEWATER_SUBSCRIPTION_MTLS_KEY=/certs/{node}.key\n"
                f"WHITEWATER_SUBSCRIPTION_MTLS_CA=/certs/ca.pem\n"
                f"WHITEWATER_SUBSCRIPTION_MTLS_PEER_PINS={pin_line}\n"
                f"WHITEWATER_SUBSCRIPTION_MTLS_ENDPOINTS={endpoint_line}\n"
            )
            env_path = certs_dir / f"{node}.env"
            env_path.write_text(node_env, encoding="utf-8")
            _chmod_readable(env_path)

    admin_key = f"ww_stg_admin_{secrets.token_urlsafe(32)}"
    control_key = f"ww_stg_ctrl_{secrets.token_urlsafe(32)}"
    env_content = (
        "# Generated by scripts/init-staging.py -- keep out of version control.\n"
        f"WHITEWATER_ADMIN_API_KEY={admin_key}\n"
        f"WHITEWATER_CONTROL_PLANE_KEY={control_key}\n"
        f"WHITEWATER_STAGING_CERTS_DIR={certs_dir.as_posix()}\n"
    )
    env_file.write_text(env_content, encoding="utf-8")
    _chmod_private(env_file)
    return {"admin_api_key": admin_key, "control_plane_key": control_key, "pins": pin_line}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Bootstrap pinned mTLS certs and secrets for compose.staging.yml")
    parser.add_argument("--certs-dir", default=".staging-certs")
    parser.add_argument("--env-file", default=".env.staging")
    parser.add_argument("--nodes", default="control-1,control-2,control-3")
    parser.add_argument("--mtls-port", type=int, default=7271)
    parser.add_argument("--proxy-host", action="append", dest="proxy_hosts")
    parser.add_argument("--days", type=int, default=365)
    parser.add_argument("--force", action="store_true")
    args = parser.parse_args(argv)
    nodes = [n.strip() for n in args.nodes.split(",") if n.strip()]
    proxy_hosts = ["localhost", "127.0.0.1", *(args.proxy_hosts or [])]
    try:
        result = generate_staging_material(
            certs_dir=pathlib.Path(args.certs_dir),
            env_file=pathlib.Path(args.env_file),
            nodes=nodes,
            mtls_port=args.mtls_port,
            proxy_hosts=proxy_hosts,
            days=args.days,
            force=args.force,
        )
    except Exception as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1
    print(f"Staging mTLS material written to {args.certs_dir}")
    print(f"Staging secrets written to {args.env_file}")
    print(f"Peer BLAKE3 pins: {result['pins']}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
