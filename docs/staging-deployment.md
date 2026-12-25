# Staging Deployment Guide

This guide covers running a formalized, hardened **three-Node RF3 Whitewater Riverbed** for staging and integration environments using [`compose.staging.yml`](../compose.staging.yml).

> **Important topology note:** A supported Whitewater Riverbed always runs at least **three Nodes** with an OpenRaft Control Plane and RF3 quorum replication. Do **not** use `compose.cluster.yml` for staging — it is a gossip-only `local_prototype` membership experiment without Control Plane consensus.

---

## 1. Security Defaults in `compose.staging.yml`

Compared to the local development `compose.yml`, the staging bundle enforces:

1. **Fail-closed credentials:** Compose refuses to start unless `WHITEWATER_ADMIN_API_KEY` and `WHITEWATER_CONTROL_PLANE_KEY` are explicitly supplied (no fallback dev keys).
2. **Pinned inter-Node mTLS enabled:** `WHITEWATER_INTERNAL_TRANSPORT=mtls` is locked on. Every `/internal/*` route is isolated onto port `7271` and requires CA-verified certificates matching BLAKE3-256 peer pins.
3. **Loopback-bound raw HTTP ports:** Node HTTP ports (`7471-7473`) bind to `127.0.0.1` by default so plaintext port `7070` is not accidentally exposed on external interfaces.
4. **Built-in HTTPS front-door (`--profile tls-proxy`):** Optional Caddy reverse proxy on port `8443` terminates TLS and round-robins across `control-1..3:7070` with `/health` checks (or substitute your own ingress/ALB/Envoy).
5. **Operational hygiene:** Non-root container UID `10001`, `ulimits.nofile: 65536`, bounded JSON log rotation (`50m × 5`), explicit failure domains (`zone-a/b/c`), strict `fsync` per append (`WHITEWATER_RANGE_SYNC_INTERVAL_MS=0`), disk-headroom guard (`1 GiB`), and a dedicated backup volume (`/var/lib/whitewater-backups`).

---

## 2. Quickstart (3 Commands)

### Step 1 — Bootstrap staging secrets and pinned mTLS certificates

```bash
python scripts/init-staging.py --proxy-host staging.internal.example
```

This creates (both gitignored):
- `.staging-certs/` — staging CA (`ca.pem`/`ca.key`), per-Node ECDSA P-256 mTLS certs & keys (`control-{1,2,3}.pem/.key`), pinned `control-{1,2,3}.env` files, and `proxy.pem/.key`.
- `.env.staging` — fresh 256-bit random `WHITEWATER_ADMIN_API_KEY` and `WHITEWATER_CONTROL_PLANE_KEY`.

*(Requires host `openssl` or Docker — falls back automatically to `alpine/openssl` if `openssl` is not installed locally.)*

### Step 2 — Start the three-Node RF3 staging Riverbed

Pull a published release image (once tagged) or build locally:

```bash
# With built-in HTTPS proxy on https://127.0.0.1:8443
docker compose -f compose.staging.yml --env-file .env.staging --profile tls-proxy up -d --build

# Or without Caddy (if terminating TLS at your own load balancer / ingress)
docker compose -f compose.staging.yml --env-file .env.staging up -d --build
```

To use a published GHCR release image instead of building from source:

```bash
WHITEWATER_IMAGE=ghcr.io/osodevops/whitewater:v0.1.0 \
  docker compose -f compose.staging.yml --env-file .env.staging --profile tls-proxy up -d --no-build
```

### Step 3 — Verify health, quorum, and HTTPS

```bash
source .env.staging
curl --cacert .staging-certs/ca.pem https://127.0.0.1:8443/health
curl --cacert .staging-certs/ca.pem \
  -H "Authorization: Bearer ${WHITEWATER_ADMIN_API_KEY}" \
  https://127.0.0.1:8443/v1/admin/control-plane
```

Confirm `"leader_id"` is populated and all three Nodes report healthy.

---

## 3. Day-Two Staging Operations

### Issue scoped application API keys (don't share the bootstrap admin key)

```sql
CREATE DOMAIN billing;
CREATE ROLE billing_writer;
GRANT WRITE ON DOMAIN billing TO ROLE billing_writer;
ISSUE API KEY billing_svc ROLE billing_writer;
```

Audit effective access with `EXPLAIN ACCESS FOR ...` and rotate keys by issuing a new key, deploying it, and running `REVOKE API KEY ...`.

### Crash-consistent backups

Trigger a backup into the shared `staging-backups` volume:

```bash
curl --cacert .staging-certs/ca.pem -X POST \
  -H "Authorization: Bearer ${WHITEWATER_ADMIN_API_KEY}" \
  -H "Content-Type: application/json" \
  -d '{"destination":"/var/lib/whitewater-backups/2026-12-25"}' \
  https://127.0.0.1:8443/v1/admin/backup
```

### Diagnostics & MCP

- Demand & hot-key telemetry: `GET /v1/admin/demand/summary`, `GET /v1/admin/demand/hot-keys`
- Structured recommendations: `GET /v1/admin/diagnostics/recommend`
- Redacted support bundle: `GET /v1/admin/support-bundle`
- Read-only Model Context Protocol (7 tools): `POST /v1/mcp`

---

## 4. Known Pre-1.0 Staging Boundaries

Before promoting workloads to production GA, review [production-readiness-review.md](production-readiness-review.md):

- **Prefer Subscriptions for continuous consumers:** Named Subscriptions already use RF3 Fjall progress shards; standalone `FeedReader` progress still commits through the Control Plane catalog until wired onto `ReaderProgressCoordinator`.
- **Keep TLS termination in front of port `7070`:** Native client-facing TLS on port `7070` is tracked for v1.0.
- **Avoid regulated production secrets in `ENCRYPTED` Feeds:** Per-Feed DEKs currently live in Control Plane catalog state pending KMS/HSM envelope wrapping.
- **Automated verification:** `scripts/test-staging-compose.py` verifies fail-closed secrets, cert generation, mTLS enforcement, HTTPS front-door, RF3 writes/reads, and backup end-to-end in CI.
