# Security Policy

## Reporting a Vulnerability

Please report suspected security vulnerabilities privately to **contact@finnstream.eu** rather than opening a public GitHub issue. Include:

- Affected component (`whitewater` server or specific SDK repository) and commit/tag
- Reproduction steps or proof of concept
- Impact assessment (e.g., auth bypass, mTLS downgrade, key exposure, DoS)

We acknowledge reports promptly and coordinate fixes before public disclosure.

---

## Security Architecture & Current Boundaries (Pre-1.0)

| Layer | Current Status | Operator Requirement |
|---|---|---|
| **Inter-Node Traffic** | **Pinned mTLS is the boot default** (`WHITEWATER_INTERNAL_TRANSPORT=mtls`). Every `/internal/*` route is isolated onto the dedicated mTLS listener and authenticated via CA + BLAKE3 certificate pinning. | Never run `WHITEWATER_INTERNAL_TRANSPORT=insecure` outside isolated local development. Use `scripts/init-staging.py` or your enterprise PKI for staging. |
| **Client-Facing TLS** | `whitewater` currently binds port `7070` over HTTP; native client-facing TLS termination is tracked for v1.0 (`docs/production-readiness-review.md`). | Terminate HTTPS at a reverse proxy, load balancer, or ingress (for example `compose.staging.yml --profile tls-proxy`) and bind raw port `7070` to `127.0.0.1` or a private subnet. |
| **Authentication & RBAC** | Bearer API keys with Domain/Feed RBAC (`CREATE ROLE`, `GRANT`, `ISSUE API KEY`, `REVOKE API KEY`, `EXPLAIN ACCESS`) and an append-only audit ring. | Always set strong random `WHITEWATER_ADMIN_API_KEY` and `WHITEWATER_CONTROL_PLANE_KEY` values (`compose.staging.yml` fails closed if unset). Issue least-privilege scoped API keys for applications rather than sharing the bootstrap admin key. |
| **At-Rest Feed Encryption (`CREATE FEED ... ENCRYPTED`)** | ChaCha20-Poly1305 seal-time encryption with instant `ERASE FEED` crypto-shredding. **Pre-1.0 boundary:** per-Feed DEKs currently replicate in Control Plane catalog state pending KMS/HSM envelope wrapping. | Do not store regulated production secrets in encrypted Feeds until KMS/HSM DEK envelope wrapping lands for v1.0. |
| **Container Runtime** | Minimal `debian:bookworm-slim` image running as non-root `whitewater` (UID 10001). | Mount `/certs` read-only and restrict host file permissions on `.env.staging` and CA private keys. |
