# Changelog

All notable changes to Whitewater are documented in this file.

## [Unreleased]

### Added
- **RF3 Standalone `FeedReader` Progress & Bounded Control Plane Catalog:** Live `/v1/readers/{open,fetch,ack,close}` paths now route durable standalone Reader frontiers through the RF3 `ReaderProgressCoordinator` with automatic legacy catalog-frontier migration, owner failover recovery, and configurable bounded `applied_requests` eviction (`WHITEWATER_MAX_APPLIED_REQUESTS`).
- **Native Client-Facing TLS Listener:** Added `ClientTlsServer` (`tokio-rustls`, HTTP/1.1 + HTTP/2, zero-downtime certificate hot reload, plaintext rejection) on client port `7070`, HTTPS-aware `Dockerfile` healthcheck, `WHITEWATER_TLS_CA_CERT` support in `AdminClient`/`wwctl`, and optional custom-CA TLS configuration across all 6 official SDKs.
- **KMS Envelope-Wrapped Feed DEKs:** Added `src/kms.rs` (`LocalKeyringProvider` ChaCha20-Poly1305 AEAD bound to `(feed_id, kek_id)` AAD + `HttpKmsProvider` for external KMS/Vault), eliminating plaintext `dek_hex` in Control Plane catalog JSON when KMS is active, plus `WHITEWATER_KMS_REQUIRED` fail-closed boot mode and WCL `ROTATE ENCRYPTION KEYS`.
- **Native S3 `ObjectStore` Tiering:** Added `src/active_range/s3.rs` (AWS SigV4 over `reqwest`, path-style and virtual-hosted S3/MinIO/R2) wired into `TierSource`, `tier_scan_once`, and `retention_sweep`.
- **Server-Side Schema Admission:** Added `src/schema.rs` enforcing declared `FeedSchema` validation at admission on `/v1/writers/append`, `/v1/writers/append-batch`, and `/v1/state-stores/mutate`.
- **Live Role-Aware Autoscaling & Fleet Proofs:** Exposed `capabilities`, `role_pressure`, and `safe_to_remove` on `/v1/node/metrics`, persisted evaluator hysteresis across `/v1/admin/autoscale/evaluate`, wired external actuation in `scripts/autoscaler.py`, and added 5→8→5 and 12/24-Node fleet placement/drain proofs (`tests/fleet_autoscale.rs`).
- **True `N-1 -> N` Upgrade Gate & Soak/Chaos Harness:** Wired distinct-image `N-1 -> N` rolling-upgrade verification in CI (`.github/workflows/verify.yml` + `scripts/test-mixed-version-upgrade.py`), added `scripts/soak-chaos-gate.py`, archived baseline verification (`docs/soak-chaos-report.md`), and added `.github/workflows/soak.yml` for scheduled/dispatch multi-hour soak gating.
- **Six-SDK GA Parity:** Enabled binary `FSA1`/`FSB1` append frames by default with `x-whitewater-route-epoch` refresh and optional custom TLS CA across all 6 official SDKs (Rust, Java, Go, .NET, Node.js/TS, Python), added native Python `asyncio` support (`AsyncWhitewaterClient`), normalized canonical SPDX Apache-2.0 `LICENSE` + `NOTICE` across all 7 repos, and added `.github/workflows/release.yml` to `whitewater-rust`.
- **Formalized Staging Deployment:** `compose.staging.yml` (fail-closed secrets, pinned inter-Node mTLS default, localhost-bound raw ports, backup volume, JSON log rotation, and optional Caddy `--profile tls-proxy` HTTPS front-door), `scripts/init-staging.py` (stdlib PKI + BLAKE3 pin generator), `scripts/test-staging-compose.py` (CI-gated live Docker staging acceptance test), and `docs/staging-deployment.md`.
- **Release Pipeline:** `.github/workflows/release.yml` now publishes Linux `x86_64` binaries (`whitewater` + `wwctl`), `.crate` archives with SHA-256 checksums, and `ghcr.io/osodevops/whitewater` container images on `v*` tags.
- **Documentation & Governance:** `docs/marketing-whitewater-vs-kafka.md`, `docs/production-readiness-review.md`, `SECURITY.md`, `NOTICE`, and canonical SPDX Apache-2.0 `LICENSE`.

### Changed
- **Control Plane Persistence:** Separated Raft snapshots into `control-plane-raft.snapshot` sidecars, switched catalog serialization to compact JSON, and removed delete-before-rename crash hazard (`~1.8-2.1s -> ~45-55ms` per Control Plane write).
- **Wire & SDK Parity:** Exposed `storage_node_id` on `GET /health`, emitted machine-readable `resource.exists` / `resource.not_found` error codes, raised default durable page size from `128` to `1000` across all 6 SDKs, and enabled binary `FSA1`/`FSB1` appends by default in Java and Rust.
- **Documentation Alignment:** Harmonized status, benchmark, and capability statements across `README.md` and `docs/*.md` to match verified implementation evidence.
