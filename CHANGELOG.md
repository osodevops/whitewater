# Changelog

All notable changes to Whitewater are documented in this file.

## [Unreleased]

### Added
- **Formalized Staging Deployment:** `compose.staging.yml` (fail-closed secrets, pinned inter-Node mTLS default, localhost-bound raw ports, backup volume, JSON log rotation, and optional Caddy `--profile tls-proxy` HTTPS front-door), `scripts/init-staging.py` (stdlib PKI + BLAKE3 pin generator), `scripts/test-staging-compose.py` (CI-gated live Docker staging acceptance test), and `docs/staging-deployment.md`.
- **Release Pipeline:** `.github/workflows/release.yml` now publishes Linux `x86_64` binaries (`whitewater` + `wwctl`), `.crate` archives with SHA-256 checksums, and `ghcr.io/osodevops/whitewater` container images on `v*` tags.
- **Documentation & Governance:** `docs/marketing-whitewater-vs-kafka.md`, `docs/production-readiness-review.md`, `SECURITY.md`, `NOTICE`, and canonical SPDX Apache-2.0 `LICENSE`.

### Changed
- **Control Plane Persistence:** Separated Raft snapshots into `control-plane-raft.snapshot` sidecars, switched catalog serialization to compact JSON, and removed delete-before-rename crash hazard (`~1.8-2.1s -> ~45-55ms` per Control Plane write).
- **Wire & SDK Parity:** Exposed `storage_node_id` on `GET /health`, emitted machine-readable `resource.exists` / `resource.not_found` error codes, raised default durable page size from `128` to `1000` across all 6 SDKs, and enabled binary `FSA1`/`FSB1` appends by default in Java and Rust.
- **Documentation Alignment:** Harmonized status, benchmark, and capability statements across `README.md` and `docs/*.md` to match verified implementation evidence.
