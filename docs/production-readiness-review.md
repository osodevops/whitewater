# Whitewater Detailed Code Review & Production Readiness Assessment

> **Review date:** 2026-12-25
> **Scope:** Full audit of `osodevops/whitewater` (`src/`, `tests/`, `scripts/`, `Dockerfile`, `Cargo.toml`, `docs/`), all six official SDK repositories (`whitewater-rust`, `whitewater-java`, `whitewater-go`, `whitewater-dotnet`, `whitewater-node`, `whitewater-python`), GitHub repository/release state, and launch readiness for `finnstream-website`.

---

## 1. Executive Decision: Calling Whitewater "Live / Ready to Run" on `finnstream-website`

The answer depends on **which claim** `finnstream-website` makes:

| Launch Claim | Verdict | Rationale |
|---|---|---|
| **Option A — "Open-Source Public Preview / Ready to Run (v0.1)"** *(developers can run a 3-Node Docker Riverbed and build against all 6 SDKs today)* | **CONDITIONAL GO** | The core engine, RF3 replication, StateStores, Secondary Indexes, Subscriptions, Pipes, Distributaries, Diagnostics/MCP, and all 6 SDKs are real, operational, and 100% green across 844 Rust tests and 36 live acceptance scripts in CI. **4 quick launch-hygiene fixes** are needed first (see Section 4). |
| **Option B — "Production / GA Ready (v1.0)"** *(unconditional recommendation for live business-critical production workloads)* | **NO-GO TODAY** | **6 concrete engineering blockers** remain open in the codebase: standalone Reader progress on the Control Plane catalog (`applied_requests` unbounded), no native client-facing TLS listener, DEKs stored in catalog JSON without KMS/HSM wrapping, zero published releases / no real `N-1 -> N` upgrade test, no recorded multi-hour soak/chaos run, and filesystem-only tiering + client-side-only schema enforcement. |

**Recommendation:** Flip `finnstream-website` to **"Open-Source Public Preview — Ready to Run Locally & in Staging (`v0.1.0`)"** immediately after completing the 4 short launch-hygiene items in Section 4, and hold the **"Production GA (`v1.0`)"** claim until the 6 engineering gates in Section 5 pass.

---

## 2. Verified Codebase & CI Snapshot

| Metric | Verified Value |
|---|---|
| Server Rust source (`src/**/*.rs`) | **45 files, 115,897 lines** |
| Server Rust integration tests (`tests/**/*.rs`) | **18 files, 21,839 lines** |
| Server Rust unit + integration gate (`cargo test --all-targets`) | **844 tests passing** (`fmt --check`, `clippy -D warnings` green) |
| Live Docker acceptance scripts (`scripts/test-*.py`) | **36 scripts across 9 CI lanes** (`rust-gate` + 9 live lanes + `acceptance-gate` = 11/11 green) |
| Typed Control Plane commands (`src/control.rs::Command`) | **82 variants** |
| HTTP & internal routes (`src/api.rs`) | **133 routes** (all `/internal/*` isolated to mTLS when enabled) |
| Official SDK repositories | **6 languages** (Rust, Java, Go, C#/.NET, Node.js/TS, Python) — all **22/22 live conformance + chaos scenarios green** |
| Living task tracker (`docs/tasks.md`) | **319 `[x]` done · 16 `[~]` partial · 20 `[ ]` open** (355 total) |
| Published GitHub Releases across all 7 repos | **0 (`releases=[]` on all 7 repos)** |
| Published package registry artifacts / container images | **None yet** (source builds + CI `release.yml` ready on `v*` tag) |

---

## 3. Detailed Subsystem-by-Subsystem Code Review

Ratings: **Production-Grade Core** (verified end-to-end with fault tests), **Operational Preview** (works live in CI with documented boundaries), **Blocked for GA** (concrete gap prevents unconditional production use).

### 3.1 Partition-Free Public Model & Active Range Storage (`src/active_range/*`, `src/cursor.rs`) — **Production-Grade Core**
- **Implemented:** Public API exposes only `riverbed -> domain -> feed -> key -> cursor -> subscription`. Active Ranges (`store.rs`, `majority.rs`, `replication.rs`, `recovery.rs`, `repair.rs`, `split.rs`, `merge.rs`, `drain.rs`, `routing.rs`) provide checksummed binary logs (BLAKE3/CRC32, optional LZ4), fixed RF3 with 2-of-3 quorum durable frame + `CommitPosition` evidence, strict `sync_data` per append by default (`WHITEWATER_RANGE_SYNC_INTERVAL_MS=0`, configurable interval), torn-tail recovery, corrupt-replica quarantine, automatic owner-failure recovery, restarted-replica catch-up, live manual/auto-split, cold merge, rollback, follower move, owner move, and storage Node drain.
- **Evidence:** `tests/majority_commit.rs`, `tests/replica_append_protocol.rs`, `tests/replica_repair.rs`, `scripts/test-m111-fault-suite.py`, `test-m4-*.py`, `test-storage-drain.py`, `test-hot-keys.py`, `test-disk-full.py`.
- **Gaps:** Owner/follower move scans refuse ranges above 10,000 committed records (checkpointed large-history move remains open); single strictly ordered hot Key cannot be parallelized (honestly detected); live cluster tests cover 3–4 Nodes, not 12/24 Nodes yet.

### 3.2 Control Plane & Consensus (`src/control_plane.rs`, `src/control.rs`) — **Operational Preview (1 GA Blocker)**
- **Implemented:** Persistent OpenRaft 3-voter Control Plane with leader election, follower forwarding, compact JSON catalog persistence, separate `control-plane-raft.snapshot` sidecar (written only on snapshot build/install; atomic replace without delete-before-rename), online non-voting learner catch-up, and quorum-safe voter promotion/replacement/removal (`POST /v1/admin/control-plane/{learners,voters/*}`).
- **Evidence:** `tests/control_plane_voter_replacement.rs`, `scripts/test-backup-restore.py`, `scripts/test-mixed-version-upgrade.py`.
- **GA Blocker:** `applied_requests` idempotency map inside catalog state never evicts entries (`docs/tasks.md` L1325). Because standalone `FeedReader` commits two catalog commands per page (~1.5 KB/page), long-lived standalone Reader workloads cause catalog size and Raft write latency to climb steadily (~45 ms → ~150+ ms).

### 3.3 Writers, Framing & Binary Wire (`src/writer.rs`, `src/codec.rs`, `src/api.rs`) — **Production-Grade Core**
- **Implemented:** Epoch-fenced Writer sessions, per-Key sequence/digest fencing, stable `request_id` deduplication across ambiguous retries, owner-direct routing via `/v1/writers/routes` + `GET /health` `storage_node_id`, binary `FSA1`/`FSB1` append frames with `x-whitewater-route-epoch` refresh header, and `FSR1`/`FSR2`/`FSR3` (LZ4) read frames with CRC32 verification.
- **Evidence:** `scripts/test-m2-writer-session.py`, `scripts/test-concurrent-append.py`, all 6 SDK conformance runners.
- **Gaps:** Java and Rust SDKs default to binary appends (`FSA1`/`FSB1`); Go, .NET, Node.js, and Python documented Writers still default to JSON appends (with binary used in peak harnesses).

### 3.4 Standalone Readers vs. Rebalance-Free Subscriptions (`src/reader.rs`, `src/reader_progress.rs`) — **Mixed (Subscriptions Operational Preview; Standalone Readers Blocked for GA)**
- **Implemented:**
  - **Subscriptions:** Domain-owned named Subscriptions (exact-Feed or `FROM DOMAIN`) backed by RF3 Fjall progress shards, epoch-fenced incremental work leases (`join`, `claim`, `renew`, `release`, `transfer`, `fetch`, `ack`, `seek`), 256 deterministic Key windows for parallel non-overlapping consumption, `DELIVERY DELAY <dur>`, `MAX DELIVERY ATTEMPTS <n> THEN QUARANTINE|SKIP` with durable `quarantined`/`skipped` sets, and `lag.records_behind`.
  - **Standalone Readers:** Open/fetch/ack/close/reopen with piggybacked `fetchAndAck`, per-Reader consumption pacing, bounded exact-Key / event-time / Metadata search (`/v1/feeds/records/search`), single-event cursor lookup (`/v1/feeds/records/lookup`), and default page size 1,000 across all 6 SDKs.
- **Evidence:** `tests/reader_progress.rs`, `scripts/test-m3-reader-session.py`, `scripts/test-m7-subscription-member.py`, `scripts/test-many-readers.py`.
- **GA Blocker:** Standalone `FeedReader` live paths still write progress to the Control Plane catalog (`reader_frontiers`), capping durable `FeedReader` throughput (~12k rec/s at page 1,000; ~53–72k rec/s at page 10,000) and growing `applied_requests`. `src/reader_progress.rs` already builds the RF3 Fjall shard + coordinator + HTTP/mTLS endpoints, awaiting live wiring and frontier migration (`tasks.md` L1321). For Subscriptions, forwarded commit votes are not independently signed, a verified failover clock source is absent, and `skipped` re-drive + attempt histograms remain open.

### 3.5 StateStores & Secondary Indexes (`src/state_store.rs`, `src/index.rs`, `src/index_build.rs`) — **Operational Preview**
- **Implemented:** Domain-owned RF3 manual (journal-backed) and Feed-derived StateStores, primary-key `put`/`get`/`delete`/`iterate`/`clear`, up to 10 named unique and non-unique Secondary Indexes (`exact`, `prefix`, `range` queries), applied-Cursor freshness reporting, shadow rebuilds, and manual StateStore journal shipping via Distributaries. Simple scalar primary-key enforcement across all 6 SDKs.
- **Evidence:** `scripts/test-state-store-metadata.py`, `scripts/test-distributary.py`, `statestore-manual-lifecycle` and `index-query` across all 6 SDKs.
- **Gaps:** Fjall (`=3.1.10`) is pinned and works well at test/staging scale, but multi-terabyte production benchmarking against alternative storage engines remains open per `AGENTS.md`.

### 3.6 Server-Driven Pipes & Atomic Effects (`src/pipe.rs`, `src/effect.rs`) — **Operational Preview**
- **Implemented:** Managed `Forward`, `Enrich` (Reader → StateStore → Writer with freshness and miss/quarantine policies), and Event-Time/Ingest-Time `Window` Pipes (`COUNT`, `SUM`, `AVG`) with watermarks, grace windows, `MAX_LATE` late quarantine, `EMIT TO FEED` with revision markers, `LIMIT KEYS` (1–512), `LIMIT BYTES` (1–262,144), epoch-fenced compute leases, and RF3 atomic consume-declare-apply effect journals. Typed declaration + lifecycle APIs in all 6 SDKs.
- **Evidence:** `tests/pipe_driver.rs`, `scripts/test-pipe-forward.py`, `test-enrich-pipe.py`, `test-window-pipe.py`, `test-window-pipe-4n.py`.
- **Gaps:** Window panes are fixed tumbling cells (`WINDOW/16`), not exact sliding `(t - d, t]` boundaries; `MIN`/`MAX`, stream-to-stream joins, session windows, and cross-Feed event-time retractions remain v2 backlog.

### 3.7 Schema Registry (`whitewater.schema.registry` in 6 SDKs + catalog `FeedSchema`) — **Operational Preview**
- **Implemented:** All six SDKs ship a `SchemaRegistry` backed by Whitewater's replicated `whitewater.schema.registry` StateStore supporting JSON Schema, Avro, and Protobuf, all 7 compatibility modes (`NONE`, `BACKWARD`, `FORWARD`, `FULL`, and `*_TRANSITIVE`), cross-Domain read-only schema linking, and automatic client-side validation on writes. Server Control Plane persists `SET SCHEMA` / `CLEAR SCHEMA` metadata (`FeedSchema`).
- **Evidence:** Per-SDK `SchemaRegistry` unit suites and runnable `WorkWithSchemas` examples across all 6 repos.
- **Gaps:** `src/api.rs` (`writer_session_append`, `writer_batch_append`, `state_store_mutate`) does **not** validate payloads at server admission — raw HTTP callers or unconfigured clients can bypass client-side validation. Build-time typed client codegen is not yet built.

### 3.8 History Policy, Tiering, Encryption, Legal Holds & Crypto-Erasure (`src/active_range/tier.rs`, `src/control.rs`) — **Operational Preview (2 GA Gaps)**
- **Implemented:** Domain/Feed-inherited History Policies (`expire_after_ns`, `max_retained_bytes`, `tier_after_ns`) with automated background retention sweep, `SET LEGAL HOLD` / `DROP LEGAL HOLD` fencing deletion and drop, `CREATE FEED ... ENCRYPTED` (seal-time ChaCha20-Poly1305 AEAD ciphertext byte-identical across RF3 replicas), `ERASE FEED` key destruction + history purge, typed builders in all 6 SDKs, and BLAKE3-verified sealed-segment tiering behind the `ObjectStore` trait (`FileSystemObjectStore`).
- **Evidence:** `src/active_range/store.rs` encryption/erasure unit suite, `scripts/test-tiered-upload.py`, WCL & SDK builder tests.
- **GA Gaps:**
  1. `src/control.rs:67–75` explicitly documents a `PROTOTYPE LIMITATION`: 32-byte per-Feed DEKs replicate in plaintext hex inside Control Plane catalog JSON on every voter — **no KMS/HSM envelope wrapping or key rotation yet**.
  2. `src/active_range/tier.rs` ships only `FileSystemObjectStore` — **no native S3 HTTP/SDK client in `Cargo.toml` yet**.

### 3.9 Cross-Cluster DR: Riverbed Links & Distributaries (`src/distributary.rs`) — **Operational Preview**
- **Implemented:** Built-in managed pull replication across Riverbeds for both Feeds (preserving Key, `event_time_ns`, Metadata, and zero duplicates across restarts/failover) and manual StateStore journals (`CREATE DISTRIBUTARY ... STATE-STORE ...`), epoch-fenced lease failover, and numeric lag reporting.
- **Evidence:** `scripts/test-distributary.py` (200 records, 0 duplicates, lease-owner kill + range-owner kill + manual StateStore shipping with zero lag after resume).

### 3.10 Security, Transport TLS/mTLS, RBAC & Audit (`src/api.rs`, `src/config.rs`, `src/main.rs`) — **Operational Preview (1 GA Blocker)**
- **Implemented:** Certificate-pinned inter-Node mTLS is the **boot default** (`WHITEWATER_INTERNAL_TRANSPORT=mtls` — Node refuses to boot without certs unless `insecure` is explicitly opted in for local dev), isolating **all** `/internal/*` endpoints onto `internal_mtls_router`. Authenticated client APIs use scoped Bearer API keys (`Role`, `Grant`, `RevokeGrant`, `IssueApiKey`, `RevokeApiKey`, `EXPLAIN ACCESS`), audited via `AuditEvent` ring in Control Plane state, with body-size limits (`DefaultBodyLimit`) across routes.
- **Evidence:** `scripts/test-mtls-plane.py`, `auth-refused` conformance across all 6 SDKs, `src/config.rs` & `src/api.rs` auth tests.
- **GA Blocker:** `src/main.rs:1230–1244` binds the public client listener (`config.bind_addr`, port `7070`) with plain `TcpListener` + `axum::serve` (**no native client-facing TLS termination yet**). Production deployments must place a TLS-terminating reverse proxy / ingress / service mesh in front of port `7070` until native client TLS ships.

### 3.11 Backup, Restore, Upgrades & Runtime Operations (`src/backup.rs`, `Dockerfile`, `compose.mixed-version.yml`) — **Operational Preview (2 GA Blockers)**
- **Implemented:** Crash-consistent backup & restore (`POST /v1/admin/backup`, `manifest.json` with `catalog_schema_version` compatibility check), non-root minimal Debian container image (`Dockerfile`), `/health` with protocol version & hard limits, graceful `SIGTERM`/`SIGINT` shutdown, JSON structured logging (`tracing-subscriber`), disk-headroom placement exclusion (`test-disk-full.py`), and `wwctl` CLI.
- **Evidence:** `scripts/test-backup-restore.py`, `scripts/test-disk-full.py`, `scripts/test-mixed-version-upgrade.py`.
- **GA Blockers:**
  1. **No real `N-1 -> N` upgrade test yet:** `test-mixed-version-upgrade.py` defaults `WHITEWATER_OLD_IMAGE` to a re-tag of the current build because no previous release image is published.
  2. **No gated long-duration soak/chaos run:** `scripts/bench-soak.py` and `scripts/chaos_driver.py` exist, but no multi-hour memory/disk/recovery soak run is recorded or gated yet.

### 3.12 Role-Aware Autoscaling & Fleet Elasticity (`src/autoscale.rs`, `scripts/autoscaler.py`) — **Not Live / Preview Only**
- **Implemented:** Unit-tested `RoleAwareAutoscaler` policy (`src/autoscale.rs`, `POST /v1/admin/autoscale/evaluate`), external `scripts/autoscaler.py` scaffold, and rendezvous placement across registered storage Nodes (`test-storage-node-join.py`, `test-storage-drain.py`).
- **Gaps:** `GET /v1/node/metrics` does not expose `capabilities` / `role_pressure` / `safe_to_remove` fields that `scripts/autoscaler.py` expects; `/v1/admin/autoscale/evaluate` creates a fresh evaluator per call so sustained hysteresis never accumulates; nothing acts on decisions against an orchestrator; no live 5→8→5 or 12/24-Node cluster proofs exist yet.

### 3.13 Diagnostics, Demand Telemetry & MCP (`src/diagnostics.rs`, `src/mcp.rs`, `src/demand.rs`) — **Operational Preview**
- **Implemented:** Unified per-Feed/Reader/Subscription/Pipe/Index demand & hot-Key APIs (`/v1/admin/demand/*`), structured explanations/recommendations/signals (`/v1/admin/diagnostics/{explain,recommend,signals}`), 7-day rolling demand baseline ring, redacted support bundles (`/v1/admin/support-bundle`), policy-allowlisted human-approval action ledger, and **7 read-only MCP tools** on `POST /v1/mcp`.
- **Gaps:** No historical time-series or log/trace store (current snapshot evidence only), no Kubernetes/network correlation, and the adversarial/prompt-injection/tenant-isolation/outage Advisor suite (`tasks.md` L1766–1778) is not yet built.

### 3.14 Performance & Six-Language SDK Ecosystem (`docs/performance-testing.md`, `docs/sdk-support-matrix.md`) — **Operational Preview**
- **Implemented:** All 6 SDKs pass **22/22 live conformance + chaos scenarios** in CI, share identical Domain/Feed/Writer/Reader/Subscription/StateStore/Index/Pipe/HistoryPolicy/LegalHold/Erase/SchemaRegistry/FakeRiverbed abstractions, and exceed Kafka 3.8.0 in matched RF3 peak-protocol benchmarks (+18% to +85% writes, 4.0×–9.4× lower write p50, +2% to +109% temporary-fetch reads). Documented Java API (`IdiomaticBench`) delivers 89–103k rec/s writes and 198–250k rec/s verified ad-hoc binary reads.
- **Gaps:** Zero tagged GitHub Releases (`releases=[]` on all 7 repos); no published registry packages (crates.io, Maven Central, PyPI, npm, NuGet) or GHCR image; Python lacks an `asyncio` client; Go/.NET/Node/Python documented Writers still default to JSON appends instead of binary `FSA1`/`FSB1`; `LICENSE` files register as `NOASSERTION` on GitHub.

---

## 4. Specific Audit of `finnstream-website` Launch Readiness

Inspecting `finnstream-website/whitewater.html` and `finnstream-website/index.html` against the current Whitewater codebase and live GitHub API state surfaced **5 concrete items** to fix before changing the site's current `Open Source · In Testing` badge (`index.html:134`) / `Extensive testing underway` banner (`whitewater.html:54`) to a public-preview "Live / Ready to Run" posture:

| # | Issue on `finnstream-website` / GitHub | Exact Reality Verified Today | Required Fix Before Flipping Live |
|---|---|---|---|
| 1 | **All 6 SDK cards link to empty `/releases` pages** (`whitewater.html:82, 97, 112, 127, 142, 157`) | Live GitHub API confirms **all 7 repos** (`whitewater` + 6 SDKs) currently have **`releases=0` and `tags=[]`**. Every `Releases` button lands on an empty GitHub page. | Tag `v0.1.0` across all 7 repositories so `release.yml` publishes real GitHub Releases (binaries, GHCR image, SDK archives), or remove the dead `/releases` links until tagged. |
| 2 | **Outdated benchmark table undersells Whitewater writes** (`whitewater.html:348–377`) | `whitewater.html` still publishes old pre-optimization numbers (`16.5–17.1k rec/s — Kafka leads ~2×` single-pipeline write, `23.4–27.0k rec/s` matched fan-out write, `149–630 ms` write p50). In current `docs/performance-testing.md`, all 6 SDKs **beat Kafka 3.8.0 by +18% to +85% on writes** (Rust 191.8k peak / 898.1k summed) with **4.0×–9.4× lower write p50** (Rust 191–340 ms / 1,499 ms 6-test sum vs Kafka 1,204–1,557 ms / 8,218 ms sum), and documented Java API reaches 89–103k writes/s and 198–250k verified ad-hoc binary reads/s. | Replace lines 348–380 with the verified peak-protocol + documented-API table and methodology caveats from [docs/marketing-whitewater-vs-kafka.md](marketing-whitewater-vs-kafka.md) and [docs/performance-testing.md](performance-testing.md). |
| 3 | **Quickstart snippet omits `git clone` and shows `--scale node=5`** (`whitewater.html:400–406`, `index.html:322–324`) | Running `docker compose up --build -d` only works after cloning `https://github.com/osodevops/whitewater.git`; and live acceptance tests currently verify 3–4 Node topologies rather than 5+ Node live elasticity. | Include the `git clone https://github.com/osodevops/whitewater.git && cd whitewater` step (or publish `ghcr.io/osodevops/whitewater:v0.1.0`) and frame `--scale` as experimental until live 5→8→5 proofs land. |
| 4 | **GitHub `license=NOASSERTION` on all 7 repos** | Live GitHub API confirms all 7 public repos return `license=NOASSERTION`, which looks unpolished when visitors inspect the open-source repos linked from `finnstream-website`. | Normalize `LICENSE` files across all 7 repos to a clean standard SPDX template so GitHub shows the license badge cleanly. |
| 5 | **Status banner honesty** (`index.html:134`, `whitewater.html:54, 330`) | `finnstream-website` already wisely frames Whitewater as operational and undergoing testing; calling it **"Open-Source Public Preview (`v0.1.0`) — Ready to Run Locally & in Staging"** is 100% defensible once items 1–4 are done, whereas calling it **"Production Ready"** today would conflict with the 6 open GA gates in Section 5. | Update badge to **`Open Source · Public Preview (v0.1)`** after items 1–4; reserve **`Production Ready (v1.0)`** for Phase 2 completion. |

---

## 5. Two-Phase Path: Preview Launch Now, Production GA Next

### Phase 1 — Public Preview Launch (`v0.1.0` on `finnstream-website`)
*Goal: Honestly call Whitewater **"Open-Source Public Preview — Ready to Run Locally & in Staging"** with zero broken links or misleading claims.*

1. Tag and publish **`v0.1.0`** across `whitewater` and all 6 SDK repositories (triggers `release.yml` to populate GitHub Releases and container/binary artifacts).
2. Normalize `LICENSE` headers across all 7 repositories so GitHub detects the license cleanly.
3. Update `finnstream-website/whitewater.html` with the verified metrics, comparison table, and honest **Public Preview (`v0.1.0`)** badge & caveats from [docs/marketing-whitewater-vs-kafka.md](marketing-whitewater-vs-kafka.md).
4. Smoke-test the exact copy-paste Quickstart command from `whitewater.html` on a clean machine.

### Phase 2 — Production GA Gate (`v1.0.0`)
*Goal: Earn an unconditional **"Production Ready"** claim with zero known durability, security, or operational footguns.*

1. **Standalone Reader Progress & Catalog Bounding (`tasks.md` L1321, L1325):** Cut live `/v1/readers/{open,fetch,ack,close}` over from Control Plane `reader_frontiers` to the already-built RF3 `ReaderProgressCoordinator`, migrate existing frontiers, and bound/evict `applied_requests` safely across replicas.
2. **Native Client-Facing TLS (`src/main.rs`):** Bind `config.bind_addr` with native TLS (cert + key + hot reload) alongside the already-default pinned inter-Node mTLS, so production deployments are encrypted end-to-end without mandatory reverse-proxy workarounds.
3. **KMS/HSM DEK Envelope Wrapping (`src/control.rs:67–75`):** Remove plaintext hex DEK storage in Control Plane catalog JSON in favor of envelope encryption + key rotation.
4. **Real `N-1 -> N` Upgrade Gate (`tasks.md` L1848):** Pin `WHITEWATER_OLD_IMAGE` in CI to the published `v0.1.0` image so every PR proves genuine mixed-version rolling upgrades across persistent volumes.
5. **Recorded Soak & Chaos Evidence (`tasks.md` L1736):** Run and archive a multi-hour mixed-workload soak (`bench-soak.py` + `chaos_driver.py`) verifying bounded RSS/disk, zero data loss, and steady latency.
6. **Production Feature Completions (claim-dependent):**
   - Native S3 `ObjectStore` backend (`src/active_range/tier.rs`) before advertising S3 tiering.
   - Server-side schema validation at `writer_*_append` / `state_store_mutate` admission (`src/api.rs`) before advertising server-enforced schemas.
   - Default binary `FSA1`/`FSB1` appends in Go, .NET, Node.js, and Python SDKs + Python `asyncio` client (`tasks.md` L1665).
   - Live role-aware autoscaling metrics/actuation + 5→8→5 and 12/24-Node fleet proofs (`tasks.md` L1495–1521) before advertising autonomous elasticity at scale.
