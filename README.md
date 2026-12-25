# Whitewater

Whitewater is a clean-sheet distributed database and partitionless streaming platform built around `riverbed -> domain -> feed -> key -> cursor -> subscription`. Applications do not create or manage partitions.

Design documents:

- [Staging deployment guide (`compose.staging.yml`)](docs/staging-deployment.md)
- [Production readiness review & launch assessment](docs/production-readiness-review.md)
- [Security policy](SECURITY.md) & [Changelog](CHANGELOG.md)
- [Marketing overview & Kafka comparison](docs/marketing-whitewater-vs-kafka.md)
- [Performance benchmarks vs. Apache Kafka](docs/performance-testing.md)
- [Six-language SDK support matrix](docs/sdk-support-matrix.md)
- [Living tasks and milestones](docs/tasks.md)
- [Active Range replication contract](docs/active-range-replication.md)
- [Sequence diagrams for writes, reads, retries, ownership, and Readers](docs/sequence-diagrams.md)
- [Whitewater skills and contribution map](skills.md)
- [Kafka pain points Whitewater must address](docs/kafka-pain-points.md)
- [Why Whitewater and Kafka equivalents](docs/why-whitewater.md)
- [Kafka partitions versus Whitewater Active Ranges](docs/why-whitewater.md#kafka-partitions-versus-whitewater-active-ranges)
- [Core Index storage contract and proposed Fjall key layout](docs/why-whitewater.md#index-storage-contract-and-fjall-layout)
- [Whitewater Streams and cross-language client contract](docs/streams-clients.md)
- [Humane operational and developer experience](docs/operational-experience.md)
- [Proposed Whitewater Operations Advisor](docs/operations-advisor.md)
- [Reddit community introduction and pinned launch post](docs/reddit-whitewater-streams-introduction.md)
- [Lessons retained from Apache Kafka source](docs/kafka-source-lessons.md)
- [Authenticated Whitewater Admin API v1](docs/admin-api.md)
- [Three-Node replicated Control Plane](docs/control-plane.md)
- [Whitewater Control Language v0](docs/wcl.md)
- [Whitewater architecture](docs/kafka-successor-architecture.md)

This repository contains the Whitewater Rust server (`whitewater`), CLI (`wwctl`), OpenRaft Control Plane, replicated Active Range storage engine, StateStore/Index/Pipe runtimes, and cross-language conformance suite:

- **Replicated Active Range storage:** Checksummed binary append log (BLAKE3/CRC32, optional LZ4), strict per-append `fsync` by default (configurable interval), committed segment rotation, torn-tail recovery, corrupt-replica quarantine, owner-side concurrent RF3 replication with fixed 2-of-3 durable frame + `CommitPosition` evidence, automatic owner-failure recovery, and restarted-replica catch-up
- **Online range lifecycle:** Live manual/auto-split, cold merge, rollback, follower movement, owner movement, and storage Node join/drain — invisible behind opaque Feed-scoped Cursors
- **OpenRaft Control Plane:** 3-voter majority commit with snapshot sidecar persistence, leader election, follower forwarding, online learner catch-up, quorum-safe voter replacement, and audited RBAC (`Role`, `Grant`, `IssueApiKey`, `RevokeApiKey`)
- **Readers & rebalance-free Subscriptions:** Named Subscriptions and standalone `FeedReader` sessions backed by RF3 Fjall progress shards (`ReaderProgressCoordinator`), incremental epoch-fenced work leases (`join`, `claim`, `renew`, `release`, `transfer`, `seek`), `DELIVERY DELAY`, `MAX DELIVERY ATTEMPTS ... THEN QUARANTINE|SKIP`, piggybacked `fetchAndAck`, bounded exact-key/event-time/Metadata search, and cursor lookup
- **First-class RF3 StateStores & Secondary Indexes:** Feed-derived and manual StateStores with primary-key lookups, unique and non-unique secondary indexes (`exact`, `prefix`, `range`), applied-Cursor freshness, and shadow rebuilds
- **Server-driven Pipes & atomic effects:** Managed `Forward`, `Enrich`, and Event-Time `Window` (`COUNT`, `SUM`, `AVG` with watermarks, grace, `MAX_LATE`, `EMIT TO FEED`, `LIMIT KEYS`, `LIMIT BYTES`) running on epoch-fenced compute leases with atomic consume-declare-apply effects
- **Lifecycle, compliance & DR:** Domain/Feed-inherited History Policies (`expire_after_ns`, `max_retained_bytes`, `tier_after_ns`), Legal Holds, per-Feed ChaCha20-Poly1305 encryption with KMS envelope-wrapped DEKs (`LocalKeyringProvider` / `HttpKmsProvider` + `ROTATE ENCRYPTION KEYS`) and instant `ERASE FEED` crypto-shredding, `ObjectStore` tiering (native AWS SigV4 S3 + `FileSystemObjectStore`), crash-consistent backups, and built-in cross-cluster **Riverbed Links & Distributaries** (Feeds and manual StateStores)
- **Security & diagnostics:** Native client-facing TLS (`tokio-rustls` HTTP/1.1 + HTTP/2 with hot cert reload) alongside certificate-pinned inter-Node mTLS as the boot default (`WHITEWATER_INTERNAL_TRANSPORT=mtls`, isolating all `/internal/*` routes on a dedicated mTLS listener), server-side schema admission (`src/schema.rs`), unified demand/hot-key telemetry, persistent role-aware autoscaling evaluation, redacted support bundles, and 7 read-only MCP diagnostic tools (`/v1/mcp`)
- **Six equal official SDKs:** Rust, Java, Go, C#/.NET, Node.js/TypeScript, and Python (sync + native `asyncio` `AsyncWhitewaterClient`) — all defaulting to binary `FSA1`/`FSB1` appends with `x-whitewater-route-epoch` refresh and optional custom TLS CA support, passing 22/22 live conformance + chaos scenarios in CI, with built-in Schema Registry (`whitewater.schema.registry` supporting JSON Schema, Avro, and Protobuf)

**Status & honest boundaries:** All 6 Phase 2 GA engineering gates are implemented and verified across 861 Rust tests and 37 live Docker acceptance scripts across 9 CI lanes (including true `N-1 -> N` rolling upgrades and 6-SDK live conformance + chaos), plus an archived soak/chaos gate run (`docs/soak-chaos-report.md`) and scheduled multi-hour soak CI workflow (`.github/workflows/soak.yml`). Review [docs/production-readiness-review.md](docs/production-readiness-review.md) and [docs/tasks.md](docs/tasks.md) before cutting `v1.0.0` release tags (multi-hour scheduled soak soak-in on CI, live multi-host 12/24-Node Docker cluster proofs beyond the integration fleet suite, exact sliding window panes, and publishing tagged release artifacts remain the final release-cut steps).

## Run a development Riverbed

A supported Riverbed always has at least three Nodes. The standard development setup publishes Nodes on ports `7071`, `7072`, and `7073`:

```bash
docker compose up --build -d
curl http://localhost:7071/health
```

For arbitrary scale, Compose assigns each replica a random published host port while Nodes communicate over port `7070` on the internal network:

```bash
docker compose -f compose.cluster.yml up --build -d --scale node=5
docker compose -f compose.cluster.yml ps
```

Windows helper:

```powershell
./scripts/cluster.ps1 up 5
./scripts/cluster.ps1 smoke 5
./scripts/cluster.ps1 scale 8
./scripts/cluster.ps1 smoke 8
./scripts/cluster.ps1 down
```

Linux/macOS helper:

```bash
./scripts/cluster.sh up 5
./scripts/cluster.sh smoke 5
./scripts/cluster.sh scale 8
./scripts/cluster.sh down
```

Every replica resolves the `node:7070` service DNS record, joins discovered peers, exchanges known addresses, sends heartbeats, and removes members that stop responding.

## Slow automatic scaling

Nodes expose cumulative demand and storage-safety telemetry. The host-side controller samples all replicas, asks a node for a stateful hysteresis recommendation, and changes the Compose replica count by one node at a time.

```powershell
./scripts/cluster.ps1 autoscale -MinNodes 3 -MaxNodes 12
```

Defaults require approximately one minute of sustained high pressure before adding a node, five minutes of sustained low pressure before considering removal, and a two-minute cooldown after each action. Thresholds and sample windows are configurable parameters.

Scale-in is blocked unless the highest-index Compose replica reports `safe_to_remove`. In this prototype that means the node has no records. Once replicated active ranges and draining exist, this signal will represent completed ownership transfer and verified durable replicas. Scaling out currently proves orchestration and membership behavior; it does not redistribute existing streams yet.

The autoscaler runs outside data nodes, so the nodes do not receive Docker socket access.

## Whitewater Control Language

The authenticated Admin API is the product boundary; WCL, UIs, Operators, SDKs, MCP, and the CLI are replaceable front ends. Start the installed local API-only shell with:

```text
wcl-cli
```

It reads `WHITEWATER_API_KEY` and `WHITEWATER_ENDPOINTS`, or securely prompts for a missing key. The Rust `wwctl` frontend remains available from Cargo and inside the Docker image.

```text
whitewater> CREATE DOMAIN orders;
whitewater> CREATE FEED orders.created;
whitewater> SHOW FEEDS;
```

`CREATE SPACE` and the other older Space WCL forms remain aliases for the same Domain. Existing `space_id` JSON fields and persisted identities are unchanged for compatibility.

Write through a durable Writer session without managing sequence or topology internals:

```bash
wwctl write --writer checkout --session-epoch 1 --key order-123 --payload '{"status":"created"}'
```

Use `--payload-file`, `--payload-stdin`, `--payload-base64`, repeated `--metadata name=base64`, `--event-time-ns`, and `--request-id` for binary and retry-safe workflows.

Read committed records with a temporary Reader:

```bash
wwctl read --feed orders.events --tail --limit 10
wwctl read --feed orders.events --new-only
wwctl read --feed orders.events --after "$CURSOR" --wait 30000 --payload-only
```

Or call the controller directly:

```bash
curl -X POST http://localhost:7071/v1/admin/wcl \
  -H 'authorization: Bearer whitewater-local-development-admin-key' \
  -H 'content-type: application/json' \
  -d '{"script":"SHOW FEEDS;"}'
```

All administrative commands pass through the authenticated Admin API. Clients may submit WCL to `/v1/admin/wcl` or typed commands to `/v1/admin/commands`. See the [Admin API](docs/admin-api.md) and [Whitewater Control Language v0](docs/wcl.md). The Compose key shown above is a public local-development credential; override `WHITEWATER_ADMIN_API_KEY` outside local testing.

## API examples

Create a Feed using the current prototype endpoint:

```bash
curl -X POST http://localhost:7070/v1/streams \
  -H 'content-type: application/json' \
  -d '{"name":"/orders/europe"}'
```

Append bytes using base64:

```bash
curl -X POST http://localhost:7070/v1/records \
  -H 'content-type: application/json' \
  -d '{
    "stream":"/orders/europe",
    "producer_id":"d2719d72-9f39-49c8-a5a4-1ea846941bad",
    "sequence":1,
    "event_time_ns":"1700000000123456789",
    "key_base64":"Y3VzdG9tZXItMTIz",
    "payload_base64":"eyJvcmRlcklkIjoiQS0xIn0=",
    "metadata_base64":{}
  }'
```

Read from the beginning:

```bash
curl 'http://localhost:7070/v1/records?stream=%2Forders%2Feurope&limit=100'
```

Continue after an opaque Cursor by adding `&after=<cursor>`. Each Reader can retain and seek with its own Cursor independently; reading does not modify another Reader's position. Durable named Subscription checkpoints will be stored by the replicated control plane in a later phase.

Responses expose nanosecond-resolution `event_time_ns` and `ingest_time_ns` as decimal strings so JavaScript clients do not lose 64-bit precision. The binary record format stores signed `i64` values. The prototype still accepts legacy numeric `timestamp_ms` input and converts it to nanoseconds, but emits only nanosecond fields.

Inspect membership and node pressure:

```bash
curl http://localhost:7070/v1/cluster/members
curl http://localhost:7070/v1/node/metrics
```

The stateful recommendation endpoint is used by the host controller:

```bash
curl -X POST http://localhost:7070/v1/cluster/autoscale/recommend \
  -H 'content-type: application/json' \
  -d '{
    "policy":{"min_nodes":3,"max_nodes":12,"scale_out_threshold":0.75,"scale_in_threshold":0.2,"scale_out_samples":6,"scale_in_samples":30,"cooldown_samples":12},
    "pressure":0.82,
    "removable_nodes":0
  }'
```

## Development

With Rust installed:

```bash
cargo fmt --check
cargo clippy --all-targets --all-features -- -D warnings
cargo test --all-targets
```

For the complete live acceptance/fault gate, use the separate `compose.verify.yml` Riverbed (ports 7371–7373) rather than restarting the standard development Riverbed. Set `COMPOSE_FILE=compose.verify.yml` and `WHITEWATER_TEST_BASE_PORT=7371` in the shell running the default three-Node scripts; on PowerShell use `$env:COMPOSE_FILE` and `$env:WHITEWATER_TEST_BASE_PORT`. Run the scripts sequentially:

```bash
export COMPOSE_FILE=compose.verify.yml WHITEWATER_TEST_BASE_PORT=7371
docker compose up --build -d
python scripts/test-m111-fault-suite.py
python scripts/test-m2-writer-session.py
python scripts/test-m3-reader-session.py
python scripts/test-m4-live-split.py
python scripts/test-m4-auto-split.py
docker compose stop
python scripts/test-m4-follower-move.py
python scripts/test-m4-cross-node-read.py
python scripts/test-m4-owner-move.py
```

The M1.11 suite runs M1.7, M1.9, and M1.10 and restarts the isolated Riverbed; auto-split force-recreates it with test thresholds and restores defaults. The M4 movement and cross-Node read scripts start and stop their own projects without deleting volumes. `docker compose stop` above only stops the isolated verification Riverbed. Never point these scripts at a Riverbed containing user data.

Without a host Rust toolchain:

```bash
docker run --rm -v "$PWD:/workspace" -w /workspace rust:1.90-bookworm cargo test --all-targets
```

## License

Apache-2.0 — Copyright 2026 Finnstream Oy. See [LICENSE](LICENSE).
