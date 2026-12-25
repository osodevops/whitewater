# Whitewater: Partition-Free Event Streaming and Queryable State, Written in Rust

> **Stop sizing partitions, babysitting consumer rebalances, and bolting databases onto your message broker.** Whitewater is a clean-sheet Apache Kafka alternative written in Rust — combining immutable, durable event Feeds, built-in replicated StateStores with Secondary Indexes, native Schema Registry, server-driven Pipes, and six equal SDKs under one simple model:
>
> `riverbed -> domain -> feed -> key -> cursor -> subscription`

---

## Why teams leave Kafka's operational model behind

Apache Kafka proved that a durable append-only log belongs at the center of distributed architecture. It also made every application team inherit its storage topology: partition counts chosen years too early, consumer-group rebalance pauses, compacted topics masquerading as databases, JVM garbage-collection tuning, separate Schema Registry and MirrorMaker clusters, and a flagship stream-processing library restricted to the JVM.

**Whitewater keeps what Kafka got right — durable sequential logs, replay, and decoupled producers and consumers — and removes the physical coupling from the application contract:**

1. **Zero public partitions.** Create a Feed and write by business Key. Ordering is guaranteed per `(Feed, Key)`. Underneath, internal Active Ranges split, merge, and move across Nodes behind opaque Cursors — no partition arithmetic, no repartitioning migrations, and no co-partitioning plans.
2. **Durable by default, not by configuration folklore.** Every Riverbed runs a 3-Node minimum with fixed RF3 replication, 2-of-3 quorum commit evidence, BLAKE3 checksums, strict `fsync` before acknowledgement by default, idempotent `request_id` deduplication, torn-tail recovery, and certificate-pinned inter-Node mTLS enabled by default. There is no `acks=1` or `min.insync.replicas=1` footgun.
3. **Faster under matched RF3 durability — written in Rust.** One static Rust Node binary with zero JVM heap or GC tuning. In matched 3-Node RF3 quorum benchmarks against Apache Kafka 3.8.0 (300,000 × 1 KiB records, 16 writers, batch 512), all six Whitewater SDK peak harnesses outperform Kafka on write throughput (**+18% to +85%**, Rust #1 at **191.8k rec/s** peak / **898.1k rec/s** 6-test sum), write p50 latency (**4.0× to 9.4× lower**), and ad-hoc read throughput (**+2% to +109%**). See [Performance Testing](performance-testing.md) for both the peak-protocol suite and the out-of-the-box documented Java API baseline.
4. **Database-like StateStores & Secondary Indexes — zero compacted topics.** Feeds stay strictly immutable append-only history governed by explicit History Policies, Legal Holds, and cryptographic `ERASE FEED`. Current queryable state lives in first-class, RF3-replicated **StateStores** (Feed-derived or manual) with primary-key lookups, unique and non-unique **Secondary Indexes** (`exact`, `prefix`, and `range` queries), and applied-Cursor freshness evidence — no compacted topics, no changelog topics, and no local RocksDB state to restore.
5. **No consumer-group rebalance storms — plus built-in retries, delays, and quarantine.** Named **Subscriptions** use RF3-sharded progress and small, epoch-fenced incremental work leases (`join`, `claim`, `renew`, `release`, `transfer`). Adding, removing, or losing a worker moves only the affected leases without pausing healthy consumers. Declare `DELIVERY DELAY <dur>` and `MAX DELIVERY ATTEMPTS <n> THEN QUARANTINE|SKIP` directly on the Subscription instead of maintaining DIY retry and DLQ topics.
6. **Built-in Schema Registry without another cluster.** All six SDKs include a native Schema Registry backed by Whitewater's own replicated `whitewater.schema.registry` StateStore — supporting **JSON Schema, Avro, and Protobuf**, all 7 compatibility modes (`NONE`, `BACKWARD`, `FORWARD`, `FULL`, and `*_TRANSITIVE`), cross-Domain read-only schema linking, client-side validation on writes, and catalog `SET SCHEMA` metadata.
7. **Six equal SDKs, not one JVM runtime and five thin clients.** Rust, Java, Go, C#/.NET, Node.js/TypeScript, and Python all pass the same **22/22 live conformance scenarios** (including restart, owner-loss, two-Node outage, and network-partition chaos fixtures) in CI. Forward, Enrich, and Event-Time Window Pipes (`COUNT`, `SUM`, `AVG` with watermarks, grace windows, `MAX_LATE`, `EMIT TO FEED`, and `LIMIT KEYS` / `LIMIT BYTES`) run on the Riverbed with identical semantics from every language.
8. **Built-in cross-cluster replication, backup/restore, and AI-ready diagnostics.** Native **Riverbed Links & Distributaries** replicate both Feeds and manual StateStores across clusters with numeric lag reporting. Integrated Control Plane (OpenRaft with online learner catch-up and voter replacement), crash-consistent backups, redacted support bundles, and a read-only **Model Context Protocol (`/v1/mcp`)** diagnostic surface ship inside the same binary.

---

## Whitewater vs. Apache Kafka — Side-by-Side Comparison

| Dimension | Apache Kafka (3.8+ KRaft + Ecosystem) | Whitewater (Single Rust Platform) |
|---|---|---|
| **Runtime & Footprint** | JVM-based brokers & controllers; requires JVM heap, GC, and page-cache tuning. | **Single native Rust binary** (`whitewater`); no JVM, no GC pauses, one unified Node process. |
| **Public Data Model** | `cluster -> topic -> partition -> offset -> consumer group` (flat global topic namespace). | **`riverbed -> domain -> feed -> key -> cursor -> subscription`** (Domains own Feeds, Stores, Indexes, Pipes, and policies). |
| **Partitions & Scaling** | Fixed partition counts chosen up front; increasing partitions changes key hashing; shrinking is not supported; reassignments move large partitions manually. | **Zero public partitions.** Ordering is per `(Feed, Key)`. Internal Active Ranges split, auto-split, merge, and move followers/owners behind opaque Cursors. |
| **Progress & Replay** | Client/group tracks `(topic, partition, offset)` tuples coupled to physical layout. | **Opaque Feed-scoped Cursors** survive internal range splits, merges, and owner moves. Built-in `SEEK SUBSCRIPTION` (`BEGINNING`, `NOW`, `TIMESTAMP`, `CURSOR`), cursor lookup, and exact-key/event-time/Metadata bounded search. |
| **Durability Defaults** | Configurable per broker/topic/producer (`acks`, `rf`, `min.insync.replicas`, `unclean.leader.election`); misconfiguration can silently lose acknowledged data. | **Fixed RF3 baseline with 2-of-3 quorum commit evidence**, BLAKE3 checksums, strict `fsync` before ack by default, idempotent `request_id` + per-Key sequence fencing, torn-tail recovery, and corrupt-replica quarantine. |
| **Inter-Node Security** | Configurable plaintext, TLS, mTLS, SASL, and ACL matrices across listeners. | **Certificate-pinned inter-Node mTLS is the boot default** (all `/internal/*` routes isolated on a dedicated mTLS listener); scoped Bearer API keys with Domain/Feed RBAC on client endpoints. *(Native client-facing TLS termination is on the roadmap; use a TLS ingress/proxy today.)* |
| **Consumer Parallelism & Rebalances** | Consumer groups assign partitions to members; membership changes or slow polls trigger group rebalances (mitigated, not eliminated, by cooperative/KIP-848 protocols). | **Rebalance-free Subscriptions.** Workers claim, renew, release, and transfer small epoch-fenced leases backed by RF3 progress shards; unrelated workers keep running uninterrupted. |
| **Retries, Delay & Poison Events** | No native per-record delay or DLQ; teams build chains of retry topics (`*.retry.5s`), DLQ topics, and forwarding services. | **First-class Subscription policies:** `DELIVERY DELAY <dur>` and `MAX DELIVERY ATTEMPTS <n> THEN QUARANTINE\|SKIP` with durable, queryable `quarantined` and `skipped` evidence. |
| **Compacted Topics vs. Current State** | `cleanup.policy=compact` rewrites log segments to approximate latest key state, mutating history; secondary lookups require external DBs. | **No compacted topics.** Feeds are strictly immutable append-only history; current queryable state lives in dedicated **RF3 StateStores & Secondary Indexes**. |
| **Database-Like Queries** | Sequential offset/time reads only; point lookups and secondary queries require Kafka Streams + RocksDB or exporting to Postgres/Redis/Elasticsearch. | **Built-in RF3 StateStores** (Feed-derived or manual) with primary-key `get`, unique & non-unique **Secondary Indexes** (`get_by` exact/prefix/range), bounded iteration, and applied-Cursor freshness. |
| **Stream Processing & Co-Partitioning** | **Kafka Streams** is JVM-only and requires co-partitioned topics, local RocksDB stores, and changelog topics; non-JVM teams add Flink/ksqlDB or build custom consumers. | **Server-driven Pipes** (`Forward`, `Enrich`, and Event-Time `Window` with `COUNT`/`SUM`/`AVG`, watermarks, grace, `MAX_LATE`, `EMIT TO FEED`, `LIMIT KEYS`/`LIMIT BYTES`) — no co-partitioning, identical from all 6 SDKs. |
| **Language SDK Parity** | Official Java client + Java-only Kafka Streams; non-JVM clients (`librdkafka`, `kafkajs`, `franz-go`, etc.) vary in semantics and lack native stateful processing. | **6 aligned official SDKs** (Rust, Java, Go, C#/.NET, Node.js/TypeScript, Python), all passing **22/22 live conformance & chaos scenarios** with identical Writer, Reader, Subscription, StateStore, Index, Pipe, WCL, and in-memory test-double (`FakeRiverbed`/`testkit`) contracts. |
| **Schema Management** | Separate Schema Registry cluster (Confluent / Apicurio) with independent HA, storage, auth, and serializer wiring. | **Built-in `whitewater.schema.registry` StateStore** across all 6 SDKs (JSON Schema, Avro, Protobuf, 7 compatibility modes, cross-Domain linking, client-side write validation) plus catalog `SET SCHEMA` metadata. *(Server-side append admission & codegen are on the roadmap.)* |
| **Retention, Compliance & Erasure** | Time/size log deletion (`retention.ms`/`bytes`); GDPR erasure requires compaction tombstones or rebuilding topics; no native Legal Holds. | **Domain/Feed-inherited History Policies** (`expire_after_ns`, `max_retained_bytes`, `tier_after_ns`), **Legal Holds** that fence deletion/drop, and per-Feed ChaCha20-Poly1305 DEK encryption with instant **`ERASE FEED`** crypto-shredding. |
| **Cross-Cluster DR** | Separate **MirrorMaker 2** deployment with consumer-offset translation and separate Connect cluster management. | **Built-in Riverbed Links & Distributaries** pull Feeds and manual StateStore journals across clusters with lease failover, zero duplicates, and numeric lag reporting. |
| **Operations, Control & AI Diagnostics** | Split CLI tools (`kafka-topics`, `kafka-configs`, `kafka-consumer-groups`, `kafka-reassign-partitions`), JMX metrics, and external monitoring. | One typed **Admin API + WCL (`wwctl`)**, unified demand/hot-key telemetry, crash-consistent backups, redacted support bundles, and **7 built-in read-only MCP diagnostic tools (`/v1/mcp`)**. |
| **Write Throughput** *(3-Node RF3, 300k × 1 KiB, 16w, batch 512)* | 77.4k–90.5k rec/s (486.3k 6-test sum, Java client; `acks=all`, `min.insync.replicas=2`). | **Peak harnesses (all 6 SDKs):** 97.2k–191.8k rec/s (**+18% to +85%** summed; Rust #1 at **898.1k**).<br>**Documented Java API (`IdiomaticBench`):** **89k–103k rec/s** (8w, binary default). |
| **Write p50 Latency** *(same benchmark)* | 1,204–1,557 ms (8,218 ms 6-test sum). | **Peak harnesses:** **117–446 ms** (**4.0× to 9.4× lower** across all 6 SDKs). |
| **Read Throughput** *(same benchmark)* | 273.1k–343.3k rec/s (1,863.4k 6-test sum). | **Peak harnesses (ad-hoc fetch):** **+2% to +109%** (Rust **535k–670k rec/s** with full CRC32 + decode).<br>**Documented Java API:** **198k–250k rec/s** verified ad-hoc binary reads; **12k rec/s** (page 1,000) to **72k rec/s** (page 10,000) on durable `FeedReader`s. |

---

## Benchmarks: Peak Protocol vs. Out-of-the-Box Application API

Whitewater publishes **both** sets of measurements openly in [docs/performance-testing.md](performance-testing.md) so teams know what the wire engine sustains *and* what a standard application gets out of the box:

- **Matched RF3 peak-protocol harnesses (3-Node Docker, 300k × 1 KiB, 16 writers, batch 512, Raw & 100ms fsync):**
  - **Rust:** **898.1k rec/s** summed writes (**+85%** vs. Kafka's 486.3k; peaking at **191.8k rec/s** on 3 ranges), **5.5× lower** write p50, and **3,646.8k rec/s** summed reads (**+96%** vs. Kafka's 1,863.4k) with full per-record CRC32 verification and decoding.
  - **Go, Python, Java, Node.js, .NET:** all beat Kafka on summed writes (**+18% to +56%**), write p50 (**4.0× to 9.4× lower**), and temporary-fetch reads (**+2% to +109%**).
- **Documented Java application API (`examples/IdiomaticBench.java`, full CRC32 + decode, default binary appends):**
  - **Writes:** **89k–103k rec/s** (8 writers, batch 256).
  - **Ad-hoc verified binary reads (`feed.fetchBinary`):** **198k–250k rec/s**.
  - **Durable `FeedReader.fetchAndAck()`:** **11.7k–11.9k rec/s** at the default 1,000-record page size, scaling to **52.6k–72.2k rec/s** at 10,000-record pages (currently bounded by Control Plane progress commits; see transparency notes below).

---

## Honest Pre-1.0 Boundaries (What Is Still on the Roadmap)

Whitewater distinguishes verified capabilities from work in progress. Before deploying to production, note these open items tracked in [docs/tasks.md](tasks.md):

- **Standalone Reader progress & catalog growth:** Named Subscriptions already use RF3 Fjall progress shards, but standalone `FeedReader` progress still commits through the Control Plane catalog (`applied_requests` is currently unbounded). The RF3 Reader-progress shard engine is built and unit-tested, awaiting live API wiring.
- **Transport & key-management hardening:** Inter-Node pinned mTLS is the boot default, while the client-facing HTTP port currently expects TLS termination at a reverse proxy/ingress. Per-Feed DEKs currently replicate in Control Plane catalog state rather than KMS/HSM envelope wrapping.
- **Tiering backend:** Sealed-segment tiering ships behind an `ObjectStore` trait with a verified `FileSystemObjectStore`; a native S3 HTTP/SDK backend is still to be added.
- **Live cluster autoscaling & large-fleet proofs:** Role-aware autoscaling policies (`src/autoscale.rs`) are unit-tested, but live metrics wiring, orchestrator actuation, and 5→8→5 / 12- and 24-Node live cluster proofs remain open (live CI currently exercises 3- and 4-Node Riverbeds).
- **Schema admission & SDK polish:** Schema validation runs client-side in all 6 SDKs today; server-side append admission enforcement and build-time typed codegen remain on the roadmap. Java and Rust default to binary appends (Go/.NET/Node/Python still default to JSON on the documented Writer path), Python is synchronous-only (`asyncio` pending), and packages are pre-release from source (not yet published to crates.io/Maven/PyPI/npm/NuGet).
- **Upgrades, soak & v2 Pipes:** Mixed-version CI currently exercises rolling restarts of the same build until a published `N-1` image exists; long-duration soak/chaos runs, exact sliding `(t - d, t]` window boundaries (panes are tumbling cells today), stream-to-stream joins, and session windows remain open.

---

## Get Started in 60 Seconds

Start a standard three-Node RF3 Riverbed locally with Docker Compose:

```bash
docker compose up --build -d
curl http://localhost:7071/health
```

Create a Domain, a partition-free Feed, and a replicated StateStore with a secondary index via `wwctl` or any of the six SDKs:

```sql
CREATE DOMAIN commerce;
CREATE FEED commerce.orders;
DEFINE STATESTORE commerce.customers KEYS email;
```

**Further reading:**
- [Why Whitewater](why-whitewater.md) — Architectural rationale and terminology
- [Performance Testing](performance-testing.md) — Full benchmark methodology and tables
- [SDK Support Matrix](sdk-support-matrix.md) — 6-language live conformance matrix
- [Whitewater Control Language (WCL)](wcl.md) — Complete command reference
- [Production Readiness Review](production-readiness-review.md) — Detailed subsystem code audit and Preview vs. GA launch decision
- [Living Task Tracker](tasks.md) — Honest milestone and delivery status
