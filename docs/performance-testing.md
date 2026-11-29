# Performance Testing — Whitewater vs. Apache Kafka 3.8.0

This document defines the reproducible benchmark methodology and measured
head-to-head results comparing **Apache Kafka 3.8.0** and **Whitewater** under
matched resilience guarantees, identical hardware isolation, and three client
stacks:

1. **Kafka (Java SDK)** — `org.apache.kafka:kafka-clients:3.8.0` (`benchmarks/kafka-sdk/src/main/java/BenchKafka.java`)
2. **Whitewater (Java SDK)** — `dev.whitewater:whitewater-client` (`whitewater-java/examples/BenchFeed.java`)
3. **Whitewater (Rust SDK)** — `whitewater` crate (`whitewater-rust/examples/bench_feed.rs`)

---

## 1. Matched Resilience & Workload Contract

Every benchmark runs one cluster at a time on the same host (3-Node Docker
Riverbed or 3-broker KRaft cluster, 16 vCPUs visible inside the Linux VM), with
`docker compose down -v` destroying all containers and volumes between runs.

| Parameter | Kafka 3.8.0 (configured to Whitewater resilience) | Whitewater |
|---|---|---|
| **Cluster topology** | 3 combined KRaft brokers (`compose.kafka.yml`) | 3 Control/Storage Nodes (`compose.verify.yml`) |
| **Replication factor** | `replication.factor = 3` | RF3 per Active Range (3 active replicas) |
| **Commit quorum** | `acks = all`, `min.insync.replicas = 2` | Majority quorum (owner + at least 1 follower) |
| **Idempotence & ordering** | `enable.idempotence = true` (per-partition producer sequence) | Always-on `request_id` + per-Key Writer-sequence + BLAKE3 frame-digest fences |
| **Segment roll threshold** | `log.segment.bytes = 1 GiB` | `WHITEWATER_MAX_SEGMENT_BYTES = 1 GiB` |
| **Resilience Mode A (Quorum Memory)** | `KAFKA_LOG_FLUSH_INTERVAL_MS = Long.MAX_VALUE` (OS page cache + RF3 ISR quorum) | `WHITEWATER_RANGE_SYNC_INTERVAL_MS = never` (OS page cache + RF3 majority quorum) |
| **Resilience Mode B (100 ms Disk Fsync)** | `KAFKA_LOG_FLUSH_INTERVAL_MS = 100` + `KAFKA_LOG_FLUSH_SCHEDULER_INTERVAL_MS = 100` | `WHITEWATER_RANGE_SYNC_INTERVAL_MS = 100` (periodic background fsync + dir sync) |
| **Workload size** | 300,000 records × 1,024 B payload | 300,000 records × 1,024 B payload |
| **Producer concurrency** | 16 writer threads, `linger.ms = 5`, `batch.size = 128 KiB` (up to 5 in-flight requests/connection) | 16 declared Writers, batch 512, `linger = 5 ms`, 5 in-flight batches per Writer |
| **Wire format** | Kafka native binary framing | Whitewater binary `FSA1` append frames & `FSR2` read pages |
| **Parallelism shapes** | 1 partition vs. 3 partitions (client-known partition count) | 1 Active Range vs. 3 Active Ranges (internal key-range split, invisible to application API) |

---

## 2. Raw Throughput & Latency — Quorum Memory Resilience (`sync = never` / Kafka default)

300,000 × 1 KiB records, 16 writers, RF3 quorum commit, no per-batch disk fsync.
Factor = Whitewater ÷ Kafka for throughput, and Kafka ÷ Whitewater for latency
(**> 1.0× means Whitewater is better**).

### 2.1 Single Pipeline (1 Kafka Partition vs. 1 Whitewater Active Range)

| Metric | Kafka 3.8.0 (Java SDK) | Whitewater (Java SDK) | Whitewater (Rust SDK) | Rust vs. Kafka |
|---|---:|---:|---:|---:|
| **Write records/s** | 77,375 | 60,459 | **100,620 – 109,586** | **1.30× – 1.42×** |
| **Write MiB/s** | 75.56 | 59.04 | **98.26 – 107.02** | **1.30× – 1.42×** |
| **Write p50 latency** | 1,478.0 ms | **472.8 ms** | **479.2 – 515.4 ms** | **2.87× – 3.13× lower** |
| **Write p95 latency** | 2,314.4 ms | **1,243.9 ms** | **661.6 – 690.4 ms** | **3.35× – 3.50× lower** |
| **Write p99 latency** | 2,417.5 ms | **1,268.4 ms** | **708.3 – 743.0 ms** | **3.25× – 3.41× lower** |
| **Read records/s** | 343,314 | 203,758 – 248,695 | **469,359 – 523,896** | **1.37× – 1.53×** |
| **Read MiB/s** | 335.27 | 198.98 – 242.87 | **458.36 – 511.62** | **1.37× – 1.53×** |
| **Errors** | 0 | 0 | 0 | — |

### 2.2 Three Pipelines (3 Kafka Partitions vs. 3 Whitewater Active Ranges)

| Metric | Kafka 3.8.0 (Java SDK) | Whitewater (Java SDK) | Whitewater (Rust SDK) | Rust vs. Kafka |
|---|---:|---:|---:|---:|
| **Write records/s** | 90,479 | 50,996 – 60,177 | **100,740 – 114,125** | **1.11× – 1.26×** |
| **Write MiB/s** | 88.36 | 49.80 – 58.77 | **98.38 – 111.45** | **1.11× – 1.26×** |
| **Write p50 latency** | 1,204.3 ms | **523.1 – 627.2 ms** | **370.3 – 437.7 ms** | **2.75× – 3.25× lower** |
| **Write p95 latency** | 1,739.5 ms | **1,550.0 ms** | **724.1 – 766.0 ms** | **2.27× – 2.40× lower** |
| **Write p99 latency** | 1,845.6 ms | **1,606.7 ms** | **797.4 – 889.4 ms** | **2.08× – 2.31× lower** |
| **Read records/s** | 315,386 *(3 consumers)* | 195,059 – 256,543 *(1 reader)* | **564,223 – 591,371** *(1 reader)* | **1.79× – 1.88×** |
| **Read MiB/s** | 307.99 | 190.49 – 250.53 | **551.00 – 577.51** | **1.79× – 1.88×** |
| **Errors** | 0 | 0 | 0 | — |

---

## 3. Periodic Disk Fsync Resilience (`100 ms` fsync on both systems)

Both systems configured to flush log data to disk every 100 ms
(`KAFKA_LOG_FLUSH_INTERVAL_MS=100` + `KAFKA_LOG_FLUSH_SCHEDULER_INTERVAL_MS=100`
on Kafka; `WHITEWATER_RANGE_SYNC_INTERVAL_MS=100` on Whitewater), 300,000 × 1 KiB
records, 16 writers.

| Shape | Metric | Kafka 3.8.0 (Java SDK) | Whitewater (Java SDK) | Whitewater (Rust SDK) |
|---|---|---:|---:|---:|
| **1 partition / 1 range** | **Write records/s (MiB/s)** | 80,949 (79.05) | 36,922 (36.06) | **71,508 (69.83)** |
| | **Write p50 / p95 / p99** | 1,348.6 / 2,139.0 / 2,240.2 ms | **519.4** / 4,760.9 / 4,898.4 ms | **722.3 / 1,040.1 / 1,100.7 ms** |
| | **Read records/s (MiB/s)** | 273,075 (266.68) | 163,233 (159.41) | **438,125 (427.86)** |
| **3 partitions / 3 ranges** | **Write records/s (MiB/s)** | 84,872 (82.88) | 38,255 (37.36) | **77,018 (75.21)** |
| | **Write p50 / p95 / p99** | 1,321.2 / 1,918.0 / 2,070.1 ms | **495.4** / 4,742.4 / 4,790.3 ms | **659.5 / 913.2 / 988.9 ms** |
| | **Read records/s (MiB/s)** | 293,572 (286.69) | 242,271 (236.59) | **604,949 (590.77)** |

Under 100 ms periodic fsync, Whitewater also syncs directory metadata whenever a
checkpoint or segment file is created, yet stays within ~9–11% of Kafka's write
throughput while delivering **~2× lower write p50/p99 latency** and **1.6×–2.1×
faster reads**.

---

## 4. Schema-Validated Benchmark (`BENCH_SCHEMA=1`)

Tests the SDK-level Schema Registry & per-record validation path on 300,000 ×
1,024 B JSON records (`{"id":"ord-000001","amount":125.5,"currency":"EUR","pad":"..."}`):

- **Whitewater (Java SDK & Rust SDK)**: Registers the JSON Schema with
  `BACKWARD` compatibility in the built-in replicated
  `whitewater.schema.registry` StateStore (`domain.updateSchema` /
  `client.update_schema`), caches the resolved schema in the client (60 s TTL),
  and validates every record's JSON structure, required fields, types, and
  constraints (`minLength`, `minimum`, `additionalProperties: false`) inside the
  SDK before batch transmission.
- **Kafka (Java SDK)**: Performs equivalent per-record client-side JSON schema
  validation prior to `producer.send(...)` (Apache Kafka requires an external
  Schema Registry service for broker/registry storage).

### 4.1 Single Pipeline with Schema Validation (`BENCH_SCHEMA=1`, 300k × 1 KiB)

| Metric | Kafka 3.8.0 (Java SDK) | Whitewater (Java SDK) | Whitewater (Rust SDK) |
|---|---:|---:|---:|
| **Write records/s** | 72,193 | **71,342** | **76,282** |
| **Write MiB/s** | 70.50 | **69.67** | **74.49** |
| **Write p50 latency** | 1,556.8 ms | **446.1 ms** | **600.8 ms** |
| **Write p95 latency** | 2,299.6 ms | **849.0 ms** | **895.1 ms** |
| **Write p99 latency** | 2,390.7 ms | **1,002.2 ms** | **1,028.6 ms** |
| **Read records/s** | 323,076 | 158,251 | **488,457** |
| **Errors** | 0 | 0 | 0 |

### 4.2 Three Pipelines with Schema Validation (`BENCH_SCHEMA=1`, 300k × 1 KiB)

| Metric | Kafka 3.8.0 (Java SDK) | Whitewater (Java SDK) | Whitewater (Rust SDK) |
|---|---:|---:|---:|
| **Write records/s** | 80,353 | **55,896 – 60,177** | **89,298** |
| **Write MiB/s** | 78.47 | **54.59 – 58.77** | **87.20** |
| **Write p50 latency** | 1,308.8 ms | **585.5 – 632.0 ms** | **489.8 ms** |
| **Write p95 latency** | 1,967.9 ms | **985.9 – 1,073.7 ms** | **1,044.1 ms** |
| **Write p99 latency** | 2,119.0 ms | **1,078.6 – 1,118.3 ms** | **1,173.5 ms** |
| **Read records/s** | 314,864 | 155,739 – 256,543 | **509,217** |
| **Errors** | 0 | 0 | 0 |

### 4.3 Java SDK vs. Rust SDK Analysis on Whitewater

- **Raw Write Throughput**: The Rust SDK achieves **100.6k–114.1k rec/s** vs. the
  Java SDK's **51.0k–60.5k rec/s** (~1.8× higher). Both use the same binary
  `FSA1` request frames and 5-deep per-writer batch pipelining; the difference is
  client-side HTTP connection multiplexing (`reqwest`/Tokio async I/O vs. JDK
  `HttpClient` thread-per-request scheduling and Jackson JSON response parsing).
- **Schema-Validated Write Throughput**: With full JSON Schema parsing and AST
  validation enabled on every record (`BENCH_SCHEMA=1`), the gap narrows:
  Whitewater Java SDK sustains **60.2k–71.3k rec/s** (nearly matching Kafka
  Java's **72.2k–80.4k rec/s** while keeping write p50 **2.2×–3.5× lower**), and
  Whitewater Rust SDK sustains **76.3k–89.3k rec/s** (beating Kafka on both 1
  and 3 pipelines).
- **Read Throughput**: Whitewater Rust SDK streams and incrementally parses
  binary `FSR2` frame pages with zero-copy `Bytes` slicing at **438k–605k rec/s**
  (1.4×–2.1× faster than Kafka's **273k–343k rec/s**), while Whitewater Java SDK
  reads binary pages into `ByteBuffer`/record objects at **158k–257k rec/s** from
  a single reader thread without manual multi-consumer partition assignment.

---

## 5. How to Reproduce

### 5.1 Whitewater Bench Riverbed (`whitewater-bench`, ports 7771–7773)

```bash
export COMPOSE_PROJECT_NAME=whitewater-bench WHITEWATER_VERIFY_PORT_1=7771   WHITEWATER_VERIFY_PORT_2=7772 WHITEWATER_VERIFY_PORT_3=7773   WHITEWATER_VERIFY_SUBNET=10.250.245.0/24 WHITEWATER_RANGE_SYNC_INTERVAL_MS=never
docker compose -f compose.verify.yml down -v
docker compose -f compose.verify.yml up -d --build
```

### 5.2 Whitewater Rust SDK (`whitewater-rust/examples/bench_feed.rs`)

```bash
# Build release binary first
MSYS_NO_PATHCONV=1 docker run --rm -v "C:/Code/Stackapps/whitewater-rust:/src"   -v whitewater-rust-reg:/usr/local/cargo/registry -w /src   -e CARGO_TARGET_DIR=/src/target-linux rust:1.90-bookworm   cargo build --release --example bench_feed

# Run (set BENCH_RANGES=1 or 3, BENCH_SCHEMA=0 or 1)
MSYS_NO_PATHCONV=1 docker run --rm --network whitewater-bench_default   -v "C:/Code/Stackapps/whitewater-rust:/src" -w /src   -e WHITEWATER_ENDPOINTS=http://node1:7070,http://node2:7070,http://node3:7070   -e BENCH_RECORDS=300000 -e BENCH_WRITERS=16 -e BENCH_BATCH=512   -e BENCH_FEEDS=1 -e BENCH_BATCHED=1 -e BENCH_WRITE_FORMAT=binary   -e BENCH_PAGE_LIMIT=16384 -e BENCH_RANGES=3 -e BENCH_SCHEMA=0   rust:1.90-bookworm ./target-linux/release/examples/bench_feed
```

### 5.3 Whitewater Java SDK (`whitewater-java/examples/BenchFeed.java`)

```bash
MSYS_NO_PATHCONV=1 docker run --rm --network whitewater-bench_default   -v "C:/Code/Stackapps/whitewater-java:/src" -v kafka-sdk-m2:/root/.m2 -w /src   -e WHITEWATER_ENDPOINTS=http://node1:7070,http://node2:7070,http://node3:7070   -e BENCH_RECORDS=300000 -e BENCH_WRITERS=16 -e BENCH_BATCH=512   -e BENCH_RANGES=3 -e BENCH_PAGE_LIMIT=16384 -e BENCH_SCHEMA=0   maven:3.9-eclipse-temurin-17 sh -c '
    mvn -q compile dependency:build-classpath -Dmdep.outputFile=/tmp/cp.txt &&
    mkdir -p target/examples &&
    javac -cp "target/classes:$(cat /tmp/cp.txt)" -d target/examples examples/BenchFeed.java &&
    java -cp "target/examples:target/classes:$(cat /tmp/cp.txt)" BenchFeed
  '
```

### 5.4 Kafka 3.8.0 Java SDK (`scripts/bench-kafka-sdk.py`)

```bash
# Tear down Whitewater bench first so only one cluster occupies the host
COMPOSE_PROJECT_NAME=whitewater-bench docker compose -f compose.verify.yml down -v

# Run Kafka (set BENCH_PARTITIONS=1 or 3, BENCH_SCHEMA=0 or 1;
# add KAFKA_LOG_FLUSH_INTERVAL_MS=100 KAFKA_LOG_FLUSH_SCHEDULER_INTERVAL_MS=100 for 100ms fsync)
BENCH_RECORDS=300000 BENCH_WRITERS=16 BENCH_BYTES=1024   BENCH_PARTITIONS=3 BENCH_SCHEMA=0 BENCH_TOPIC=bench-p3   python scripts/bench-kafka-sdk.py
```
