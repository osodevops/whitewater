# Performance: Whitewater vs. Apache Kafka 3.8.0

300,000 × 1 KiB records · 16 writers · 3 Nodes / 3 Brokers · RF3 quorum commit
(`acks=all` + `min.insync.replicas=2` + `enable.idempotence=true` on Kafka;
RF3 majority commit + per-Key sequence/digest fences on Whitewater) · isolated
runs (`down -v` between clusters).

---

## 1. Visual Summary (3 Pipelines: 3 Partitions vs. 3 Ranges)

### Write Throughput (records/sec — higher is better)

```
Whitewater (Rust SDK)   ████████████████████████████████████████  114,125 rec/s (111.5 MiB/s)
Kafka 3.8.0 (Java SDK)  ████████████████████████████████          90,479 rec/s  (88.4 MiB/s)
Whitewater (Java SDK)   █████████████████████                     60,177 rec/s  (58.8 MiB/s)
```

### Write Latency p50 & p99 (milliseconds — lower is better)

```
Whitewater (Rust SDK)   p50  ███████                    370 ms
                        p99  ███████████████            797 ms
Whitewater (Java SDK)   p50  ██████████                 523 ms
                        p99  █████████████████████████ 1,550 ms
Kafka 3.8.0 (Java SDK)  p50  ███████████████████████   1,204 ms
                        p99  ███████████████████████████████████ 1,846 ms
```

### Read Throughput (records/sec — higher is better)

```
Whitewater (Rust SDK)   ████████████████████████████████████████  591,371 rec/s (1 reader)
Kafka 3.8.0 (Java SDK)  █████████████████████                     315,386 rec/s (3 consumers)
Whitewater (Java SDK)   █████████████████                         256,543 rec/s (1 reader)
```

```mermaid
xychart-beta
    title "Write Throughput (k records/sec — Higher is Better)"
    x-axis ["1 Pipeline (Raw)", "3 Pipelines (Raw)", "1 Pipeline (100ms Fsync)", "3 Pipelines (100ms Fsync)", "1 Pipeline (Schema)", "3 Pipelines (Schema)"]
    y-axis "k records/sec" 0 --> 120
    bar [77.4, 90.5, 80.9, 84.9, 72.2, 80.4]
    bar [60.5, 60.2, 36.9, 38.3, 71.3, 60.2]
    bar [109.6, 114.1, 71.5, 77.0, 76.3, 89.3]
```
*(Bar order per group: **Kafka Java** · **Whitewater Java** · **Whitewater Rust**)*

```mermaid
xychart-beta
    title "Write p50 Latency (ms — Lower is Better)"
    x-axis ["1 Pipeline (Raw)", "3 Pipelines (Raw)", "1 Pipeline (100ms Fsync)", "3 Pipelines (100ms Fsync)", "1 Pipeline (Schema)", "3 Pipelines (Schema)"]
    y-axis "p50 Latency (ms)" 0 --> 1600
    bar [1478, 1204, 1349, 1321, 1557, 1309]
    bar [473, 523, 519, 495, 446, 585]
    bar [479, 370, 722, 659, 601, 490]
```
*(Bar order per group: **Kafka Java** · **Whitewater Java** · **Whitewater Rust**)*

```mermaid
xychart-beta
    title "Read Throughput (k records/sec — Higher is Better)"
    x-axis ["1 Pipeline (Raw)", "3 Pipelines (Raw)", "1 Pipeline (100ms Fsync)", "3 Pipelines (100ms Fsync)", "1 Pipeline (Schema)", "3 Pipelines (Schema)"]
    y-axis "k records/sec" 0 --> 620
    bar [343, 315, 273, 294, 323, 315]
    bar [249, 257, 163, 242, 158, 257]
    bar [524, 591, 438, 605, 488, 509]
```
*(Bar order per group: **Kafka Java** · **Whitewater Java** · **Whitewater Rust**)*

---

## 2. All Numbers at a Glance (300,000 × 1 KiB, 16 Writers, RF3 Quorum)

### A. Quorum Memory (`sync = never` / Kafka Default) — Raw Payloads

| Pipelines | Metric | Kafka 3.8.0 (Java) | Whitewater (Java) | Whitewater (Rust) | Rust vs. Kafka |
|---|---|---:|---:|---:|---:|
| **1** | **Write rec/s (MiB/s)** | 77,375 (75.6) | 60,459 (59.0) | **109,586 (107.0)** | **1.42×** |
| | **Write p50 / p99** | 1,478 / 2,418 ms | **473 / 1,268 ms** | **479 / 708 ms** | **3.08× lower p50** |
| | **Read rec/s (MiB/s)** | 343,314 (335.3) | 248,695 (242.9) | **523,896 (511.6)** | **1.53×** |
| **3** | **Write rec/s (MiB/s)** | 90,479 (88.4) | 60,177 (58.8) | **114,125 (111.5)** | **1.26×** |
| | **Write p50 / p99** | 1,204 / 1,846 ms | **523 / 1,607 ms** | **370 / 797 ms** | **3.25× lower p50** |
| | **Read rec/s (MiB/s)** | 315,386 (308.0) | 256,543 (250.5) | **591,371 (577.5)** | **1.88×** |

### B. Periodic Disk Fsync (`100 ms` Fsync on Both Systems) — Raw Payloads

| Pipelines | Metric | Kafka 3.8.0 (Java) | Whitewater (Java) | Whitewater (Rust) |
|---|---|---:|---:|---:|
| **1** | **Write rec/s (MiB/s)** | 80,949 (79.1) | 36,922 (36.1) | **71,508 (69.8)** |
| | **Write p50 / p99** | 1,349 / 2,240 ms | **519** / 4,898 ms | **722 / 1,101 ms** |
| | **Read rec/s (MiB/s)** | 273,075 (266.7) | 163,233 (159.4) | **438,125 (427.9)** |
| **3** | **Write rec/s (MiB/s)** | 84,872 (82.9) | 38,255 (37.4) | **77,018 (75.2)** |
| | **Write p50 / p99** | 1,321 / 2,070 ms | **495** / 4,790 ms | **659 / 989 ms** |
| | **Read rec/s (MiB/s)** | 293,572 (286.7) | 242,271 (236.6) | **604,949 (590.8)** |

### C. Schema-Validated Payloads (`BENCH_SCHEMA=1`, JSON Schema Enforced per Record)

```
Write rec/s (3 Pipelines, Schema On)
Whitewater (Rust SDK)   ████████████████████████████████████████  89,298 rec/s (p50:   490 ms)
Kafka 3.8.0 (Java SDK)  ████████████████████████████████████      80,353 rec/s (p50: 1,309 ms)
Whitewater (Java SDK)   ███████████████████████████               60,177 rec/s (p50:   585 ms)
```

| Pipelines | Metric | Kafka 3.8.0 (Java) | Whitewater (Java) | Whitewater (Rust) |
|---|---|---:|---:|---:|
| **1** | **Write rec/s (MiB/s)** | 72,193 (70.5) | **71,342 (69.7)** | **76,282 (74.5)** |
| | **Write p50 / p99** | 1,557 / 2,391 ms | **446 / 1,002 ms** | **601 / 1,029 ms** |
| | **Read rec/s (MiB/s)** | 323,076 (315.5) | 158,251 (154.5) | **488,457 (477.0)** |
| **3** | **Write rec/s (MiB/s)** | 80,353 (78.5) | **60,177 (58.8)** | **89,298 (87.2)** |
| | **Write p50 / p99** | 1,309 / 2,119 ms | **585 / 1,079 ms** | **490 / 1,174 ms** |
| | **Read rec/s (MiB/s)** | 314,864 (307.5) | 256,543 (250.5) | **509,217 (497.3)** |

---

## 3. Matched Resilience Settings

| Setting | Kafka 3.8.0 | Whitewater |
|---|---|---|
| **Nodes & Replication** | 3 KRaft brokers, `replication.factor = 3` | 3 Nodes, RF3 per Active Range |
| **Commit Quorum** | `acks = all`, `min.insync.replicas = 2` | Majority quorum (owner + ≥1 follower) |
| **Idempotence** | `enable.idempotence = true` | `request_id` + per-Key sequence + BLAKE3 digest |
| **Batching** | `linger.ms = 5`, `batch.size = 128 KiB`, 5 in-flight | `linger = 5 ms`, `batch = 512`, 5 in-flight |
| **Transport** | Kafka binary protocol | Binary `FSA1` append frames & `FSR2` read pages |

---

## 4. Quick Reproduction Commands

```bash
# 1. Whitewater bench cluster (ports 7771-7773)
COMPOSE_PROJECT_NAME=whitewater-bench WHITEWATER_VERIFY_PORT_1=7771   WHITEWATER_VERIFY_PORT_2=7772 WHITEWATER_VERIFY_PORT_3=7773   WHITEWATER_VERIFY_SUBNET=10.250.245.0/24 WHITEWATER_RANGE_SYNC_INTERVAL_MS=never   docker compose -f compose.verify.yml up -d --build

# 2. Whitewater Rust SDK (BENCH_RANGES=1|3, BENCH_SCHEMA=0|1)
MSYS_NO_PATHCONV=1 docker run --rm --network whitewater-bench_default   -v "C:/Code/Stackapps/whitewater-rust:/src" -w /src   -e WHITEWATER_ENDPOINTS=http://node1:7070,http://node2:7070,http://node3:7070   -e BENCH_RECORDS=300000 -e BENCH_WRITERS=16 -e BENCH_BATCH=512   -e BENCH_BATCHED=1 -e BENCH_WRITE_FORMAT=binary -e BENCH_PAGE_LIMIT=16384   -e BENCH_RANGES=3 -e BENCH_SCHEMA=0   rust:1.90-bookworm ./target-linux/release/examples/bench_feed

# 3. Whitewater Java SDK (BENCH_RANGES=1|3, BENCH_SCHEMA=0|1)
MSYS_NO_PATHCONV=1 docker run --rm --network whitewater-bench_default   -v "C:/Code/Stackapps/whitewater-java:/src" -v kafka-sdk-m2:/root/.m2 -w /src   -e WHITEWATER_ENDPOINTS=http://node1:7070,http://node2:7070,http://node3:7070   -e BENCH_RECORDS=300000 -e BENCH_WRITERS=16 -e BENCH_BATCH=512   -e BENCH_RANGES=3 -e BENCH_PAGE_LIMIT=16384 -e BENCH_SCHEMA=0   maven:3.9-eclipse-temurin-17 sh -c '
    mvn -q compile dependency:build-classpath -Dmdep.outputFile=/tmp/cp.txt &&
    mkdir -p target/examples &&
    javac -cp "target/classes:$(cat /tmp/cp.txt)" -d target/examples examples/BenchFeed.java &&
    java -cp "target/examples:target/classes:$(cat /tmp/cp.txt)" BenchFeed'

# 4. Kafka 3.8.0 Java SDK (tear down Whitewater first; BENCH_PARTITIONS=1|3, BENCH_SCHEMA=0|1)
COMPOSE_PROJECT_NAME=whitewater-bench docker compose -f compose.verify.yml down -v
BENCH_RECORDS=300000 BENCH_WRITERS=16 BENCH_BYTES=1024 BENCH_PARTITIONS=3 BENCH_SCHEMA=0   python scripts/bench-kafka-sdk.py
```
