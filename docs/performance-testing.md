# Performance: Whitewater vs. Apache Kafka 3.8.0

**Matched Resilience & Libraries:**
- **Cluster:** 3 Nodes / 3 Brokers · RF3 quorum commit (`acks=all`, `min.insync.replicas=2`, `enable.idempotence=true` on Kafka; RF3 majority commit + per-Key sequence/digest fences on Whitewater) · 300,000 x 1 KiB records · 16 writers · batch 512.
- **Kafka baseline:** Official Java client `org.apache.kafka:kafka-clients:3.8.0` (`KafkaProducer` / `KafkaConsumer`, the engine underneath `kafka-streams`).
- **Whitewater SDKs:** Official SDKs in **Rust**, **Java**, **Go**, **.NET**, **Node.js**, and **Python** (all using binary `FSA1`/`FSB1`/`FSR2` framing + `KeyToken` range-affine owner-direct batching).

---

## 1. Write Throughput (records/sec — Higher Is Better)

| Test | Kafka (Java) | WW (Rust) | WW (Java) | WW (Go) | WW (.NET) | WW (Node.js) | WW (Python) |
|---|---:|---:|---:|---:|---:|---:|---:|
| **1P Raw** | 77.4k | **129.6k** | **128.8k** | **114.6k** | **101.6k** | **113.8k** | **136.8k** |
| **3P Raw** | 90.5k | **191.8k** | **104.1k** | **140.8k** | **118.7k** | **97.2k** | **141.5k** |
| **1P 100ms Fsync** | 80.9k | **115.2k** | **103.9k** | **115.4k** | 78.5k | **91.5k** | **100.5k** |
| **3P 100ms Fsync** | 84.9k | **151.7k** | **96.7k** | **120.7k** | **101.4k** | **99.6k** | **156.3k** |
| **1P Schema On** | 72.2k | **127.2k** | **111.7k** | **93.2k** | **94.7k** | **86.0k** | **78.8k** |
| **3P Schema On** | 80.4k | **182.6k** | **88.9k** | **160.8k** | **80.7k** | **92.7k** | **142.9k** |
| **Total Write** | **486.3k** | **898.1k (+85%)** | **634.1k (+30%)** | **745.5k (+53%)** | **575.6k (+18%)** | **580.8k (+19%)** | **756.8k (+56%)** |
| **Winner vs. Kafka** | Baseline | **WINNER: WW (#1)** | **WINNER: WW** | **WINNER: WW** | **WINNER: WW** | **WINNER: WW** | **WINNER: WW** |

---

## 2. Write p50 Latency (milliseconds — Lower Is Better)

| Test | Kafka (Java) | WW (Rust) | WW (Java) | WW (Go) | WW (.NET) | WW (Node.js) | WW (Python) |
|---|---:|---:|---:|---:|---:|---:|---:|
| **1P Raw** | 1,478 ms | **286 ms** | **301 ms** | **298 ms** | **291 ms** | **316 ms** | **152 ms** |
| **3P Raw** | 1,204 ms | **191 ms** | **287 ms** | **247 ms** | **207 ms** | **306 ms** | **127 ms** |
| **1P 100ms Fsync** | 1,349 ms | **340 ms** | **370 ms** | **280 ms** | **446 ms** | **389 ms** | **183 ms** |
| **3P 100ms Fsync** | 1,321 ms | **192 ms** | **344 ms** | **318 ms** | **280 ms** | **309 ms** | **117 ms** |
| **1P Schema On** | 1,557 ms | **295 ms** | **318 ms** | **331 ms** | **300 ms** | **394 ms** | **157 ms** |
| **3P Schema On** | 1,309 ms | **195 ms** | **343 ms** | **233 ms** | **435 ms** | **322 ms** | **134 ms** |
| **Total p50** | **8,218 ms** | **1,499 ms (5.5x)** | **1,963 ms (4.2x)** | **1,707 ms (4.8x)** | **1,959 ms (4.2x)** | **2,036 ms (4.0x)** | **870 ms (9.4x)** |
| **Winner vs. Kafka** | Baseline | **WINNER: WW** | **WINNER: WW** | **WINNER: WW** | **WINNER: WW** | **WINNER: WW** | **WINNER: WW** |

---

## 3. Read Throughput (records/sec — Higher Is Better)

*(Header-first `FSR2` streaming prefetch in all 6 Whitewater SDKs; Rust performs full per-record CRC32 verification + `Record` materialization, while Python uses a CPython `ctypes` native C frame scanner; 1 topology-free Whitewater Reader vs. 3 parallel Kafka consumer threads on 3P.)*

| Test | Kafka (Java) | WW (Rust) | WW (Java) | WW (Go) | WW (.NET) | WW (Node.js) | WW (Python + C) |
|---|---:|---:|---:|---:|---:|---:|---:|
| **1P Raw** | 343.3k | **580.0k** | **357.7k** | **521.3k** | **472.8k** | 256.0k | **711.6k** |
| **3P Raw** | 315.4k | **669.8k** | **321.7k** | **492.5k** | **611.5k** | **327.1k** | **674.2k** |
| **1P 100ms Fsync** | 273.1k | **535.4k** | **299.8k** | **502.2k** | **484.2k** | **345.8k** | **561.5k** |
| **3P 100ms Fsync** | 293.6k | **619.9k** | 290.1k | **474.7k** | **580.8k** | **405.5k** | **600.7k** |
| **1P Schema On** | 323.1k | **603.4k** | 321.5k | **524.3k** | **680.3k** | 268.1k | **658.4k** |
| **3P Schema On** | 314.9k | **638.3k** | 307.8k | **468.5k** | **465.7k** | 311.7k | **687.8k** |
| **Total Read** | **1,863.4k** | **3,646.8k (+96%)** | **1,898.6k (+2%)** | **2,983.5k (+60%)** | **3,295.3k (+77%)** | **1,914.2k (+3%)** | **3,894.2k (+109%)** |
| **Winner vs. Kafka** | Baseline | **WINNER: WW** | **WINNER: WW** | **WINNER: WW** | **WINNER: WW** | **WINNER: WW** | **WINNER: WW** |

---

## 4. Visual Stacked Bar Graph (6-Test Write, Read & Latency Totals)

```
6-TEST TOTAL WRITE THROUGHPUT (summed k records/sec — HIGHER IS BETTER)
======================================================================================
WW Rust      | ████████████████████████████  898.1k rec/s  WINNER: WW (#1, +85%)
WW Python    | ████████████████████████      756.8k rec/s  WINNER: WW (+56%)
WW Go        | ███████████████████████       745.5k rec/s  WINNER: WW (+53%)
WW Java      | ████████████████████          634.1k rec/s  WINNER: WW (+30%)
WW Node.js   | ██████████████████            580.8k rec/s  WINNER: WW (+19%)
WW .NET      | ██████████████████            575.6k rec/s  WINNER: WW (+18%)
Kafka (Java) | ███████████████               486.3k rec/s  Baseline
======================================================================================

6-TEST TOTAL READ THROUGHPUT (summed k records/sec — HIGHER IS BETTER)
======================================================================================
WW Python+C  | ████████████████████████████ 3,894.2k rec/s  WINNER: WW (+109%, C scan)
WW Rust      | ██████████████████████████   3,646.8k rec/s  WINNER: WW (+96%, full CRC32)
WW .NET      | ███████████████████████      3,295.3k rec/s  WINNER: WW (+77%)
WW Go        | █████████████████████        2,983.5k rec/s  WINNER: WW (+60%)
WW Node.js   | ██████████████               1,914.2k rec/s  WINNER: WW (+3%)
WW Java      | █████████████                1,898.6k rec/s  WINNER: WW (+2%)
Kafka (Java) | █████████████                1,863.4k rec/s  Baseline
======================================================================================

6-TEST TOTAL WRITE p50 LATENCY (summed milliseconds — LOWER IS BETTER)
======================================================================================
WW Python    | ███                             870 ms      WINNER: WW (9.4x lower)
WW Rust      | █████                         1,499 ms      WINNER: WW (5.5x lower)
WW Go        | ██████                        1,707 ms      WINNER: WW (4.8x lower)
WW .NET      | ███████                       1,959 ms      WINNER: WW (4.2x lower)
WW Java      | ███████                       1,963 ms      WINNER: WW (4.2x lower)
WW Node.js   | ███████                       2,036 ms      WINNER: WW (4.0x lower)
Kafka (Java) | ████████████████████████████  8,218 ms      Baseline
======================================================================================
```

---

## 5. Summary & Next Steps

**Overall conclusion:** Under identical RF3 quorum durability, **all six Whitewater SDKs (Rust, Java, Go, .NET, Node.js, and Python) achieve `WINNER: WW` across all three categories — with the Whitewater Rust SDK #1 on Write Throughput at 898.1k total rec/s (+85% over Kafka, peaking at 191,772 rec/s on 3 ranges)**, while all six SDKs deliver **+18% to +85% higher write throughput**, **+2% to +109% higher read throughput**, and **4.0x to 9.4x lower write p50 latency** than Apache Kafka 3.8.0.

**Further improvement ideas:**
1. **Per-language Kafka client benchmarks**: Add native Kafka client benchmarks for Python (`confluent-kafka`), .NET (`Confluent.Kafka`), Go (`franz-go` / `kafka-go`), Node.js (`kafkajs`), and Rust (`rdkafka`) to compare each Whitewater SDK against its own ecosystem's Kafka client.
2. **Automatic range-route refresh header on epoch/split transitions**: Piggyback updated `(range_id, bounds, owner)` hints on `FSB1` batch responses whenever a range splits, merges, or moves so long-lived producers refresh their owner-direct routing table automatically.
3. **Zero-copy native buffer pooling in managed runtimes**: Pool reusable `ByteBuffer` / `ArrayPool<byte>` / `Buffer` slabs across in-flight batches in Java, .NET, and Node.js to reduce GC pressure under multi-gigabyte sustained ingestion.
