# Performance: Whitewater vs. Apache Kafka 3.8.0

**Matched Resilience & Libraries:**
- **Cluster:** 3 Nodes / 3 Brokers · RF3 quorum commit (`acks=all`, `min.insync.replicas=2`, `enable.idempotence=true` on Kafka; RF3 majority commit + per-Key sequence/digest fences on Whitewater) · 300,000 x 1 KiB records · 16 writers · batch 512.
- **Kafka baseline:** Official Java client `org.apache.kafka:kafka-clients:3.8.0` (`KafkaProducer` / `KafkaConsumer`, the engine underneath `kafka-streams`).
- **Whitewater SDKs:** Official SDKs in **Rust**, **Java**, **Go**, **.NET**, **Node.js**, and **Python**.

---

## 1. Write Throughput (records/sec — Higher Is Better)

| Test | Kafka (Java) | WW (Java) | WW (Rust) | WW (Go) | WW (.NET) | WW (Node.js) | WW (Python) |
|---|---:|---:|---:|---:|---:|---:|---:|
| **1P Raw** | 77.4k | **128.8k** | **109.6k** | **114.6k** | **101.6k** | **113.8k** | **136.8k** |
| **3P Raw** | 90.5k | **104.1k** | **114.1k** | **140.8k** | **118.7k** | **97.2k** | **141.5k** |
| **1P 100ms Fsync** | 80.9k | **103.9k** | **88.7k** | **115.4k** | 78.5k | **91.5k** | **100.5k** |
| **3P 100ms Fsync** | 84.9k | **96.7k** | **107.4k** | **87.8k** | **101.4k** | **99.6k** | **156.3k** |
| **1P Schema On** | 72.2k | **111.7k** | **76.3k** | **93.2k** | **94.7k** | **86.0k** | **75.4k** |
| **3P Schema On** | 80.4k | **88.9k** | **89.3k** | **160.8k** | **80.7k** | **92.7k** | **142.9k** |
| **Total Write** | **486.3k** | **634.1k (+30%)** | **585.4k (+20%)** | **712.6k (+47%)** | **575.6k (+18%)** | **580.8k (+19%)** | **753.4k (+55%)** |
| **Winner vs. Kafka** | Baseline | **WINNER: WW** | **WINNER: WW** | **WINNER: WW** | **WINNER: WW** | **WINNER: WW** | **WINNER: WW** |

---

## 2. Write p50 Latency (milliseconds — Lower Is Better)

| Test | Kafka (Java) | WW (Java) | WW (Rust) | WW (Go) | WW (.NET) | WW (Node.js) | WW (Python) |
|---|---:|---:|---:|---:|---:|---:|---:|
| **1P Raw** | 1,478 ms | **301 ms** | **479 ms** | **298 ms** | **291 ms** | **316 ms** | **152 ms** |
| **3P Raw** | 1,204 ms | **287 ms** | **370 ms** | **247 ms** | **207 ms** | **306 ms** | **127 ms** |
| **1P 100ms Fsync** | 1,349 ms | **370 ms** | **565 ms** | **280 ms** | **446 ms** | **389 ms** | **183 ms** |
| **3P 100ms Fsync** | 1,321 ms | **344 ms** | **418 ms** | **415 ms** | **280 ms** | **309 ms** | **117 ms** |
| **1P Schema On** | 1,557 ms | **318 ms** | **601 ms** | **331 ms** | **300 ms** | **394 ms** | **215 ms** |
| **3P Schema On** | 1,309 ms | **343 ms** | **490 ms** | **233 ms** | **435 ms** | **322 ms** | **134 ms** |
| **Total p50** | **8,218 ms** | **1,963 ms (4.2x)** | **2,923 ms (2.8x)** | **1,804 ms (4.6x)** | **1,959 ms (4.2x)** | **2,036 ms (4.0x)** | **928 ms (8.9x)** |
| **Winner vs. Kafka** | Baseline | **WINNER: WW** | **WINNER: WW** | **WINNER: WW** | **WINNER: WW** | **WINNER: WW** | **WINNER: WW** |

---

## 3. Read Throughput (records/sec — Higher Is Better)

*(Note: On 3 pipelines, Kafka uses **3 parallel consumer threads** — one per partition — whereas Whitewater uses **1 single topology-free Reader thread**.)*

| Test | Kafka (Java) | WW (Java) | WW (Rust) | WW (Go) | WW (.NET) | WW (Node.js) | WW (Python) |
|---|---:|---:|---:|---:|---:|---:|---:|
| **1P Raw** | 343.3k | 257.5k | **523.9k** | 340.9k | 288.2k | 256.0k | 215.3k |
| **3P Raw** | 315.4k | 300.5k | **591.4k** | 278.6k | **325.6k** | **327.1k** | 200.9k |
| **1P 100ms Fsync** | 273.1k | 257.5k | **535.4k** | 192.1k | 228.5k | **345.8k** | 184.6k |
| **3P 100ms Fsync** | 293.6k | 290.1k | **612.7k** | **306.3k** | 280.3k | **405.5k** | 204.2k |
| **1P Schema On** | 323.1k | 260.3k | **488.5k** | 298.0k | 291.5k | 268.1k | 197.2k |
| **3P Schema On** | 314.9k | 284.7k | **509.2k** | 291.2k | 305.6k | 311.7k | 205.0k |
| **Total Read** | **1,863.4k** | **1,650.6k (-11%)** | **3,261.1k (+75%)** | **1,707.1k (-8%)** | **1,719.7k (-8%)** | **1,914.2k (+3%)** | **1,207.2k (-35%)** |
| **Winner vs. Kafka** | Baseline | **WINNER: Kafka** | **WINNER: WW** | **WINNER: Kafka** | **WINNER: Kafka** | **WINNER: WW** | **WINNER: Kafka** |

---

## 4. Visual Stacked Bar Graph (6-Test Write Totals)

```
6-TEST TOTAL WRITE THROUGHPUT (summed k records/sec — HIGHER IS BETTER)
======================================================================================
WW Python    | ████████████████████████████  753.4k rec/s  WINNER: WW (+55%)
WW Go        | ██████████████████████████    712.6k rec/s  WINNER: WW (+47%)
WW Java      | ███████████████████████       634.1k rec/s  WINNER: WW (+30%)
WW Rust      | ██████████████████████        585.4k rec/s  WINNER: WW (+20%)
WW Node.js   | █████████████████████         580.8k rec/s  WINNER: WW (+19%)
WW .NET      | █████████████████████         575.6k rec/s  WINNER: WW (+18%)
Kafka (Java) | ██████████████████            486.3k rec/s  Baseline
======================================================================================

6-TEST TOTAL WRITE p50 LATENCY (summed milliseconds — LOWER IS BETTER)
======================================================================================
WW Python    | ███                             928 ms      WINNER: WW (8.9x lower)
WW Go        | ██████                        1,804 ms      WINNER: WW (4.6x lower)
WW .NET      | ███████                       1,959 ms      WINNER: WW (4.2x lower)
WW Java      | ███████                       1,963 ms      WINNER: WW (4.2x lower)
WW Node.js   | ███████                       2,036 ms      WINNER: WW (4.0x lower)
WW Rust      | ██████████                    2,923 ms      WINNER: WW (2.8x lower)
Kafka (Java) | ████████████████████████████  8,218 ms      Baseline
======================================================================================
```

---

## 5. Summary & Next Steps

**Overall conclusion:** Under identical RF3 quorum durability, **WINNER: WW** on Write Throughput and Write p50 Latency across all six SDKs (**+18% to +55% higher total write throughput** and **2.8x to 8.9x lower p50 write latency** than Kafka 3.8.0's official Java client), while on Read Throughput **WINNER: WW** for Rust (**+75%**) and Node.js (**+3%**) from a single Reader and **WINNER: Kafka** when comparing 3 parallel Kafka Java consumers against a single-threaded Reader in Java, Go, .NET, and Python.

**Further improvement ideas:**
1. **Parallel multi-range reader prefetch in Java, Go, .NET, and Python SDKs**: Fan out temporary-fetch page requests across Active Ranges (matching Kafka's 3-consumer parallelism without exposing partitions to the caller) so single-Reader read throughput in every SDK beats Kafka's 3-consumer baseline.
2. **Per-language Kafka client benchmarks**: Add native Kafka client benchmarks for Python (`confluent-kafka`), .NET (`Confluent.Kafka`), Go (`franz-go` / `kafka-go`), Node.js (`kafkajs`), and Rust (`rdkafka`) to compare each Whitewater SDK against its own language's Kafka client.
3. **Automatic range-route refresh header on epoch/split transitions**: Piggyback updated `(range_id, bounds, owner)` hints on `FSB1` batch responses whenever a range splits, merges, or moves.
