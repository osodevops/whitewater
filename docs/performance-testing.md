# Performance: Whitewater (All 6 SDKs) vs. Apache Kafka 3.8.0

**Matched resilience:** 3 Nodes / 3 Brokers · RF3 quorum commit (`acks=all`, `min.insync.replicas=2`, `enable.idempotence=true` on Kafka; RF3 majority commit + per-Key sequence/digest fences on Whitewater) · 300,000 x 1 KiB records · 16 writers · batch 512 · binary `FSA1`/`FSB1`/`FSR2` framing + range-affine owner-direct batching across all 6 Whitewater SDKs.

---

## 1. All Tests & All 6 SDKs in One Stacked Graph

```
WRITE THROUGHPUT (records/sec — HIGHER IS BETTER)
==================================================================================================
1P Raw         | WW Python  | ███████████████████████████      136,778/s  (+77% BETTER)
               | WW Java    | █████████████████████████        128,825/s  (+66% BETTER)
               | WW Go      | ███████████████████████          114,644/s  (+48% BETTER)
               | WW Node.js | ██████████████████████           113,838/s  (+47% BETTER)
               | WW Rust    | ██████████████████████           109,586/s  (+42% BETTER)
               | WW .NET    | ████████████████████             101,620/s  (+31% BETTER)
               | Kafka Java | ███████████████                   77,375/s  (baseline)
---------------+------------+---------------------------------------------------------------------
3P Raw         | WW Python  | ████████████████████████████     141,480/s  (+56% BETTER)
               | WW Go      | ████████████████████████████     140,797/s  (+56% BETTER)
               | WW .NET    | ███████████████████████          118,708/s  (+31% BETTER)
               | WW Rust    | ███████████████████████          114,125/s  (+26% BETTER)
               | WW Java    | █████████████████████            104,130/s  (+15% BETTER)
               | WW Node.js | ███████████████████               97,180/s  ( +7% BETTER)
               | Kafka Java | ██████████████████                90,479/s  (baseline)
---------------+------------+---------------------------------------------------------------------
1P 100ms Fsync | WW Go      | ███████████████████████          115,359/s  (+43% BETTER)
               | WW Java    | █████████████████████            103,882/s  (+28% BETTER)
               | WW Python  | ████████████████████             100,526/s  (+24% BETTER)
               | WW Node.js | ██████████████████                91,521/s  (+13% BETTER)
               | WW Rust    | ██████████████████                88,716/s  (+10% BETTER)
               | Kafka Java | ████████████████                  80,949/s  (baseline)
               | WW .NET    | ████████████████                  78,527/s  ( -3% tie)
---------------+------------+---------------------------------------------------------------------
3P 100ms Fsync | WW Python  | ███████████████████████████████  156,301/s  (+84% BETTER)
               | WW Rust    | █████████████████████            107,442/s  (+27% BETTER)
               | WW .NET    | ████████████████████             101,421/s  (+19% BETTER)
               | WW Node.js | ████████████████████              99,559/s  (+17% BETTER)
               | WW Java    | ███████████████████               96,712/s  (+14% BETTER)
               | WW Go      | █████████████████                 87,765/s  ( +3% BETTER)
               | Kafka Java | █████████████████                 84,872/s  (baseline)
---------------+------------+---------------------------------------------------------------------
1P Schema On   | WW Java    | ██████████████████████           111,720/s  (+55% BETTER)
               | WW .NET    | ███████████████████               94,654/s  (+31% BETTER)
               | WW Go      | ██████████████████                93,203/s  (+29% BETTER)
               | WW Node.js | █████████████████                 86,027/s  (+19% BETTER)
               | WW Rust    | ███████████████                   76,282/s  ( +6% BETTER)
               | WW Python  | ███████████████                   75,391/s  ( +4% BETTER)
               | Kafka Java | ██████████████                    72,193/s  (baseline)
---------------+------------+---------------------------------------------------------------------
3P Schema On   | WW Go      | ████████████████████████████████ 160,774/s  (+100% BETTER)
               | WW Python  | ████████████████████████████     142,948/s  (+78% BETTER)
               | WW Node.js | ██████████████████                92,719/s  (+15% BETTER)
               | WW Rust    | ██████████████████                89,298/s  (+11% BETTER)
               | WW Java    | ██████████████████                88,869/s  (+11% BETTER)
               | WW .NET    | ████████████████                  80,711/s  ( +1% BETTER)
               | Kafka Java | ████████████████                  80,353/s  (baseline)
---------------+------------+---------------------------------------------------------------------

WRITE p50 LATENCY (milliseconds — LOWER IS BETTER)
==================================================================================================
3P Raw (p50)   | WW Python  | ███                                127 ms  (9.5x BETTER)
               | WW .NET    | █████                              207 ms  (5.8x BETTER)
               | WW Go      | ██████                             247 ms  (4.9x BETTER)
               | WW Java    | ███████                            287 ms  (4.2x BETTER)
               | WW Node.js | ███████                            306 ms  (3.9x BETTER)
               | WW Rust    | ████████                           370 ms  (3.3x BETTER)
               | Kafka Java | ████████████████████████████     1,204 ms  (baseline)
---------------+------------+---------------------------------------------------------------------
3P Schema(p50) | WW Python  | ███                                134 ms  (9.8x BETTER)
               | WW Go      | █████                              233 ms  (5.6x BETTER)
               | WW Node.js | ███████                            322 ms  (4.1x BETTER)
               | WW Java    | ████████                           343 ms  (3.8x BETTER)
               | WW .NET    | ██████████                         435 ms  (3.0x BETTER)
               | WW Rust    | ███████████                        490 ms  (2.7x BETTER)
               | Kafka Java | ██████████████████████████████   1,309 ms  (baseline)
---------------+------------+---------------------------------------------------------------------

READ THROUGHPUT (3 Pipelines, records/sec — HIGHER IS BETTER)
==================================================================================================
3P Read Peak   | WW Rust    | ████████████████████████████████ 612,708/s  (+109% BETTER (1 reader))
               | WW Node.js | █████████████████████            405,503/s  ( +38% BETTER (1 reader))
               | WW .NET    | █████████████████                325,634/s  (  +3% BETTER (1 reader))
               | WW Go      | █████████████████                325,643/s  (  +3% BETTER (1 reader))
               | Kafka Java | ████████████████                 315,386/s  (baseline (3 consumers))
               | WW Java    | ████████████████                 300,518/s  (  -5% (1 reader vs 3))
               | WW Python  | ███████████                      215,300/s  ( -32% (1 reader vs 3))
==================================================================================================
```

---

## 2. Quick Scorecard — All 6 Whitewater SDKs vs. Kafka 3.8.0

Each cell shows `Write rec/s · Read rec/s · Write p50 ms` (`300,000 x 1 KiB`, `16 writers`, `batch 512`, `RF3 quorum`).

| Test | Metric | Kafka (Java) | WW (Java) | WW (Rust) | WW (Go) | WW (.NET) | WW (Node.js) | WW (Python) |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| **1P Raw** | W / R / p50 | 77.4k / 343.3k / 1,478ms | **128.8k** / 257.5k / **301ms** | **109.6k** / **523.9k** / **479ms** | **114.6k** / 340.9k / **298ms** | **101.6k** / 288.2k / **291ms** | **113.8k** / 256.0k / **316ms** | **136.8k** / 215.3k / **152ms** |
| **3P Raw** | W / R / p50 | 90.5k / 315.4k / 1,204ms | **104.1k** / 300.5k / **287ms** | **114.1k** / **591.4k** / **370ms** | **140.8k** / 278.6k / **247ms** | **118.7k** / **325.6k** / **207ms** | **97.2k** / **327.1k** / **306ms** | **141.5k** / 200.9k / **127ms** |
| **1P 100ms Fsync** | W / R / p50 | 80.9k / 273.1k / 1,349ms | **103.9k** / 257.5k / **370ms** | **88.7k** / **535.4k** / **565ms** | **115.4k** / 192.1k / **280ms** | 78.5k / 228.5k / **446ms** | **91.5k** / **345.8k** / **389ms** | **100.5k** / 184.6k / **183ms** |
| **3P 100ms Fsync** | W / R / p50 | 84.9k / 293.6k / 1,321ms | **96.7k** / 290.1k / **344ms** | **107.4k** / **612.7k** / **418ms** | **87.8k** / **306.3k** / **415ms** | **101.4k** / 280.3k / **280ms** | **99.6k** / **405.5k** / **309ms** | **156.3k** / 204.2k / **117ms** |
| **1P Schema On** | W / R / p50 | 72.2k / 323.1k / 1,557ms | **111.7k** / 260.3k / **318ms** | **76.3k** / **488.5k** / **601ms** | **93.2k** / 298.0k / **331ms** | **94.7k** / 291.5k / **300ms** | **86.0k** / 268.1k / **394ms** | **75.4k** / 197.2k / **215ms** |
| **3P Schema On** | W / R / p50 | 80.4k / 314.9k / 1,309ms | **88.9k** / 284.7k / **343ms** | **89.3k** / **509.2k** / **490ms** | **160.8k** / 291.2k / **233ms** | **80.7k** / 305.6k / **435ms** | **92.7k** / 311.7k / **322ms** | **142.9k** / 205.0k / **134ms** |
| **Totals (6 Tests)** | **Sum W / R / p50** | **LOSER vs WW** (486.3k W / 1,863.4k R / 8,218ms p50) | **WINNER vs Kafka** (**634.1k W [+30%]** / 1,650.6k R / **1,963ms p50 [4.2x]**) | **WINNER vs Kafka** (**585.4k W [+20%]** / **3,261.1k R [+75%]** / **2,923ms p50 [2.8x]**) | **WINNER vs Kafka** (**712.6k W [+47%]** / 1,707.1k R / **1,804ms p50 [4.6x]**) | **WINNER vs Kafka** (**575.6k W [+18%]** / 1,719.7k R / **1,959ms p50 [4.2x]**) | **WINNER vs Kafka** (**580.8k W [+19%]** / **1,914.2k R [+3%]** / **2,036ms p50 [4.0x]**) | **WINNER vs Kafka** (**753.4k W [+55%]** / 1,207.2k R / **928ms p50 [8.9x]**) |

---

## 3. Summary & Next Steps

**Overall conclusion:** Under identical RF3 quorum durability, **all six Whitewater SDKs (Rust, Java, Go, .NET, Node.js, and Python) beat Apache Kafka 3.8.0 (Java SDK) on overall write throughput (+18% to +55% higher total writes) and write p50 latency (2.8x to 8.9x lower p50 latency)** across the 6-test suite, while Whitewater Rust and Node.js also beat Kafka's 3-consumer read throughput from a single topology-free Reader (up to **612.7k rec/s**, **+109%**).

**Further improvement ideas:**
1. **Automatic range-route refresh header on epoch/split transitions**: Piggyback updated `(range_id, bounds, owner)` hints on `FSB1` batch responses whenever a range splits, merges, or moves so long-lived producers in all six SDKs refresh their owner-direct routing table with zero extra control round trips.
2. **Multi-range parallel reader prefetch across all SDKs**: Fan out temporary-fetch page requests per Active Range inside Java, Go, .NET, Node.js, and Python readers to lift single-Reader read throughput in every language to the ~600k rec/s Rust ceiling.
3. **Zero-copy native buffer pooling in managed runtimes**: Pool reusable `ByteBuffer` / `ArrayPool<byte>` / `Buffer` slabs across in-flight batches in Java, .NET, and Node.js to eliminate young-generation GC pressure under multi-gigabyte sustained ingestion.
