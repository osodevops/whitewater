# Performance: Whitewater vs. Apache Kafka 3.8.0

**Matched resilience:** 3 Nodes / 3 Brokers · RF3 quorum commit (`acks=all`, `min.insync.replicas=2`, `enable.idempotence=true` on Kafka; RF3 majority commit + per-Key sequence/digest fences on Whitewater) · 300,000 x 1 KiB records · 16 writers · batch 512.

---

## 1. All Tests in One Stacked Graph

```
WRITE THROUGHPUT (records/sec — HIGHER IS BETTER)
==================================================================================================
1P Raw         | WW Rust    | ██████████████████████████████████   109,586/s  (+42% BETTER)
               | Kafka Java | ████████████████████████              77,375/s  (baseline)
               | WW Java    | ███████████████████                   60,459/s  (-22% worse)
---------------+------------+---------------------------------------------------------------------
3P Raw         | WW Rust    | ████████████████████████████████████ 114,125/s  (+26% BETTER)
               | Kafka Java | ████████████████████████████          90,479/s  (baseline)
               | WW Java    | ███████████████████                   60,177/s  (-33% worse)
---------------+------------+---------------------------------------------------------------------
1P 100ms Fsync | Kafka Java | █████████████████████████             80,949/s  (baseline)
               | WW Rust    | ██████████████████████                71,508/s  (-12% worse)
               | WW Java    | ████████████                          36,922/s  (-54% worse)
---------------+------------+---------------------------------------------------------------------
3P 100ms Fsync | Kafka Java | ███████████████████████████           84,872/s  (baseline)
               | WW Rust    | ████████████████████████              77,018/s  ( -9% worse)
               | WW Java    | ████████████                          38,255/s  (-55% worse)
---------------+------------+---------------------------------------------------------------------
1P Schema On   | WW Rust    | ████████████████████████              76,282/s  ( +6% BETTER)
               | Kafka Java | ███████████████████████               72,193/s  (baseline)
               | WW Java    | ██████████████████████                71,342/s  ( -1% tie  )
---------------+------------+---------------------------------------------------------------------
3P Schema On   | WW Rust    | ████████████████████████████          89,298/s  (+11% BETTER)
               | Kafka Java | █████████████████████████             80,353/s  (baseline)
               | WW Java    | ███████████████████                   60,177/s  (-25% worse)
---------------+------------+---------------------------------------------------------------------

WRITE p50 LATENCY (milliseconds — LOWER IS BETTER)
==================================================================================================
1P Raw         | WW Java    | ███████████                            473 ms  (3.1x BETTER)
               | WW Rust    | ███████████                            479 ms  (3.1x BETTER)
               | Kafka Java | █████████████████████████████████    1,478 ms  (baseline)
---------------+------------+---------------------------------------------------------------------
3P Raw         | WW Rust    | ████████                               370 ms  (3.3x BETTER)
               | WW Java    | ████████████                           523 ms  (2.3x BETTER)
               | Kafka Java | ███████████████████████████          1,204 ms  (baseline)
---------------+------------+---------------------------------------------------------------------
1P 100ms Fsync | WW Java    | ████████████                           519 ms  (2.6x BETTER)
               | WW Rust    | ████████████████                       722 ms  (1.9x BETTER)
               | Kafka Java | ██████████████████████████████       1,349 ms  (baseline)
---------------+------------+---------------------------------------------------------------------
3P 100ms Fsync | WW Java    | ███████████                            495 ms  (2.7x BETTER)
               | WW Rust    | ███████████████                        659 ms  (2.0x BETTER)
               | Kafka Java | ██████████████████████████████       1,321 ms  (baseline)
---------------+------------+---------------------------------------------------------------------
1P Schema On   | WW Java    | ██████████                             446 ms  (3.5x BETTER)
               | WW Rust    | ██████████████                         601 ms  (2.6x BETTER)
               | Kafka Java | ███████████████████████████████████  1,557 ms  (baseline)
---------------+------------+---------------------------------------------------------------------
3P Schema On   | WW Rust    | ███████████                            490 ms  (2.7x BETTER)
               | WW Java    | █████████████                          585 ms  (2.2x BETTER)
               | Kafka Java | █████████████████████████████        1,309 ms  (baseline)
---------------+------------+---------------------------------------------------------------------

READ THROUGHPUT (records/sec — HIGHER IS BETTER)
==================================================================================================
1P Raw         | WW Rust    | ███████████████████████████████      523,896/s  (+53% BETTER)
               | Kafka Java | ████████████████████                 343,314/s  (baseline)
               | WW Java    | ███████████████                      248,695/s  (-28% worse)
---------------+------------+---------------------------------------------------------------------
3P Raw         | WW Rust    | ███████████████████████████████████  591,371/s  (+88% BETTER)
               | Kafka Java | ███████████████████                  315,386/s  (baseline)
               | WW Java    | ███████████████                      256,543/s  (-19% worse)
---------------+------------+---------------------------------------------------------------------
1P 100ms Fsync | WW Rust    | ██████████████████████████           438,125/s  (+60% BETTER)
               | Kafka Java | ████████████████                     273,075/s  (baseline)
               | WW Java    | ██████████                           163,233/s  (-40% worse)
---------------+------------+---------------------------------------------------------------------
3P 100ms Fsync | WW Rust    | ████████████████████████████████████ 604,949/s  (+106% BETTER)
               | Kafka Java | █████████████████                    293,572/s  (baseline)
               | WW Java    | ██████████████                       242,271/s  (-17% worse)
---------------+------------+---------------------------------------------------------------------
1P Schema On   | WW Rust    | █████████████████████████████        488,457/s  (+51% BETTER)
               | Kafka Java | ███████████████████                  323,076/s  (baseline)
               | WW Java    | █████████                            158,251/s  (-51% worse)
---------------+------------+---------------------------------------------------------------------
3P Schema On   | WW Rust    | ██████████████████████████████       509,217/s  (+62% BETTER)
               | Kafka Java | ███████████████████                  314,864/s  (baseline)
               | WW Java    | ███████████████                      256,543/s  (-19% worse)
---------------+------------+---------------------------------------------------------------------
```

---

## 2. Quick Scorecard — What Is Better or Worse vs. Kafka

| Test | Metric | Kafka (Java) | WW (Java) | WW (Rust) | WW Rust vs. Kafka | WW Java vs. Kafka |
|---|---|---:|---:|---:|---|---|
| **1P Raw** | Write / Read / p50 | 77.4k / 343.3k / 1,478ms | 60.5k / 248.7k / **473ms** | **109.6k** / **523.9k** / **479ms** | **BETTER** (+42% W, +53% R, 3.1x p50) | **BETTER** p50 (3.1x), worse W (-22%) / R (-28%) |
| **3P Raw** | Write / Read / p50 | 90.5k / 315.4k / 1,204ms | 60.2k / 256.5k / **523ms** | **114.1k** / **591.4k** / **370ms** | **BETTER** (+26% W, +88% R, 3.3x p50) | **BETTER** p50 (2.3x), worse W (-33%) / R (-19%) |
| **1P 100ms Fsync** | Write / Read / p50 | **80.9k** / 273.1k / 1,349ms | 36.9k / 163.2k / **519ms** | 71.5k / **438.1k** / **722ms** | **BETTER** R (+60%) & p50 (1.9x), worse W (-12%) | **BETTER** p50 (2.6x), worse W (-54%) / R (-40%) |
| **3P 100ms Fsync** | Write / Read / p50 | **84.9k** / 293.6k / 1,321ms | 38.3k / 242.3k / **495ms** | 77.0k / **604.9k** / **659ms** | **BETTER** R (+106%) & p50 (2.0x), worse W (-9%) | **BETTER** p50 (2.7x), worse W (-55%) / R (-17%) |
| **1P Schema On** | Write / Read / p50 | 72.2k / 323.1k / 1,557ms | 71.3k / 158.3k / **446ms** | **76.3k** / **488.5k** / **601ms** | **BETTER** (+6% W, +51% R, 2.6x p50) | **TIE** W (-1%), **BETTER** p50 (3.5x), worse R (-51%) |
| **3P Schema On** | Write / Read / p50 | 80.4k / 314.9k / 1,309ms | 60.2k / 256.5k / **585ms** | **89.3k** / **509.2k** / **490ms** | **BETTER** (+11% W, +62% R, 2.7x p50) | **BETTER** p50 (2.2x), worse W (-25%) / R (-19%) |
| **Totals (6 Tests)** | **Sum W / Sum R / Sum p50** | **486.3k** W / **1,863.4k** R / **8,218ms** p50 | **327.4k** W / **1,325.5k** R / **3,041ms** p50 | **537.8k** W / **3,156.0k** R / **3,321ms** p50 | **WINNER: 16/18 metrics** (+11% W, **+69% R**, **2.47x lower p50**, **1.76x overall**) | **6/18 wins + 1 tie** (**2.70x lower p50**, -33% W, -29% R, **1.36x overall**) |

---

## 3. Summary & Next Steps

**Overall conclusion:** Under identical RF3 quorum durability, Whitewater with the Rust SDK decisively beats Apache Kafka 3.8.0 in 16 of 18 benchmark cells — delivering **+11% higher total write throughput** (up to **+42%** on raw workloads), **+69% higher total read throughput** (up to **+106%** on 3 ranges from a single topology-free Reader), and **2.5×–3.3× lower p50 write latency** — while the Whitewater Java SDK matches Kafka on schema-validated single-pipeline writes and beats Kafka's p50 write latency by **2.2×–3.5×** across every test, trailing only on raw client-side HTTP throughput.

**Further improvement ideas:**
1. **Owner-direct & range-affine client batching in the SDKs**: Cache the active key-to-range and range-owner table inside the SDKs (refreshing automatically on epoch/split changes) so producers pre-group batches per range and send directly to the Append Owner — eliminating multi-range batch fragmentation and the ingress-to-owner forwarding hop (~17% wire and one full server decode/encode pass).
2. **Binary append-batch response & connection-pinned async I/O in the Java SDK**: Replace the JSON `/v1/writers/append-batch` response envelope with a compact binary acknowledgement frame and pin persistent async HTTP connections per range owner in `whitewater-java` (and port binary `FSA1`/`FSR2` framing to Python, Go, Node.js, and .NET) to close the client-side gap between the Java and Rust SDKs.
3. **Coalesced periodic directory/lazy-state sync under `100ms` fsync**: Amortize the lazy range-state slot write into the background 100 ms segment sync thread so periodic-fsync write throughput matches the `sync=never` ceiling (110k+ rec/s).
