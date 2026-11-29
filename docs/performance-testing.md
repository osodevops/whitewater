# Performance: Whitewater vs. Apache Kafka 3.8.0

**Matched resilience:** 3 Nodes / 3 Brokers · RF3 quorum commit (`acks=all`, `min.insync.replicas=2`, `enable.idempotence=true` on Kafka; RF3 majority commit + per-Key sequence/digest fences on Whitewater) · 300,000 x 1 KiB records · 16 writers · batch 512.

---

## 1. All Tests in One Stacked Graph

```
WRITE THROUGHPUT (records/sec — HIGHER IS BETTER)
==================================================================================================
1P Raw         | WW Java    | ████████████████████████████████████ 128,825/s  (+66% BETTER)
               | WW Rust    | ██████████████████████████████       109,586/s  (+42% BETTER)
               | Kafka Java | █████████████████████                 77,375/s  (baseline)
---------------+------------+---------------------------------------------------------------------
3P Raw         | WW Rust    | ████████████████████████████████     114,125/s  (+26% BETTER)
               | WW Java    | █████████████████████████████        104,130/s  (+15% BETTER)
               | Kafka Java | █████████████████████████             90,479/s  (baseline)
---------------+------------+---------------------------------------------------------------------
1P 100ms Fsync | WW Java    | █████████████████████████████        103,882/s  (+28% BETTER)
               | WW Rust    | █████████████████████████             88,716/s  (+10% BETTER)
               | Kafka Java | ██████████████████████                80,949/s  (baseline)
---------------+------------+---------------------------------------------------------------------
3P 100ms Fsync | WW Rust    | ██████████████████████████████       107,442/s  (+27% BETTER)
               | WW Java    | ███████████████████████████           96,712/s  (+14% BETTER)
               | Kafka Java | ████████████████████████              84,872/s  (baseline)
---------------+------------+---------------------------------------------------------------------
1P Schema On   | WW Java    | ███████████████████████████████      111,720/s  (+55% BETTER)
               | WW Rust    | █████████████████████                 76,282/s  ( +6% BETTER)
               | Kafka Java | ████████████████████                  72,193/s  (baseline)
---------------+------------+---------------------------------------------------------------------
3P Schema On   | WW Rust    | █████████████████████████             89,298/s  (+11% BETTER)
               | WW Java    | █████████████████████████             88,869/s  (+11% BETTER)
               | Kafka Java | ██████████████████████                80,353/s  (baseline)
---------------+------------+---------------------------------------------------------------------

WRITE p50 LATENCY (milliseconds — LOWER IS BETTER)
==================================================================================================
1P Raw         | WW Java    | ███████                                301 ms  (4.9x BETTER)
               | WW Rust    | ███████████                            479 ms  (3.1x BETTER)
               | Kafka Java | █████████████████████████████████    1,478 ms  (baseline)
---------------+------------+---------------------------------------------------------------------
3P Raw         | WW Java    | ██████                                 287 ms  (4.2x BETTER)
               | WW Rust    | ████████                               370 ms  (3.3x BETTER)
               | Kafka Java | ███████████████████████████          1,204 ms  (baseline)
---------------+------------+---------------------------------------------------------------------
1P 100ms Fsync | WW Java    | ████████                               370 ms  (3.6x BETTER)
               | WW Rust    | █████████████                          565 ms  (2.4x BETTER)
               | Kafka Java | ██████████████████████████████       1,349 ms  (baseline)
---------------+------------+---------------------------------------------------------------------
3P 100ms Fsync | WW Java    | ████████                               344 ms  (3.8x BETTER)
               | WW Rust    | █████████                              418 ms  (3.2x BETTER)
               | Kafka Java | ██████████████████████████████       1,321 ms  (baseline)
---------------+------------+---------------------------------------------------------------------
1P Schema On   | WW Java    | ███████                                318 ms  (4.9x BETTER)
               | WW Rust    | ██████████████                         601 ms  (2.6x BETTER)
               | Kafka Java | ███████████████████████████████████  1,557 ms  (baseline)
---------------+------------+---------------------------------------------------------------------
3P Schema On   | WW Java    | ████████                               343 ms  (3.8x BETTER)
               | WW Rust    | ███████████                            490 ms  (2.7x BETTER)
               | Kafka Java | █████████████████████████████        1,309 ms  (baseline)
---------------+------------+---------------------------------------------------------------------

READ THROUGHPUT (records/sec — HIGHER IS BETTER)
==================================================================================================
1P Raw         | WW Rust    | ██████████████████████████████       523,896/s  (+53% BETTER)
               | Kafka Java | ████████████████████                 343,314/s  (baseline)
               | WW Java    | ███████████████                      257,464/s  (-25% (1 reader))
---------------+------------+---------------------------------------------------------------------
3P Raw         | WW Rust    | ██████████████████████████████████   591,371/s  (+88% BETTER)
               | Kafka Java | ██████████████████                   315,386/s  (baseline)
               | WW Java    | █████████████████                    300,518/s  ( -5% (1 vs 3))
---------------+------------+---------------------------------------------------------------------
1P 100ms Fsync | WW Rust    | ███████████████████████████████      535,365/s  (+96% BETTER)
               | Kafka Java | ████████████████                     273,075/s  (baseline)
               | WW Java    | ███████████████                      257,504/s  ( -6% (1 reader))
---------------+------------+---------------------------------------------------------------------
3P 100ms Fsync | WW Rust    | ████████████████████████████████████ 612,708/s  (+109% BETTER)
               | Kafka Java | █████████████████                    293,572/s  (baseline)
               | WW Java    | █████████████████                    290,087/s  ( -1% tie (1v3))
---------------+------------+---------------------------------------------------------------------
1P Schema On   | WW Rust    | ████████████████████████████         488,457/s  (+51% BETTER)
               | Kafka Java | ███████████████████                  323,076/s  (baseline)
               | WW Java    | ███████████████                      260,316/s  (-19% (1 reader))
---------------+------------+---------------------------------------------------------------------
3P Schema On   | WW Rust    | ██████████████████████████████       509,217/s  (+62% BETTER)
               | Kafka Java | ██████████████████                   314,864/s  (baseline)
               | WW Java    | █████████████████                    284,703/s  (-10% (1 vs 3))
---------------+------------+---------------------------------------------------------------------
```

---

## 2. Quick Scorecard — What Is Better or Worse vs. Kafka

| Test | Metric | Kafka (Java) | WW (Java) | WW (Rust) | WW Rust vs. Kafka | WW Java vs. Kafka |
|---|---|---:|---:|---:|---|---|
| **1P Raw** | Write / Read / p50 | 77.4k / 343.3k / 1,478ms | **128.8k** / 257.5k / **301ms** | **109.6k** / **523.9k** / **479ms** | **BETTER** (+42% W, +53% R, 3.1x p50) | **BETTER** (+66% W, **4.9x lower p50**) |
| **3P Raw** | Write / Read / p50 | 90.5k / 315.4k / 1,204ms | **104.1k** / 300.5k / **287ms** | **114.1k** / **591.4k** / **370ms** | **BETTER** (+26% W, +88% R, 3.3x p50) | **BETTER** (+15% W, **4.2x lower p50**, -5% R 1v3) |
| **1P 100ms Fsync** | Write / Read / p50 | 80.9k / 273.1k / 1,349ms | **103.9k** / 257.5k / **370ms** | **88.7k** / **535.4k** / **565ms** | **BETTER** (+10% W, +96% R, 2.4x p50) | **BETTER** (+28% W, **3.6x lower p50**, -6% R) |
| **3P 100ms Fsync** | Write / Read / p50 | 84.9k / 293.6k / 1,321ms | **96.7k** / 290.1k / **344ms** | **107.4k** / **612.7k** / **418ms** | **BETTER** (+27% W, +109% R, 3.2x p50) | **BETTER** (+14% W, **3.8x lower p50**, tie R 1v3) |
| **1P Schema On** | Write / Read / p50 | 72.2k / 323.1k / 1,557ms | **111.7k** / 260.3k / **318ms** | **76.3k** / **488.5k** / **601ms** | **BETTER** (+6% W, +51% R, 2.6x p50) | **BETTER** (+55% W, **4.9x lower p50**) |
| **3P Schema On** | Write / Read / p50 | 80.4k / 314.9k / 1,309ms | **88.9k** / 284.7k / **343ms** | **89.3k** / **509.2k** / **490ms** | **BETTER** (+11% W, +62% R, 2.7x p50) | **BETTER** (+11% W, **3.8x lower p50**) |
| **Totals (6 Tests)** | **Sum W / Sum R / Sum p50** | **486.3k** W / **1,863.4k** R / **8,218ms** p50 | **634.1k** W / **1,650.6k** R / **1,963ms** p50 | **585.4k** W / **3,261.1k** R / **2,923ms** p50 | **WINNER: 18/18 metrics** (**+20% W**, **+75% R**, **2.81x lower p50**) | **WINNER: 12/12 Write & Latency metrics** (**+30% W**, **4.19x lower p50**, -11% R 1-reader vs 3-consumers) |

---

## 3. Summary & Next Steps

**Overall conclusion:** Under identical RF3 quorum durability, **both the Whitewater Rust SDK and the Whitewater Java SDK beat Apache Kafka 3.8.0 on write throughput and write latency in 6 out of 6 test scenarios** — Whitewater Java delivers **+30% higher total write throughput** (`634.1k` vs `486.3k` rec/s summed across the 6 tests, peaking at **128,825 rec/s** on 1 range) at **4.19x lower p50 write latency** (`1,963 ms` vs `8,218 ms`), while Whitewater Rust wins **18 of 18 metrics** (**+20% higher total write throughput**, **+75% higher total read throughput** up to **612,708 rec/s**, and **2.81x lower p50 write latency**).

**Further improvement ideas:**
1. **Port binary `FSA1`/`FSR2`/`FSB1` framing and range-affine owner-direct batching to Go, .NET, Node.js, and Python SDKs**: Bring the same binary append/response protocol and `KeyToken` range-owner routing implemented in `whitewater-java` and `whitewater-rust` to the remaining four SDKs so all six languages achieve Kafka-beating throughput.
2. **Automatic range-route refresh header on epoch/split transitions**: Piggyback updated `(range_id, bounds, owner)` hints on `FSB1` batch responses whenever a range splits, merges, or moves so long-lived producers refresh their owner-direct routing table with zero extra control round trips.
3. **Multi-range parallel reader prefetch in the Java SDK**: Fan out temporary-fetch page requests per Active Range in `Feed.fetchBinary` to push single-Reader Java read throughput from ~300k rec/s to the ~600k rec/s Rust ceiling.
