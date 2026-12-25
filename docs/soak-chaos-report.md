# Whitewater Soak & Chaos Verification Report (PASS)

- **Timestamp (UTC):** `2026-12-25T11:13:42.592893+00:00`
- **Git SHA:** `835f88a`
- **Duration:** `122.3s` (target `120.0s`)
- **Topology:** 3-Node RF3 OpenRaft Control Plane (`whitewater-soak`)
- **Workload:** `4` concurrent writers (batch `64`), durable RF3 `FeedReader` + tail reader, chaos interval `35.0s`

## Gate Metrics

| Metric | Value |
| --- | --- |
| Acknowledged writes | `216,768` (`1,772.0` rec/s) |
| Write batch latency p50 / p95 | `137.9 ms` / `176.5 ms` |
| Temporary full-scan verified keys | `216,768` (missing: `0`) |
| Durable RF3 `FeedReader` verified keys | `216,768` (missing: `0`) |
| Chaos faults injected / recovered | `2` / `2` (failures: `0`) |
| Throughput tail stability ratio (last/first half) | `0.96` |
| Peak Node RSS / max RSS growth | `105.6 MiB` / `98.0 MiB` |

## Chaos Fault Timeline

| # | Elapsed (s) | Action | Target | Recovery (s) | Status |
| --- | --- | --- | --- | --- | --- |
| 1 | `42.0` | `restart_follower` | `node2` | `2.01` | `recovered` |
| 2 | `79.3` | `restart_owner` | `node1` | `2.03` | `recovered` |

## Verdict

All durability, convergence, throughput-tail, and memory-bound soak/chaos gates **PASSED**.
