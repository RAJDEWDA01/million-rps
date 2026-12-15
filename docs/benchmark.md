# Performance Benchmarks — Million RPS Backend

## Test Environment (Hardware Reality)
* **Host Machine:** Single local Windows laptop running Docker Desktop (WSL2)
* **Load Generator:** `k6` running locally on the same machine as the cluster
* **Cluster Topology:** 10+ containers sharing one CPU/network stack (`nginx`, `backend1–3`, `redis`, `kafka`, `postgres`, `prometheus`, `grafana`)
* **Important Note:** Local benchmarks measure relative architectural improvements and pinpoint bottlenecks; they do not represent a dedicated multi-node production cluster.

---

## Measured Results (Key Milestones)

| Version | Architecture / Test Scenario | VUs & Duration | Avg RPS | P50 (Med) | P95 | Max | Error Rate |
|---|---|---|---:|---:|---:|---:|---:|
| V18 | Async Kafka (1 Partition, Default G1GC) | 100 VUs, 10s | 2,041 | 48.33ms | 56.96ms | 207.33ms | 0.00% |
| V20 | Async Kafka (12 Partitions + Redis Rate Limit) | 100 VUs, 10s | 1,766 | 53.76ms | 81.72ms | 528.55ms | 0.00% |
| V24 | + Prometheus/Grafana + Generational ZGC (`-Xlog:gc*`) | 100 VUs, 20s | 1,236 | 72.18ms | 140.42ms | 458.51ms | 0.00% |
| V25 | Stress Test (`0 → 20 → 100 → 250 → 0` VUs ramp) | Up to 250 VUs, 50s | 1,434 | 58.26ms | 119.42ms | 258.67ms | 0.00% |
| V26 | Stateless Failover (2 of 3 backends stopped) | 100 VUs, 10s | 6.6 | 14.49s | 22.66s | 22.70s | 0.00% |
| **V29 (Stage D)** | **Full Pipeline (`/async`, hot-path `println` removed)** | **100 VUs, 15s** | **2,130** | **46.98ms** | **58.67ms** | **140.01ms** | **0.00%** |
| **V29 (Stage A)** | **Zero-Allocation Baseline (`/ping` → `"OK"`)** | **100 VUs, 15s** | **2,264** | **44.43ms** | **49.31ms** | **95.12ms** | **0.00%** |

*(Optional: Add your earlier V1–V17 local baseline rows above if you saved them from earlier runs.)*

---

## Key Takeaways From the Data

1. **Hot-Path Logging Bottleneck (V24 → V29 Stage D):**
   Removing a single `System.out.println` inside the Kafka producer callback increased throughput by **+72%** (`1,236 → 2,130 RPS`) and cut P95 latency in half (`140.42ms → 58.67ms`) by eliminating synchronized I/O lock contention.
2. **GC Trade-offs Under CPU Contention (V20 → V24):**
   Switching from default G1GC to concurrent Generational ZGC with verbose `-Xlog:gc*` logging reduced raw throughput on a CPU-constrained laptop because ZGC's concurrent threads competed with 10+ Docker containers for the same CPU cores.
3. **Warm-Up Matters for the JVM (V25):**
   Adding a 10-second warm-up ramp (`0 → 20 VUs`) allowed the JIT compiler and connection pools to warm up before peak load (`250 VUs`), passing both SLA thresholds (`p(95) < 250ms` and `errors < 1%`).
4. **Failover Works, Timeouts Matter (V26):**
   Killing 2 out of 3 Java backends resulted in **0% failed requests** (proving stateless failover), but median latency spiked to `14.49s` because Nginx waited on default upstream connection timeouts before retrying the healthy node.
5. **Isolating the Local Ceiling (Stage A vs. Stage D):**
   Comparing `/ping` (`2,264 RPS`, `44.43ms` med) against `/async` (`2,130 RPS`, `46.98ms` med) proved that Redis rate limiting + async Kafka queuing added only **~2.55ms** of latency—~94% of local latency came from the Windows/WSL2 Docker network bridge, Nginx, and `com.sun.net.httpserver.HttpServer` sharing one laptop CPU.

---

## Capacity Planning Extrapolation (Path to 1,000,000 RPS)

Moving off a single laptop onto dedicated Linux servers (using a production HTTP server like Netty/Undertow and distributed `k6` load generators) changes the per-node capacity:

| Layer | Estimated Production Requirement (Stage D @ 1M RPS, ~65% CPU Target) |
|---|---|
| Edge Load Balancers | 10–15 tuned Nginx / HAProxy nodes (behind DNS / Anycast) |
| Java API Servers | ~130–150 stateless 8-core servers (~10K RPS/node) |
| Redis Cluster | 10 primary shards + 10 replicas (20 nodes, ~100K ops/sec per shard) |
| Kafka Cluster | 12–15 brokers with Replication Factor 3 |
| External Bandwidth | ~4 Gbps minimum (`1M req/s × 500 bytes × 8 bits`), 10–20 Gbps provisioned |

| **V30A** | **Fast Failover (`1s` timeout + `max_fails=2 fail_timeout=15s`, 2 of 3 backends stopped)** | **100 VUs, 10s** | **1,609** | **51.88ms** | **85.79ms** | **2.11s** | **0.00%** |
