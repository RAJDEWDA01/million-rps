# Systems Engineering Learning Notes

A concise reference of the core backend, concurrency, networking, and
distributed systems concepts learned while building the Million RPS project.

---

## 1. Performance Fundamentals
* **Latency:** How long a single request takes from start to finish (measured in `ms`).
* **Throughput (RPS / QPS):** How many requests the system completes per second.
* **Percentiles (P50, P95, P99):**
  * **P50 (Median):** 50% of requests were faster than this number.
  * **P95 / P99 (Tail Latency):** 95% or 99% of requests were faster. Averages hide slow outliers—production SLAs almost always target P95/P99.
* **Little's Law:** $\text{RPS} = \frac{\text{Concurrency}}{\text{Average Latency}}$.
* **Knee of the Curve:** The saturation point where adding more Virtual Users stops increasing RPS and causes latency to spike sharply due to queueing.

---

## 2. Concurrency & Java 21
* **Concurrency vs. Parallelism:** Concurrency is *dealing with* many tasks at once (interleaving); parallelism is *executing* multiple tasks at the exact same instant across multiple CPU cores.
* **Platform Threads vs. Virtual Threads:**
  * Traditional OS threads cost ~1 MB of RAM each and block an OS thread while waiting on network/DB I/O.
  * **Java 21 Virtual Threads** are lightweight JVM-managed threads; when one blocks on I/O, the JVM unmounts it from the carrier OS thread so another task can run immediately.
* **JVM Garbage Collection (GC):**
  * High-RPS servers allocate thousands of short-lived objects (`String`, `UUID`, `byte[]`) per second.
  * **Stop-The-World (STW) pauses** freeze application threads while GC cleans memory, causing P99 spikes.
  * **G1GC** optimizes balanced throughput; **Generational ZGC** trades extra CPU overhead for sub-millisecond pause times.

---

## 3. Databases, Caching & Messaging
* **Connection Pooling (HikariCP):** Opening a fresh TCP + SQL connection per request is expensive and overwhelms PostgreSQL. A bounded pool reuses pre-opened connections safely.
* **Caching & Redis:** RAM access is orders of magnitude faster than disk I/O. Redis provides a shared, in-memory data store across stateless backend instances (used here for distributed fixed-window rate limiting with atomic `INCR` + `EXPIRE`).
* **Asynchronous Messaging (Kafka):**
  * **Producer** drops events onto a **Topic** split into **Partitions** (parallel lanes).
  * **Consumer Groups** read partitions concurrently; disabling auto-commit and calling `commitSync()` after processing prevents silent message loss.

---

## 4. Resilience & Traffic Protection
* **Rate Limiting:** Protects the backend from abusive clients or traffic floods by returning `429 Too Many Requests` once a quota is exceeded.
* **Backpressure:** Using bounded queues (`ArrayBlockingQueue`) and rejecting excess work fast (`503 Service Unavailable`) instead of letting queues grow until the server runs out of memory (OOM).
* **Circuit Breaker & Graceful Degradation:** After repeated downstream failures (e.g., 3 consecutive Redis errors), the circuit **opens** for a cooldown window and **fails-open** (skipping Redis so requests still reach Kafka instead of crashing the whole API).

---

## 5. Scaling, Networking & Distributed Systems
* **Reverse Proxy & Load Balancer (Nginx):** Sits in front of backend servers, hides internal IPs, and distributes incoming requests across healthy instances.
* **Vertical vs. Horizontal Scaling:** Vertical = upgrading one machine (hits a hardware ceiling); Horizontal = adding more machines behind a load balancer.
* **Stateless Architecture:** Keeping zero shared user state in local application RAM so any backend instance can handle any request—and any instance can crash without losing user state.
* **Replication vs. Sharding:**
  * **Replication:** Copying the same data across Leader/Follower nodes (scales **reads** and fault tolerance).
  * **Sharding (Partitioning):** Splitting data across nodes by key, e.g., `floorMod(hash(userId), totalShards)` (scales **writes** and storage).
* **Eventual Consistency:** Asynchronous replication or Kafka background processing means replicas/workers briefly lag behind writes before converging.

---

## 6. Observability & Capacity Planning
* **Three Pillars of Observability:** **Logs** (discrete events), **Metrics** (numeric counters/gauges scraped by Prometheus and graphed in Grafana), and **Traces** (end-to-end request paths).
* **Load Testing Stages:** Warm-up (lets the JVM JIT compiler optimize hot paths) → Normal Load → Stress Ramp → Cool-down, guarded by automated pass/fail **Thresholds**.
* **Capacity Math:**
  * Target **60–70% max CPU** (never 100%) to leave headroom for spikes and node failovers.
  * Remember **bytes vs. bits**: $1\text{ MB/s} = 8\text{ Mbps}$, so $1\text{M req/s} \times 500\text{ bytes} = 500\text{ MB/s} = 4\text{ Gbps}$.
  * Always distinguish **Stage A** (in-memory `"OK"`) from **Stage D** (realistic distributed workload) and account for the load generator bottleneck on local hardware.