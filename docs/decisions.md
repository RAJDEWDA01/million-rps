# Architecture Decision Records (ADRs)

This document captures the key technical decisions made while evolving the
Million RPS backend, the alternatives considered, and the trade-offs accepted.

---

## ADR-01: Java 21 Virtual Threads over Fixed OS Thread Pools
* **Context:** High concurrency with blocking I/O (Redis, Kafka, PostgreSQL) quickly exhausts traditional platform thread pools, causing requests to queue or consume excessive RAM (~1 MB per OS thread).
* **Decision:** Use `Executors.newVirtualThreadPerTaskExecutor()` for both the HTTP server and Kafka consumer batch workers.
* **Alternatives Considered:** Fixed platform thread pools (`newFixedThreadPool`) or reactive/non-blocking frameworks (WebFlux/Netty).
* **Trade-offs:** Virtual Threads give simple, readable synchronous-style code with massive concurrency at low memory cost, though CPU-bound bottlenecks still require horizontal scaling across more cores/machines.

---

## ADR-02: Asynchronous Processing with Kafka (12 Partitions)
* **Context:** Performing slow work (e.g., 500ms I/O tasks or database writes) synchronously inside HTTP handlers caps throughput and causes high latency under load.
* **Decision:** Accept requests at `/async`, immediately publish an event to Kafka topic `async_tasks` (12 partitions), return `200 OK` with a ticket ID, and process tasks asynchronously in background consumer workers with manual offset commits (`ENABLE_AUTO_COMMIT_CONFIG = "false"` + `commitSync()`).
* **Alternatives Considered:** Synchronous HTTP processing or an in-memory `BlockingQueue` (which loses unprocessed jobs on container crash and cannot scale across instances).
* **Trade-offs:** Dramatically improves API response latency and absorbs traffic spikes, at the cost of introducing **eventual consistency** (the HTTP `200 OK` confirms the task is queued, not yet finished).

---

## ADR-03: Distributed Redis Rate Limiting with a Fail-Open Circuit Breaker
* **Context:** Storing rate-limit counters in local Java RAM (`HashMap`) breaks once multiple backend instances run behind Nginx. However, making every request depend strictly on Redis creates a single point of failure.
* **Decision:** Store per-IP fixed-window counters in a shared **Redis** instance, wrapped in a **Circuit Breaker** (opens for 10 seconds after 3 consecutive Redis failures) configured to **fail-open**.
* **Alternatives Considered:** Local in-memory rate limiting (inaccurate across nodes) or fail-closed on Redis failure (blocks all legitimate users during a Redis outage).
* **Trade-offs:** Prioritizes **availability** over strict rate-limit enforcement during a Redis outage; fallback events are tracked via `redis_fallbacks_total` and `redis_circuit_breaker_open` in Prometheus.

---

## ADR-04: Stateless Application Tier Behind Nginx Reverse Proxy
* **Context:** Reaching high RPS requires adding more server instances horizontally without breaking user sessions or shared counters.
* **Decision:** Keep all Java backend instances strictly stateless (no shared user state in local RAM) behind an **Nginx** round-robin load balancer.
* **Alternatives Considered:** Vertical scaling only (single large server) or sticky sessions.
* **Trade-offs:** Enables seamless horizontal scaling and fault tolerance (verified by stopping 2 of 3 backends with 0% errors), but requires aggressive Nginx upstream timeouts/health checks in production to avoid 14–22s latency spikes when a node dies.

---

## ADR-05: Bounded HikariCP Connection Pool for PostgreSQL
* **Context:** Opening a fresh TCP + database connection per HTTP request is slow and quickly exhausts PostgreSQL's connection limits.
* **Decision:** Use **HikariCP** with a strict maximum pool size (`10` connections per backend instance) to reuse existing database connections safely.
* **Alternatives Considered:** Unpooled `DriverManager.getConnection()` per request or oversized connection pools (e.g., 200+ connections per instance, which causes DB thrashing).
* **Trade-offs:** Protects PostgreSQL from connection exhaustion and cuts query latency, while capping simultaneous synchronous DB queries per container.

---

## ADR-06: JVM Garbage Collector Selection (G1GC vs. Generational ZGC)
* **Context:** High-RPS endpoints allocate tens of thousands of short-lived objects (`UUID`, `String`, `ProducerRecord`) per second, creating GC pressure.
* **Decision:** Benchmarked **Generational ZGC** (`-XX:+UseZGC -XX:+ZGenerational`) against default **G1GC** with bounded heap limits (`-Xms256m -Xmx512m`) and removed verbose wildcard logging (`-Xlog:gc*`).
* **Trade-offs:** On a CPU-constrained single machine running 10+ Docker containers, ZGC's concurrent background work traded raw throughput for sub-millisecond pause times. In production, ZGC excels on multi-core servers with large heaps and strict P99 SLAs, while G1GC remains strong for throughput on smaller CPU-limited containers.

---

## ADR-07: Eliminating Synchronous Console Logging on the Hot Path
* **Context:** `System.out.println(...)` inside the Kafka producer callback executed on every `/async` request.
* **Decision:** Remove per-request `System.out.println` statements and log only errors/exceptions on the hot path.
* **Trade-offs:** Removing synchronized stdout locking and Docker log I/O lifted Stage D throughput by **+72%** (`1,236 → 2,130 RPS`) and halved P95 latency (`140.42ms → 58.67ms`). Production observability relies on lightweight `AtomicLong` Prometheus counters instead of per-request stdout logs.