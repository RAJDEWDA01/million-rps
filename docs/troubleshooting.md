# Troubleshooting Runbook — Million RPS Backend

A log of real issues encountered while building, tuning, and load-testing this
cluster, along with root causes, fixes, and prevention checklists.

---

## 1. Grafana RPS Graph Flat at `0` During Active `k6` Load Tests
* **Symptom:** `k6` reported thousands of `200 OK` responses on `/async`, Prometheus showed all targets `UP`, yet Grafana stayed flat at `0`.
* **Root Cause:** `totalRequests` and `totalRedisFallbacks` (`AtomicLong`) were declared and exposed in `MetricsHandler`, but `.incrementAndGet()` was never called inside `AsyncHandler.handle()` or `isAllowed()`.
* **Fix:** Added `totalRequests.incrementAndGet()` at the top of `AsyncHandler` (and `PingHandler`) and `totalRedisFallbacks.incrementAndGet()` inside the Redis `catch` block, then rebuilt and recreated the containers.
* **Prevention:** After adding any new metric, hit `http://localhost/metrics` manually right after sending 1 test request to verify the counter increments from `0` to `1`.

---

## 2. 100% `k6` Failures (`0 B` Received) After Editing `Dockerfile`
* **Symptom:** `k6` reported `100.00%` failed requests with `0 B` sent/received. Checking `docker logs infrastructure-backend1-1` printed:
  `Error: Unable to access jarfile app.jar`
* **Root Cause:** The multi-stage `Dockerfile` copied the Maven fat JAR as `server.jar`, but the updated `CMD` line pointed to `app.jar`, causing all three backend containers to crash immediately on startup.
* **Fix:** Updated the `CMD` line to reference `server.jar` so `COPY` and `CMD` matched, rebuilt the image, and ran `docker compose up -d --force-recreate`.
* **Prevention:** Always run `docker ps` after recreating containers to verify every backend shows `Up` (not `Exited` or `Restarting`) before launching `k6`.

---

## 3. PowerShell `Select-String "GC("` Throws Regex Syntax Error
* **Symptom:** Running `docker logs infrastructure-backend1-1 | Select-String "GC("` failed with:
  `Invalid pattern 'GC(' at offset 3. Not enough )'s.`
* **Root Cause:** PowerShell's `Select-String` treats search patterns as Regular Expressions by default, where `(` starts a capture group and expects a closing `)`.
* **Fix:** Added the `-SimpleMatch` flag for literal text matching:
  `docker logs infrastructure-backend1-1 | Select-String -SimpleMatch "GC(" | Select-Object -Last 15`

---

## 4. Stage D Throughput Dropped to 1,236 RPS & P95 Spiked to 140ms
* **Symptom:** After enabling Prometheus, Generational ZGC (`-Xlog:gc*`), and Kafka callbacks, throughput dropped from ~1,766 RPS to `1,236 RPS` and P95 jumped from `81ms` to `140ms`.
* **Root Cause:** Three compounding factors on a single CPU-constrained laptop:
  1. `System.out.println("Message delivered...")` ran on **every single Kafka callback**—`System.out` uses a `synchronized` lock and triggers continuous Docker log disk I/O on the hot path.
  2. Wildcard GC logging (`-Xlog:gc*`) printed multi-line heap tables during load tests.
  3. Concurrent ZGC threads competed with 10+ Docker containers for the same laptop CPU cores.
* **Fix:** Removed per-request `System.out.println` (logging only exceptions) and avoided verbose wildcard GC logs during benchmarks. Throughput jumped **+72%** to `2,130 RPS` and P95 dropped to `58.67ms`.
* **Prevention:** Never put synchronous console logging on a high-RPS hot path; use non-blocking `AtomicLong` metrics scraped by Prometheus instead.

---

## 5. 14–22 Second Latency Spikes When 2 of 3 Backends Were Stopped
* **Symptom:** Stopping `backend2` and `backend3` produced `0.00


## 6. `502 Bad Gateway` After Restarting Backend Containers in Docker Compose
* **Symptom:** `curl.exe -i http://localhost/async` returned `502 Bad Gateway` immediately after `docker compose up -d` brought stopped backends back online.
* **Root Cause:** Nginx resolves upstream hostnames (`backend1–3`) into internal Docker IPs once at startup and caches them. Restarted backend containers received new internal IPs while the long-running Nginx container still forwarded traffic to the stale IPs.
* **Fix:** Start all backends first, then run `docker compose restart load-balancer` so Nginx flushes its cached IPs and resolves the new container addresses.