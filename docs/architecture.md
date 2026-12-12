Markdown# System Architecture — Million RPS Backend

## Overview
A stateless, horizontally scalable Java 21 backend engineered to demonstrate
high-throughput distributed systems patterns (load balancing, distributed rate
limiting, asynchronous messaging, fault tolerance, and live observability).

## High-Level Architecture

```text
                        [ k6 Load Generator ]
                                  |
                                  v
                    [ Nginx Reverse Proxy (:80) ]
                     /            |            \
                    v             v             v
            [ Backend 1 ]   [ Backend 2 ]   [ Backend 3 ]   (Java 21 Virtual Threads)
                     \            |            /
           +----------+-----------+-----------+----------+
           |                      |                      |
           v                      v                      v
  [ Redis (:6379) ]      [ Kafka (:9092) ]     [ PostgreSQL (:5432) ]
  Rate Limiting          12-Partition Topic    HikariCP Pool (10 conns)
  + Circuit Breaker      (async_tasks)
                                  |
                                  v
                     [ Virtual Thread Workers ]
                     (Manual Offset Commit)

  Observability: Prometheus scrapes /metrics (every 5s) -> Grafana (:3000)
ComponentsNginx: Reverse proxy and round-robin load balancer distributing traffic across 3 stateless Java instances.Java 21 Backend (SimpleServer): Uses Virtual Threads (newVirtualThreadPerTaskExecutor) for high concurrency without heavy OS thread overhead.Redis: Shared in-memory store for IP-based fixed-window rate limiting across all backend instances. Protected by a fail-open Circuit Breaker (opens for 10s after 3 consecutive failures).Kafka: Decouples HTTP request intake from background work using the async_tasks topic (12 partitions). Background consumers process batches concurrently with Virtual Threads and call commitSync().PostgreSQL + HikariCP: Persistent storage accessed through a bounded connection pool (max 10 connections per instance).Prometheus & Grafana: Scrapes /metrics (http_requests_total, redis_fallbacks_total, redis_circuit_breaker_open, jvm_memory_used_bytes) for real-time dashboards.API EndpointsEndpointPurposeDownstream DependenciesGET /pingStage A zero-allocation baseline ("OK")None (RAM only)GET /asyncStage D production async pipelineRedis + KafkaGET /dbSynchronous SQL query testPostgreSQL (HikariCP)GET /workBounded in-memory queue backpressure demo (503 when full)Local ArrayBlockingQueue(10)GET /metricsPrometheus plain-text metrics scrape targetJVM Runtime + AtomicLong counters