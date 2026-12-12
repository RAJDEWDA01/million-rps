# High-Throughput Distributed Backend (Million RPS Lab)

A stateless, horizontally scalable **Java 21** backend built from scratch to
benchmark distributed systems patterns under load: Nginx load balancing,
Redis distributed rate limiting with a fail-open circuit breaker, 12-partition
Kafka async processing, PostgreSQL (HikariCP), and Prometheus/Grafana
observability.

## Architecture
Client (`k6`) -> Nginx Load Balancer -> 3x Stateless Java 21 Virtual Thread Backends -> Redis (Rate Limit + Circuit Breaker) + Kafka (12 Partitions) + PostgreSQL (HikariCP) -> Prometheus & Grafana

## Measured Benchmarks (Local Docker Cluster, 100 VUs)
| Stage | Endpoint & Pipeline | Avg RPS | P50 | P95 | Errors |
|---|---|---:|---:|---:|---:|
| Stage A | `GET /ping` (Zero-allocation in-memory baseline) | 2,264 | 44.43ms | 49.31ms | 0.00% |
| Stage D | `GET /async` (Redis Rate Limit + Circuit Breaker + Kafka) | 2,130 | 46.98ms | 58.67ms | 0.00% |
| Stress | `GET /async` (Ramp 0 to 250 VUs, 50s, 71,783 requests) | 1,434 | 58.26ms | 119.42ms | 0.00% |

## Documentation
* [System Architecture](docs/architecture.md)
* [Full Benchmark History & 1M RPS Capacity Math](docs/benchmark.md)
* [Architecture Decision Records (ADRs)](docs/decisions.md)
* [Troubleshooting Runbook](docs/troubleshooting.md)
* [Systems Engineering Notes](docs/learning-notes.md)

## Quick Start
1. Build image: `cd server && docker build -t million-rps-server .`
2. Start cluster: `cd ../infrastructure && docker compose up -d`
3. Run load test: `cd .. && k6 run stress-test.js`
4. Open Grafana at `http://localhost:3000`