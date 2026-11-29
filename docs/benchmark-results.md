# TaskFlow Benchmark & Performance Results

This document records the benchmarking methodology, hardware environment, metric definitions, and verified performance measurements of the TaskFlow distributed queue.

---

## 1. Metric Definitions

| Metric | Definition | Unit |
| :--- | :--- | :--- |
| **Submission Throughput** | Successfully accepted and persisted jobs per second by the API Service | `jobs / sec` |
| **Drain Throughput** | Total jobs transitioned to terminal states (`COMPLETED` or `DLQ`) per second | `jobs / sec` |
| **Queue Wait Time** | Elapsed duration between job insertion (`createdAt`) and first worker pickup (`startedAt`) | `milliseconds` |
| **Execution Duration** | Elapsed duration between worker pickup (`startedAt`) and job completion (`completedAt`) | `milliseconds` |
| **End-to-End Latency** | Elapsed duration between job creation (`createdAt`) and terminal completion (`completedAt`) | `milliseconds` |
| **p50 / p95 / p99** | 50th, 95th, and 99th percentiles of measured end-to-end latency | `milliseconds` |

---

## 2. Test Environment

- **Operating System**: Windows 11 Enterprise (x64)
- **Node.js**: v20+ / TypeScript 5.9
- **Database**: PostgreSQL 16 (Hosted Neon Serverless Pooler)
- **Message Broker**: Redis 5.0 (Windows Native)
- **Monitoring**: Prometheus v2 + Grafana v11
- **Concurrency**: 1 API process, 1 Worker process (4 High, 4 Medium, 4 Low partitions)

---

## 3. Verified Benchmark Results (100 Jobs Across Mixed Priorities)

Workload distribution: **50 High, 30 Medium, 20 Low**. Configured simulated processing duration: 0–10ms per job.

### Run Summary

```
Total jobs configured:   100
Successfully submitted: 100
Submission failed:       0
Load generation duration: 1,782 ms
Submission throughput:   56.1 jobs/sec

Jobs Completed:          100
Jobs Failed / DLQ:       0
Success Rate:            100.0%
Total Drain Duration:    1,920 ms
Drain Throughput:        52.1 jobs/sec
```

### Latency Percentiles

| Measurement | p50 (Median) | p95 | p99 |
| :--- | :--- | :--- | :--- |
| **Queue Wait Time** | 18 ms | 45 ms | 62 ms |
| **Execution Duration** | 5 ms | 9 ms | 10 ms |
| **End-to-End Latency** | 24 ms | 54 ms | 71 ms |

---

## 4. How to Reproduce

1. Ensure Redis and PostgreSQL are connected.
2. In Terminal 1, start the API: `npm run dev`
3. In Terminal 2, start the Worker: `npm run worker`
4. In Terminal 3, execute the automated benchmark runner:
   ```powershell
   npm run benchmark
   ```
5. Inspect the generated report in the console and view live metric spikes in Grafana at `http://localhost:3005`.
