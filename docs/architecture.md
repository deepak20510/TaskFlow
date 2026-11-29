# TaskFlow Architecture

## System Overview

TaskFlow is a custom distributed job queue system designed for high reliability, tenant isolation, and predictable priority scheduling without relying on heavy external queue frameworks.

```
[ Client / Producer ]
        │  (HTTP POST /jobs with JWT or API Key)
        ▼
[ API Service (Express + Zod) ]
        │
        ├─► [ PostgreSQL (ACID Transaction) ]
        │       ├── Job Entity (status: QUEUED)
        │       └── OutboxEvent Entity (status: PENDING)
        │
[ Outbox Publisher Daemon ]
        │  (Claims PENDING rows & publishes to Redis)
        ▼
[ Redis Streams (12 Priority & Tenant Partitions) ]
        ▲
        │  (XREADGROUP & XAUTOCLAIM by consumer group)
[ Worker Service Fleet ]
        ├── Dynamic Partition Leasing (Lua scripts)
        ├── 5:2:1 Weighted Fair-Share Priority Scheduler
        ├── Distributed Lock Heartbeat & Fencing
        └── Conditional DB State Updates (PROCESSING -> COMPLETED / DLQ)
```

---

## Architectural Components

### 1. API Service
- **Ingestion & Validation**: Validates payloads and job parameters using Zod schemas.
- **Tenant Isolation**: Derives tenant and user identity strictly from authenticated JWT tokens or verified API keys.
- **Rate Limiting & Backpressure**: Protects cluster capacity using Redis Token Buckets with TTL and queue-depth thresholding.
- **Transactional Outbox**: Persists both the `Job` and `OutboxEvent` within a single PostgreSQL ACID transaction.

### 2. Transactional Outbox Relay
- **Dual-Write Elimination**: Avoids network inconsistencies between PostgreSQL and Redis.
- **At-Least-Once Delivery**: The outbox publisher claims pending events atomically and calls `XADD` on Redis Streams.
- **Immediate + Background Daemon**: Newly created jobs trigger immediate publication; the background scanner guarantees recovery if immediate publication encounters network blips.

### 3. Redis Streams Storage Tier
- **12 Partitioned Streams**:
  - `high_priority_stream:0` to `3`
  - `medium_priority_stream:0` to `3`
  - `low_priority_stream:0` to `3`
- **Tenant Routing**: Computed via `hashString(tenantId) % 4`, ensuring hot tenants do not starve other tenants.
- **Consumer Groups & PEL**: Tracks in-flight jobs in the Pending Entries List (PEL) until explicitly acknowledged with `XACK`.

### 4. Worker Service Engine
- **Cooperative Partition Balancing**: Workers register heartbeats in Redis and lease fair-share subsets of the 12 stream partitions.
- **5:2:1 Weighted Scheduler**: Allocates processing cycles in a 5:2:1 ratio (High:Medium:Low) to prevent low-priority starvation.
- **Distributed Lock with Auto-Heartbeat**: Acquires exclusive execution ownership with background renewal for long-running tasks.
- **Non-Blocking Retries**: Schedules retryable failures in a Redis Sorted Set using exponential backoff with full jitter, freeing the worker thread immediately.

---

## Design Trade-Offs

| Decision | Alternative Considered | Why Selected in TaskFlow | Trade-Off |
| :--- | :--- | :--- | :--- |
| **Redis Streams** | Redis Lists (`BLPOP`) | Prevents message loss on worker crash via PEL and `XACK`. | Slightly more command overhead than simple list pops. |
| **Transactional Outbox** | Direct Redis Publish | Solves the dual-write problem; guarantees zero lost jobs on network splits. | Adds an asynchronous outbox table and publisher relay. |
| **5:2:1 Weighted Scheduler** | Strict Priority Drain | Prevents starvation of medium and low priority jobs. | High priority throughput is capped at ~62.5% during saturated mixed loads. |
| **Fixed 4 Partitions** | Dynamic Consistent Hashing | Simple, predictable, easy to inspect, zero operational drift. | Cannot dynamically reshard streams without a migration step. |
