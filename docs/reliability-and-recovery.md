# TaskFlow Reliability & Failure Recovery

This document explains how TaskFlow prevents message loss, recovers from process crashes, handles network partitions, and enforces graceful shutdowns.

---

## 1. At-Least-Once Delivery Guarantees

TaskFlow provides **durable, at-least-once message delivery**:

1. **Transactional Outbox**:
   - `Job` and `OutboxEvent` are written within the same PostgreSQL ACID transaction.
   - If Redis is down when a job is submitted, the job is not lost; it remains `PENDING` in the outbox table until Redis recovers.
2. **Pending Entries List (PEL)**:
   - Redis Streams consumer groups maintain message IDs in the stream's PEL.
   - A message is never removed from Redis upon delivery. It remains pending until the worker confirms successful processing via `XACK`.
3. **Idempotent Workers**:
   - Because at-least-once systems can deliver duplicate messages, workers check both a Redis idempotency cache and PostgreSQL terminal states before executing business logic.

---

## 2. Worker Crash Recovery

If a worker crashes mid-execution (power failure, OOM killer, unhandled exception):

1. **Detection**:
   - The worker's registration key `active_worker:${workerId}` expires in Redis (15s TTL).
   - In-flight jobs remain unacknowledged in the Redis Stream's Pending Entries List.
2. **Stream Message Autoclaim (`XAUTOCLAIM`)**:
   - Surviving workers run `RedisStreamQueue.claimAbandonedJob` with a 30-second idle threshold.
   - Messages abandoned by the dead worker are automatically claimed and reassigned to active consumers.
3. **Database State Reconciliation**:
   - The `recovery-service/scanner.ts` scans for jobs stuck in `PROCESSING` longer than 60 seconds with no active lock.
   - It performs a conditional update:
     `UPDATE "Job" SET status='QUEUED' WHERE id=:id AND status='PROCESSING' AND "workerId"=:staleToken`
   - In the same transaction, it inserts a replacement `OutboxEvent` to re-dispatch the job.

---

## 3. Distributed Locking & Auto-Renewing Heartbeats

```
[ Worker Thread ]                             [ Redis Lock Key ]
       │                                              │
       ├──── acquireLockWithHeartbeat(TTL = 30s) ────►│ (Set lock:jobId = token, EX 30)
       │                                              │
       │ (Starts 10s background interval)             │
       ├──── compareAndExpireScript(token, 30s) ─────►│ (TTL refreshed to 30s)
       │                                              │
       │ (Processing finishes)                        │
       ├──── compareAndDeleteScript(token) ──────────►│ (Key safely deleted)
```

- **Safe Deletion**: A worker only deletes a lock if the stored value matches its own unique `executionToken`.
- **Safe Renewal**: The lock TTL is extended every 10 seconds via Lua compare-and-expire as long as the worker process is healthy.
- **Auto-Expiration**: If the worker process dies abruptly, the lock automatically expires after 30 seconds, allowing recovery without manual intervention.

---

## 4. Graceful Shutdown Protocol

When a worker receives `SIGINT` or `SIGTERM`:

1. **Stop Ingestion**: Sets `isShuttingDown = true` to immediately cease polling new stream messages.
2. **Drain Active Jobs**: Waits up to 15 seconds for in-flight tasks to finish and commit their state.
3. **Release Leases**: Releases all partition leases via Lua compare-and-delete.
4. **Deregister**: Removes worker ID from `workers:active_set`.
5. **Clean Connection Teardown**: Closes Redis client connections and disconnects the Prisma PostgreSQL client pool.
6. **Exit**: Exits cleanly with status code `0`.
