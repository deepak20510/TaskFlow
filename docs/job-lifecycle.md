# TaskFlow Job Lifecycle

This document describes the state machine, conditional transitions, execution tokens, and error handling governing every job in TaskFlow.

---

## State Transition Diagram

```
                 [ Client POST /jobs ]
                          │
                          ▼
                     ( QUEUED )
                          │
            Worker claims │ Conditional transition
            stream item   │ (where status = 'QUEUED')
                          ▼
                   ( PROCESSING ) ◄─── Lock Heartbeat (auto-renewing)
                    │          │
   Success / Output │          │ Failure / Error
   conditional update          │
   (where token matches)       ├─────────────────────────┐
                    │          │                         │
                    ▼          ▼                         ▼
              ( COMPLETED )   ( Retryable &             ( Non-Retryable OR
                              attempts < maxRetries )   attempts >= maxRetries )
                               │                         │
                               ▼                         ▼
                          ( QUEUED )                  ( DLQ )
                     (Scheduled in Delayed ZSet)         │
                                                         │ Replay via POST /jobs/:id/replay
                                                         ▼
                                                    ( QUEUED )
```

---

## State Descriptions

### 1. `QUEUED`
- Initial state after client submission or recovery.
- Stored in PostgreSQL `Job` table and published to Redis Streams by the Outbox Publisher.
- Eligible to be claimed by an active worker.

### 2. `PROCESSING`
- A worker successfully claims the job using an atomic condition:
  `UPDATE "Job" SET status='PROCESSING', "workerId"=:executionToken WHERE id=:id AND status='QUEUED'`
- The worker maintains a unique execution token `${workerId}:${uuid}` and runs a background heartbeat extending lock TTL every 10 seconds.
- Other workers attempting to claim the same job find `count === 0` and skip it.

### 3. `COMPLETED`
- Terminal state indicating successful processing.
- Only the worker holding the exact `executionToken` can mark the job complete:
  `UPDATE "Job" SET status='COMPLETED', "completedAt"=now() WHERE id=:id AND status='PROCESSING' AND "workerId"=:executionToken`
- Stream message is acknowledged (`XACK`) and removed (`XDEL`) only after database completion is confirmed.

### 4. `DLQ` (Dead-Letter Queue)
- Terminal failure state reached when:
  1. An error is classified as `NonRetryableError` (e.g., malformed payload schema, invalid job type).
  2. Total execution attempts reach or exceed `maxRetries`.
- Jobs in DLQ are retained indefinitely for inspection and can be safely replayed via `POST /jobs/:id/replay`.

---

## Execution Tokens & Lease Safety

To prevent the classic distributed systems race condition where a worker experiences an unexpected pause (e.g., GC pause or network partition) and attempts to write to the database after its lock has expired:
1. Every processing attempt generates a fresh, cryptographically unique `executionToken`.
2. All database updates require `workerId = :executionToken`.
3. If another worker or the recovery scanner took over ownership while the first worker was paused, the first worker's conditional update returns `count === 0`.
4. The preempted worker detects the lost lease and discards its result without overwriting state or acknowledging the message.
