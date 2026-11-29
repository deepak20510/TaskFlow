import prisma from "../../api-service/dbclient";
import { RedisStreamQueue } from "../redis/streamQueue";
import { DistributedLockManager } from "../redis/lockManager";

export class OutboxPublisher {
  private static isRunning = false;
  private static daemonInterval: NodeJS.Timeout | null = null;
  private static readonly MAX_ATTEMPTS = 10;
  private static readonly BATCH_SIZE = 50;
  private static readonly LOCK_KEY = "outbox:publisher:lock";

  /**
   * Process and publish pending outbox events with atomic locking to support multiple instances
   */
  static async publishPendingEvents(): Promise<{ processed: number; succeeded: number; failed: number }> {
    // Acquire a distributed lock to prevent multiple publishers from racing on the same batch
    const lock = await DistributedLockManager.acquireLock(this.LOCK_KEY, 10);
    if (!lock.acquired) {
      return { processed: 0, succeeded: 0, failed: 0 };
    }

    let processed = 0;
    let succeeded = 0;
    let failed = 0;

    try {
      const pendingEvents = await prisma.outboxEvent.findMany({
        where: {
          status: "PENDING",
          attempts: { lt: this.MAX_ATTEMPTS },
        },
        orderBy: { createdAt: "asc" },
        take: this.BATCH_SIZE,
      });

      if (pendingEvents.length === 0) {
        return { processed: 0, succeeded: 0, failed: 0 };
      }

      processed = pendingEvents.length;

      // Fan-out Redis XADD calls concurrently (capped at 10 in-flight at once)
      const CONCURRENCY = 10;
      const results: { event: typeof pendingEvents[0]; error?: any }[] = [];

      for (let i = 0; i < pendingEvents.length; i += CONCURRENCY) {
        const batch = pendingEvents.slice(i, i + CONCURRENCY);
        const settled = await Promise.allSettled(
          batch.map(async (event) => {
            const payload = typeof event.payload === "string" ? JSON.parse(event.payload) : event.payload;
            await RedisStreamQueue.publishJob(event.streamName, {
              id: event.jobId,
              outboxEventId: event.id,
              userId: payload.userId,
              type: payload.type,
              payload: payload.payload,
              priority: payload.priority,
              maxRetries: payload.maxRetries,
              attempts: payload.attempts,
              fencingToken: payload.fencingToken,
              createdAt: payload.createdAt,
              traceId: payload.traceId,
            });
            return event;
          }),
        );

        for (let j = 0; j < settled.length; j++) {
          const outcome = settled[j];
          if (outcome.status === "fulfilled") {
            results.push({ event: batch[j] });
          } else {
            results.push({ event: batch[j], error: outcome.reason });
          }
        }
      }

      // Persist outcomes in a single follow-up pass
      await Promise.allSettled(
        results.map(async ({ event, error }) => {
          if (!error) {
            await prisma.outboxEvent.update({
              where: { id: event.id },
              data: {
                status: "PUBLISHED",
                publishedAt: new Date(),
                lastError: null,
              },
            });
            succeeded++;
          } else {
            failed++;
            console.error(`[OutboxPublisher] Failed to publish event ${event.id} (job ${event.jobId}):`, error.message);
            const nextAttempts = event.attempts + 1;
            await prisma.outboxEvent.update({
              where: { id: event.id },
              data: {
                attempts: nextAttempts,
                lastError: error.message,
                status: nextAttempts >= this.MAX_ATTEMPTS ? "FAILED" : "PENDING",
              },
            });
          }
        }),
      );
    } finally {
      await lock.release();
    }

    return { processed, succeeded, failed };
  }

  /**
   * Attempt immediate publication of a single outbox event right after transaction commits.
   * If Redis is down, it safely remains PENDING for the background scanner to retry.
   */
  static async publishEventImmediately(eventId: string): Promise<boolean> {
    try {
      // Atomically claim the pending event to avoid race condition with background daemon
      const claimed = await prisma.outboxEvent.updateMany({
        where: { id: eventId, status: "PENDING" },
        data: { attempts: { increment: 1 } },
      });

      if (claimed.count === 0) {
        return true;
      }

      const event = await prisma.outboxEvent.findUnique({
        where: { id: eventId },
      });

      if (!event || event.status === "PUBLISHED") {
        return true;
      }

      const payload = typeof event.payload === "string" ? JSON.parse(event.payload) : event.payload;

      await RedisStreamQueue.publishJob(event.streamName, {
        id: event.jobId,
        outboxEventId: event.id,
        userId: payload.userId,
        type: payload.type,
        payload: payload.payload,
        priority: payload.priority,
        maxRetries: payload.maxRetries,
        attempts: payload.attempts,
        fencingToken: payload.fencingToken,
        createdAt: payload.createdAt,
        traceId: payload.traceId,
      });

      await prisma.outboxEvent.update({
        where: { id: event.id },
        data: {
          status: "PUBLISHED",
          publishedAt: new Date(),
          lastError: null,
        },
      });

      return true;
    } catch (err: any) {
      console.warn(`[OutboxPublisher] Immediate publication failed for event ${eventId}, will retry via scanner:`, err.message);
      try {
        await prisma.outboxEvent.update({
          where: { id: eventId },
          data: {
            attempts: { increment: 1 },
            lastError: err.message,
          },
        });
      } catch {}
      return false;
    }
  }

  /**
   * Start the continuous background outbox publisher loop
   */
  static startDaemon(intervalMs: number = 2000): void {
    if (this.isRunning) return;
    this.isRunning = true;

    console.log("📤 [OutboxPublisher] Daemon started...");

    this.daemonInterval = setInterval(async () => {
      try {
        await this.publishPendingEvents();
      } catch (err) {
        console.error("[OutboxPublisher] Error in daemon iteration:", err);
      }
    }, intervalMs);

    if (this.daemonInterval.unref) {
      this.daemonInterval.unref();
    }
  }

  /**
   * Stop background outbox publisher
   */
  static stopDaemon(): void {
    if (this.daemonInterval) {
      clearInterval(this.daemonInterval);
      this.daemonInterval = null;
    }
    this.isRunning = false;
    console.log("🛑 [OutboxPublisher] Daemon stopped.");
  }
}
