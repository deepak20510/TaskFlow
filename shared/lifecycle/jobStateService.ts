import prisma from "../../api-service/dbclient";
import { Job, JobStatus } from "../../generated/prisma/client";
import { getPartitionedStream } from "../utils/partition";
import crypto from "crypto";
import { notifyDLQ } from "../notifications/webhookNotifier";

export class JobStateService {
  /**
   * Safe conditional transition: QUEUED -> PROCESSING
   * Returns the updated Job record if claimed, or null if already taken.
   */
  static async transitionToProcessing(
    jobId: string,
    workerId: string,
  ): Promise<Job | null> {
    const updated = await prisma.job.updateMany({
      where: {
        id: jobId,
        status: "QUEUED",
      },
      data: {
        status: "PROCESSING",
        startedAt: new Date(),
        workerId,
        errorMessage: null,
      },
    });

    if (updated.count === 0) {
      return null;
    }

    return await prisma.job.findUnique({
      where: { id: jobId },
    });
  }

  /**
   * Revert job state if lock acquisition or validation fails right after claiming
   */
  static async revertToQueued(jobId: string, workerId: string): Promise<boolean> {
    const reverted = await prisma.job.updateMany({
      where: {
        id: jobId,
        status: "PROCESSING",
        workerId,
      },
      data: {
        status: "QUEUED",
        startedAt: null,
        workerId: null,
      },
    });

    return reverted.count > 0;
  }

  /**
   * Safe conditional transition: PROCESSING -> COMPLETED
   * Ensures that only the current processing worker can mark it completed.
   */
  static async transitionToCompleted(
    jobId: string,
    workerId: string,
  ): Promise<boolean> {
    const result = await prisma.job.updateMany({
      where: {
        id: jobId,
        status: "PROCESSING",
        workerId,
      },
      data: {
        status: "COMPLETED",
        completedAt: new Date(),
        errorMessage: null,
      },
    });

    return result.count > 0;
  }

  /**
   * Safe conditional transition: PROCESSING -> QUEUED (Retry)
   */
  static async transitionToRetry(
    jobId: string,
    workerId: string,
    errorMessage: string,
    newAttempts: number,
  ): Promise<boolean> {
    const result = await prisma.job.updateMany({
      where: {
        id: jobId,
        status: "PROCESSING",
        workerId,
      },
      data: {
        status: "QUEUED",
        attempts: newAttempts,
        errorMessage,
        startedAt: null,
        workerId: null,
      },
    });

    return result.count > 0;
  }

  /**
   * Safe conditional transition: PROCESSING -> DLQ
   * Fires a webhook notification (non-blocking) if DLQ_WEBHOOK_URL is set.
   */
  static async transitionToDLQ(
    jobId: string,
    workerId: string,
    errorMessage: string,
    finalAttempts: number,
  ): Promise<boolean> {
    const result = await prisma.job.updateMany({
      where: {
        id: jobId,
        status: "PROCESSING",
        workerId,
      },
      data: {
        status: "DLQ",
        attempts: finalAttempts,
        errorMessage,
        failedAt: new Date(),
        startedAt: null,
        workerId: null,
      },
    });

    if (result.count > 0) {
      // Fire-and-forget DLQ webhook notification (never blocks state transition)
      prisma.job
        .findUnique({ where: { id: jobId } })
        .then((job) => {
          if (job) {
            void notifyDLQ({
              jobId: job.id,
              userId: job.userId,
              type: job.type,
              priority: job.priority.toLowerCase(),
              attempts: finalAttempts,
              errorMessage,
              failedAt: new Date().toISOString(),
            });
          }
        })
        .catch(() => {});
    }

    return result.count > 0;
  }

  /**
   * Replay a DLQ job back into QUEUED state and create an outbox event in the same transaction
   */
  static async replayDLQJob(
    jobId: string,
    verifiedUserId?: string,
    isAdmin: boolean = false,
  ): Promise<{ job: Job; outboxId: string } | null> {
    return await prisma.$transaction(async (tx) => {
      // 1. Find job and enforce tenant isolation
      const job = await tx.job.findUnique({
        where: { id: jobId },
      });

      if (!job || job.status !== "DLQ") {
        return null;
      }

      if (verifiedUserId && job.userId !== verifiedUserId && !isAdmin) {
        return null;
      }

      // 2. Conditionally update status to QUEUED
      const updated = await tx.job.updateMany({
        where: {
          id: jobId,
          status: "DLQ",
        },
        data: {
          status: "QUEUED",
          attempts: 0,
          errorMessage: null,
          failedAt: null,
          startedAt: null,
          workerId: null,
        },
      });

      if (updated.count === 0) {
        return null;
      }

      // 3. Atomically create durable Outbox event in the SAME transaction
      const streamName = getPartitionedStream(job.priority.toLowerCase(), job.userId);
      const outboxId = crypto.randomUUID();

      await tx.outboxEvent.create({
        data: {
          id: outboxId,
          jobId: job.id,
          streamName,
          payload: {
            id: job.id,
            userId: job.userId,
            type: job.type,
            priority: job.priority.toLowerCase(),
            payload: job.payload as any,
            maxRetries: job.maxRetries,
            attempts: 0,
            createdAt: new Date().toISOString(),
          },
          status: "PENDING",
        },
      });

      const updatedJob = await tx.job.findUnique({
        where: { id: jobId },
      });

      return { job: updatedJob!, outboxId };
    });
  }

  static async getJob(jobId: string): Promise<Job | null> {
    return await prisma.job.findUnique({
      where: { id: jobId },
    });
  }
}
