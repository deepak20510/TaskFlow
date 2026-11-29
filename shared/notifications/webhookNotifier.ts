/**
 * DLQ Webhook Notifier
 *
 * When a job is permanently moved to the Dead Letter Queue, this module
 * optionally POSTs a signed JSON payload to `DLQ_WEBHOOK_URL`.
 *
 * Security: each request is signed with HMAC-SHA256 using `DLQ_WEBHOOK_SECRET`
 * (or `JWT_SECRET` as fallback).  The receiving end can verify:
 *
 *   const expected = crypto
 *     .createHmac("sha256", secret)
 *     .update(rawBody)
 *     .digest("hex");
 *   if (expected !== req.headers["x-taskflow-signature"]) { reject }
 *
 * The notifier is fire-and-forget: failures are logged but never propagated to
 * callers so a webhook outage cannot block job state transitions.
 */

import crypto from "crypto";
import https from "https";
import http from "http";
import { URL } from "url";

export interface DLQNotificationPayload {
  jobId: string;
  userId: string;
  type: string;
  priority: string;
  attempts: number;
  errorMessage: string | null;
  failedAt: string;
}

function buildSignature(body: string, secret: string): string {
  return crypto.createHmac("sha256", secret).update(body).digest("hex");
}

/**
 * Send a DLQ notification webhook if `DLQ_WEBHOOK_URL` is configured.
 * This is intentionally fire-and-forget — never throws.
 */
export async function notifyDLQ(payload: DLQNotificationPayload): Promise<void> {
  const webhookUrl = process.env.DLQ_WEBHOOK_URL;
  if (!webhookUrl) return; // Feature disabled — not configured

  const secret = process.env.DLQ_WEBHOOK_SECRET || process.env.JWT_SECRET || "default-secret";

  const body = JSON.stringify({
    event: "job.dlq",
    timestamp: new Date().toISOString(),
    data: payload,
  });

  const signature = buildSignature(body, secret);

  try {
    await postJson(webhookUrl, body, signature);
    console.log(`[DLQWebhook] Notified for job ${payload.jobId}`);
  } catch (err: any) {
    // Non-fatal — the webhook endpoint may be temporarily unavailable
    console.warn(`[DLQWebhook] Failed to notify for job ${payload.jobId}: ${err.message}`);
  }
}

/** Minimal HTTP POST using Node.js built-ins (no axios / node-fetch dependency). */
function postJson(url: string, body: string, signature: string): Promise<void> {
  return new Promise((resolve, reject) => {
    let parsed: URL;
    try {
      parsed = new URL(url);
    } catch {
      return reject(new Error(`Invalid DLQ_WEBHOOK_URL: ${url}`));
    }

    const options = {
      hostname: parsed.hostname,
      port: parsed.port || (parsed.protocol === "https:" ? 443 : 80),
      path: parsed.pathname + parsed.search,
      method: "POST",
      headers: {
        "Content-Type": "application/json",
        "Content-Length": Buffer.byteLength(body),
        "X-TaskFlow-Signature": signature,
        "User-Agent": "TaskFlow-DLQNotifier/1.0",
      },
    };

    const transport = parsed.protocol === "https:" ? https : http;
    const req = transport.request(options, (res) => {
      // Drain response body to free the socket
      res.resume();
      res.on("end", () => {
        if (res.statusCode && res.statusCode >= 200 && res.statusCode < 300) {
          resolve();
        } else {
          reject(new Error(`Webhook returned HTTP ${res.statusCode}`));
        }
      });
    });

    req.setTimeout(5000, () => {
      req.destroy(new Error("Webhook request timed out after 5 s"));
    });

    req.on("error", reject);
    req.write(body);
    req.end();
  });
}
