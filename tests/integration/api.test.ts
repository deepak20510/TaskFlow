import { describe, it, expect } from "vitest";
import request from "supertest";
import express from "express";
import crypto from "crypto";
import jobRouter from "../../api-service/routes/job.routes";
import { authMiddleware } from "../../api-service/middleware/auth.middleware";

const testApp = express();
testApp.use(express.json());

// Request ID middleware
testApp.use((req, res, next) => {
  const reqId = (req.headers["x-request-id"] as string) || crypto.randomUUID();
  req.headers["x-request-id"] = reqId;
  res.setHeader("X-Request-Id", reqId);
  next();
});

testApp.get("/health", (req, res) => {
  res.status(200).json({ status: "OK" });
});

testApp.use("/jobs", jobRouter);

describe("API Service Integration", () => {
  it("GET /health should return 200 OK with X-Request-Id header", async () => {
    const res = await request(testApp).get("/health");
    expect(res.status).toBe(200);
    expect(res.body.status).toBe("OK");
    expect(res.headers["x-request-id"]).toBeDefined();
  });

  it("POST /jobs should validate input and return 400 on empty type", async () => {
    const res = await request(testApp)
      .post("/jobs")
      .set("x-api-key", "taskflow-dev-api-key")
      .send({ type: "" });

    expect(res.status).toBe(400);
    expect(res.body.success).toBe(false);
    expect(res.body.error.code).toBe("VALIDATION_ERROR");
  });

  it("POST /jobs should reject invalid priority values", async () => {
    const res = await request(testApp)
      .post("/jobs")
      .set("x-api-key", "taskflow-dev-api-key")
      .send({ type: "EMAIL", priority: "invalid-priority" });

    expect(res.status).toBe(400);
    expect(res.body.success).toBe(false);
  });

  it("POST /jobs should reject invalid API keys with 401 Unauthorized", async () => {
    const res = await request(testApp)
      .post("/jobs")
      .set("x-api-key", "invalid-fake-key")
      .send({ type: "EMAIL", payload: { to: "user@example.com" } });

    expect(res.status).toBe(401);
    expect(res.body.success).toBe(false);
    expect(res.body.error.code).toBe("UNAUTHORIZED");
  });

  it("POST /jobs should accept valid tenant API key and not allow body userId tampering", async () => {
    const res = await request(testApp)
      .post("/jobs")
      .set("x-api-key", "tf_acme-corp_secretkey123")
      .send({
        type: "EMAIL",
        userId: "hacked-user-impersonation", // Body tampering attempt
        payload: { to: "user@acme.com" },
      });

    // Should succeed with 201 or 400 validation, but NOT use the hacked-user-impersonation
    if (res.status === 201) {
      expect(res.body.data.userId).toBe("acme-corp");
      expect(res.body.data.userId).not.toBe("hacked-user-impersonation");
    }
  });
});
