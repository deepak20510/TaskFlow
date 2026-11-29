import { describe, it, expect, vi, beforeEach, afterEach } from "vitest";
import { CircuitBreaker, getBreaker, _resetBreakerRegistry } from "../../shared/resilience/circuitBreaker";

describe("CircuitBreaker", () => {
  beforeEach(() => {
    _resetBreakerRegistry();
    vi.useFakeTimers();
  });

  afterEach(() => {
    vi.useRealTimers();
  });

  it("stays CLOSED below minSamples even with 100% failure rate", async () => {
    const breaker = new CircuitBreaker("EMAIL", {
      minSamples: 5,
      errorThresholdPercent: 50,
    });

    for (let i = 0; i < 4; i++) {
      await expect(breaker.execute(() => Promise.reject(new Error("down")))).rejects.toThrow("down");
    }

    expect(breaker.getState().state).toBe("CLOSED");
    expect(breaker.isOpen()).toBe(false);
  });

  it("trips to OPEN when error rate exceeds threshold after minSamples", async () => {
    const breaker = new CircuitBreaker("EMAIL", {
      minSamples: 4,
      errorThresholdPercent: 50,
      resetTimeoutMs: 10000,
    });

    // 1 success, 3 failures = 75% failure rate >= 4 samples
    await breaker.execute(() => Promise.resolve("ok"));
    for (let i = 0; i < 3; i++) {
      await expect(breaker.execute(() => Promise.reject(new Error("down")))).rejects.toThrow("down");
    }

    expect(breaker.getState().state).toBe("OPEN");
    expect(breaker.isOpen()).toBe(true);

    // Fast-fail while OPEN without invoking the wrapped function
    const fn = vi.fn().mockResolvedValue("ok");
    await expect(breaker.execute(fn)).rejects.toThrow("Circuit open for EMAIL");
    expect(fn).not.toHaveBeenCalled();
  });

  it("transitions OPEN -> HALF_OPEN after resetTimeoutMs and closes on probe success", async () => {
    const breaker = new CircuitBreaker("IMAGE", {
      minSamples: 2,
      errorThresholdPercent: 50,
      resetTimeoutMs: 5000,
    });

    await expect(breaker.execute(() => Promise.reject(new Error("fail")))).rejects.toThrow("fail");
    await expect(breaker.execute(() => Promise.reject(new Error("fail")))).rejects.toThrow("fail");
    expect(breaker.getState().state).toBe("OPEN");

    vi.advanceTimersByTime(5000);
    expect(breaker.isOpen()).toBe(false);
    expect(breaker.getState().state).toBe("HALF_OPEN");

    await expect(breaker.execute(() => Promise.resolve("recovered"))).resolves.toBe("recovered");
    expect(breaker.getState().state).toBe("CLOSED");
  });

  it("re-opens immediately if HALF_OPEN probe fails", async () => {
    const breaker = new CircuitBreaker("IMAGE", {
      minSamples: 2,
      errorThresholdPercent: 50,
      resetTimeoutMs: 5000,
    });

    await expect(breaker.execute(() => Promise.reject(new Error("fail")))).rejects.toThrow("fail");
    await expect(breaker.execute(() => Promise.reject(new Error("fail")))).rejects.toThrow("fail");

    vi.advanceTimersByTime(5000);
    await expect(breaker.execute(() => Promise.reject(new Error("still down")))).rejects.toThrow("still down");
    expect(breaker.getState().state).toBe("OPEN");
  });

  it("shares singleton breaker instances per normalized job type via getBreaker", () => {
    const b1 = getBreaker("email");
    const b2 = getBreaker("EMAIL");
    expect(b1).toBe(b2);
  });
});
