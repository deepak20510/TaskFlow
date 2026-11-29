/**
 * Lightweight in-memory circuit breaker for downstream service calls.
 *
 * States:
 *   CLOSED   – normal operation; calls go through.
 *   OPEN     – downstream is unhealthy; calls fast-fail immediately.
 *   HALF_OPEN – probe phase; one test call is allowed through.
 *
 * Tripping criteria:
 *   - At least MIN_SAMPLE_SIZE calls in the sliding window
 *   - Error rate exceeds ERROR_THRESHOLD_PERCENT
 *
 * Reset: after RESET_TIMEOUT_MS in OPEN state the breaker transitions to
 * HALF_OPEN.  A single successful call resets to CLOSED; a failure re-opens.
 */

type CircuitState = "CLOSED" | "OPEN" | "HALF_OPEN";

interface Window {
  success: number;
  failure: number;
  windowStart: number;
}

interface BreakerConfig {
  /** Minimum number of calls before the circuit can trip. Default: 10 */
  minSamples?: number;
  /** Error percentage (0-100) above which the circuit trips. Default: 50 */
  errorThresholdPercent?: number;
  /** Sliding window length in milliseconds. Default: 30 000 */
  windowMs?: number;
  /** How long (ms) to remain OPEN before transitioning to HALF_OPEN. Default: 60 000 */
  resetTimeoutMs?: number;
}

export class CircuitBreaker {
  private state: CircuitState = "CLOSED";
  private window: Window = { success: 0, failure: 0, windowStart: Date.now() };
  private openedAt: number | null = null;
  private halfOpenInFlight = false;

  private readonly minSamples: number;
  private readonly errorThresholdPercent: number;
  private readonly windowMs: number;
  private readonly resetTimeoutMs: number;
  private readonly name: string;

  constructor(name: string, config: BreakerConfig = {}) {
    this.name = name;
    this.minSamples = config.minSamples ?? 10;
    this.errorThresholdPercent = config.errorThresholdPercent ?? 50;
    this.windowMs = config.windowMs ?? 30_000;
    this.resetTimeoutMs = config.resetTimeoutMs ?? 60_000;
  }

  /** Is a call allowed through right now? */
  isOpen(): boolean {
    this.maybeTransitionToHalfOpen();
    return this.state === "OPEN";
  }

  /**
   * Wrap an async call with circuit-breaker protection.
   * Throws an Error with message "Circuit open for <name>" when tripped.
   */
  async execute<T>(fn: () => Promise<T>): Promise<T> {
    this.maybeTransitionToHalfOpen();

    if (this.state === "OPEN") {
      throw new Error(`Circuit open for ${this.name} — downstream may be unhealthy`);
    }

    if (this.state === "HALF_OPEN") {
      if (this.halfOpenInFlight) {
        // Another probe is already in-flight; fail fast to avoid cascading load
        throw new Error(`Circuit half-open for ${this.name} — probe in progress`);
      }
      this.halfOpenInFlight = true;
    }

    try {
      const result = await fn();
      this.recordSuccess();
      return result;
    } catch (err) {
      this.recordFailure();
      throw err;
    } finally {
      if (this.state === "HALF_OPEN") {
        this.halfOpenInFlight = false;
      }
    }
  }

  // ── Private helpers ──────────────────────────────────────────────────────

  private maybeTransitionToHalfOpen(): void {
    if (
      this.state === "OPEN" &&
      this.openedAt !== null &&
      Date.now() - this.openedAt >= this.resetTimeoutMs
    ) {
      console.log(`[CircuitBreaker:${this.name}] OPEN → HALF_OPEN (probe allowed)`);
      this.state = "HALF_OPEN";
      this.halfOpenInFlight = false;
    }
  }

  private recordSuccess(): void {
    this.refreshWindow();
    this.window.success++;

    if (this.state === "HALF_OPEN") {
      console.log(`[CircuitBreaker:${this.name}] HALF_OPEN → CLOSED (probe succeeded)`);
      this.state = "CLOSED";
      this.openedAt = null;
    }
  }

  private recordFailure(): void {
    this.refreshWindow();
    this.window.failure++;

    if (this.state === "HALF_OPEN") {
      console.warn(`[CircuitBreaker:${this.name}] HALF_OPEN → OPEN (probe failed)`);
      this.trip();
      return;
    }

    if (this.state === "CLOSED") {
      this.maybeTrip();
    }
  }

  private maybeTrip(): void {
    const total = this.window.success + this.window.failure;
    if (total < this.minSamples) return;

    const errorRate = (this.window.failure / total) * 100;
    if (errorRate > this.errorThresholdPercent) {
      console.warn(
        `[CircuitBreaker:${this.name}] Tripping OPEN — ` +
          `error rate ${errorRate.toFixed(1)}% over ${total} samples`,
      );
      this.trip();
    }
  }

  private trip(): void {
    this.state = "OPEN";
    this.openedAt = Date.now();
  }

  /** Rotate the sliding window if the current window has expired. */
  private refreshWindow(): void {
    if (Date.now() - this.window.windowStart >= this.windowMs) {
      this.window = { success: 0, failure: 0, windowStart: Date.now() };
    }
  }

  /** Current state snapshot — useful for health checks and tests. */
  getState(): { state: CircuitState; success: number; failure: number } {
    return {
      state: this.state,
      success: this.window.success,
      failure: this.window.failure,
    };
  }
}

/**
 * Per-job-type circuit breaker registry.
 * Workers call `getBreaker(jobType)` to get a shared singleton per type.
 */
const registry = new Map<string, CircuitBreaker>();

export function getBreaker(jobType: string): CircuitBreaker {
  const key = jobType.toUpperCase();
  if (!registry.has(key)) {
    registry.set(key, new CircuitBreaker(key));
  }
  return registry.get(key)!;
}

/** Exposed for tests — resets the global registry. */
export function _resetBreakerRegistry(): void {
  registry.clear();
}
