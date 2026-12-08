import { getMilliseconds, wait } from "./clock";
import { Interval, TokenBucket } from "./TokenBucket";

export type RateLimiterOpts = {
  tokensPerInterval: number;
  interval: Interval;
  fireImmediately?: boolean;
  maxBurst?: number;
  maxWaitMs?: number;
};

function assertNonNegativeFinite(name: string, value: number): void {
  if (!Number.isFinite(value) || value < 0) {
    throw new RangeError(`${name} must be a non-negative finite number, got ${value}`);
  }
}

/**
 * A generic rate limiter. Underneath the hood, this uses a token bucket plus
 * an additional check to limit how many tokens we can remove each interval.
 */
export class RateLimiter {
  tokenBucket: TokenBucket;
  curIntervalStart: number;
  tokensThisInterval: number;
  fireImmediately: boolean;
  maxWaitMs?: number;

  constructor({
    tokensPerInterval,
    interval,
    fireImmediately,
    maxBurst,
    maxWaitMs,
  }: RateLimiterOpts) {
    assertNonNegativeFinite("tokensPerInterval", tokensPerInterval);

    const bucketSize = maxBurst !== undefined ? maxBurst : tokensPerInterval;
    assertNonNegativeFinite("maxBurst", bucketSize);
    if (bucketSize < tokensPerInterval) {
      throw new RangeError(
        `maxBurst must be greater than or equal to tokensPerInterval (${tokensPerInterval}), got ${bucketSize}`
      );
    }

    if (maxWaitMs !== undefined) {
      assertNonNegativeFinite("maxWaitMs", maxWaitMs);
    }

    this.tokenBucket = new TokenBucket({
      bucketSize,
      tokensPerInterval,
      interval,
    });

    // Fill the token bucket to start
    this.tokenBucket.content = bucketSize;

    this.curIntervalStart = getMilliseconds();
    this.tokensThisInterval = 0;
    this.fireImmediately = fireImmediately ?? false;
    this.maxWaitMs = maxWaitMs;
  }

  /**
   * Remove the requested number of tokens. If the rate limiter contains enough
   * tokens this will happen immediately. Otherwise, the removal will happen
   * when enough tokens become available (or return -1 immediately if
   * fireImmediately is set).
   * @param count The number of tokens to remove.
   * @returns A promise for the remainingTokens count.
   */
  async removeTokens(count: number): Promise<number> {
    assertNonNegativeFinite("count", count);

    // Make sure the request isn't for more than we can handle
    if (count > this.tokenBucket.bucketSize) {
      throw new Error(
        `Requested tokens ${count} exceeds maximum tokens per interval ${this.tokenBucket.bucketSize}`
      );
    }

    // Reject immediately if the required wait exceeds maxWaitMs
    if (this.maxWaitMs !== undefined) {
      const waitMs = this.getWaitTimeMs(count);
      if (waitMs > this.maxWaitMs) {
        throw new Error(`Wait time ${waitMs}ms exceeds maxWaitMs (${this.maxWaitMs}ms)`);
      }
    }

    const now = getMilliseconds();

    // Advance the current interval and reset the current interval token count
    // if needed
    if (now < this.curIntervalStart || now - this.curIntervalStart >= this.tokenBucket.interval) {
      this.curIntervalStart = now;
      this.tokensThisInterval = 0;
    }

    // If we don't have enough tokens left in this interval, wait until the
    // next interval
    if (count > this.tokenBucket.bucketSize - this.tokensThisInterval) {
      if (this.fireImmediately) {
        return -1;
      } else {
        const waitMs = Math.ceil(this.curIntervalStart + this.tokenBucket.interval - now);
        await wait(waitMs);
        const remainingTokens = await this.tokenBucket.removeTokens(count);
        this.tokensThisInterval += count;
        return remainingTokens;
      }
    }

    if (this.fireImmediately) {
      if (this.tokenBucket.bucketSize === 0) {
        return Number.POSITIVE_INFINITY;
      }
      this.tokenBucket.drip();
      if (count > this.tokenBucket.content) {
        return -1;
      }
    }

    // Remove the requested number of tokens from the token bucket
    const remainingTokens = await this.tokenBucket.removeTokens(count);
    this.tokensThisInterval += count;
    return remainingTokens;
  }

  /**
   * Attempt to remove the requested number of tokens and return immediately.
   * If the rate limiter contains enough tokens this will return true,
   * otherwise false is returned.
   * @param count The number of tokens to remove.
   * @returns True if the tokens were successfully removed, otherwise false.
   */
  tryRemoveTokens(count: number): boolean {
    assertNonNegativeFinite("count", count);

    // Make sure the request isn't for more than we can handle
    if (count > this.tokenBucket.bucketSize) {
      return false;
    }

    const now = getMilliseconds();

    // Advance the current interval and reset the current interval token count
    // if needed
    if (now < this.curIntervalStart || now - this.curIntervalStart >= this.tokenBucket.interval) {
      this.curIntervalStart = now;
      this.tokensThisInterval = 0;
    }

    // If we don't have enough tokens left in this interval, return false
    if (count > this.tokenBucket.bucketSize - this.tokensThisInterval) {
      return false;
    }

    // Try to remove the requested number of tokens from the token bucket
    const removed = this.tokenBucket.tryRemoveTokens(count);
    if (removed) {
      this.tokensThisInterval += count;
    }
    return removed;
  }

  /**
   * Returns the number of milliseconds to wait until the requested number of
   * tokens can be acquired, or 0 if they are available now.
   * @param count The number of tokens to acquire.
   * @returns Wait time in milliseconds.
   */
  getWaitTimeMs(count: number): number {
    assertNonNegativeFinite("count", count);

    // Make sure the request isn't for more than we can handle
    if (count > this.tokenBucket.bucketSize) {
      throw new RangeError(
        `Requested tokens ${count} exceeds maximum burst ${this.tokenBucket.bucketSize}`
      );
    }

    if (count === 0) {
      return 0;
    }

    const now = getMilliseconds();

    // Check if the current interval has elapsed
    const intervalExpired =
      now < this.curIntervalStart || now - this.curIntervalStart >= this.tokenBucket.interval;
    const tokensThisInterval = intervalExpired ? 0 : this.tokensThisInterval;

    let intervalWaitMs = 0;
    if (count > this.tokenBucket.bucketSize - tokensThisInterval) {
      intervalWaitMs = Math.ceil(this.curIntervalStart + this.tokenBucket.interval - now);
    }

    let bucketWaitMs = 0;
    if (this.tokenBucket.tokensPerInterval > 0) {
      const deltaMS = Math.max(now - this.tokenBucket.lastDrip, 0);
      const dripAmount = deltaMS * (this.tokenBucket.tokensPerInterval / this.tokenBucket.interval);
      const currentContent = Math.min(
        this.tokenBucket.content + dripAmount,
        this.tokenBucket.bucketSize
      );
      if (count > currentContent) {
        bucketWaitMs = Math.ceil(
          (count - currentContent) *
            (this.tokenBucket.interval / this.tokenBucket.tokensPerInterval)
        );
      }
    }

    return Math.max(intervalWaitMs, bucketWaitMs);
  }

  /**
   * Returns the number of tokens remaining in the TokenBucket.
   * @returns The number of tokens remaining.
   */
  getTokensRemaining(): number {
    this.tokenBucket.drip();
    return this.tokenBucket.content;
  }
}
