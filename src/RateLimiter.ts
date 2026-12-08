import { getMilliseconds, wait } from "./clock";
import { Interval, TokenBucket } from "./TokenBucket";

function assertNonNegativeFinite(value: number, name: string): void {
  if (!Number.isFinite(value) || value < 0) {
    throw new RangeError(`${name} must be a non-negative finite number, received ${value}`);
  }
}

export type RateLimiterOpts = {
  tokensPerInterval: number;
  interval: Interval;
  fireImmediately?: boolean;
  maxBurst?: number;
  maxWaitMs?: number;
};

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
    assertNonNegativeFinite(tokensPerInterval, "tokensPerInterval");

    const bucketSize = maxBurst === undefined ? tokensPerInterval : maxBurst;
    assertNonNegativeFinite(bucketSize, "maxBurst");
    if (bucketSize < tokensPerInterval) {
      throw new RangeError(
        `maxBurst (${bucketSize}) must be greater than or equal to tokensPerInterval (${tokensPerInterval})`
      );
    }

    if (maxWaitMs !== undefined) {
      assertNonNegativeFinite(maxWaitMs, "maxWaitMs");
    }

    this.tokenBucket = new TokenBucket({
      bucketSize,
      tokensPerInterval,
      interval,
      maxWaitMs,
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
    assertNonNegativeFinite(count, "count");

    // Make sure the request isn't for more than we can handle
    if (count > this.tokenBucket.bucketSize) {
      throw new Error(
        `Requested tokens ${count} exceeds maximum tokens per interval ${this.tokenBucket.bucketSize}`
      );
    }

    if (this.maxWaitMs !== undefined) {
      const waitMs = this.getWaitTimeMs(count);
      if (waitMs > this.maxWaitMs) {
        throw new Error(`Wait time ${waitMs}ms exceeds maxWaitMs ${this.maxWaitMs}ms`);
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

    // If fireImmediately is set, don't wait if the bucket doesn't currently have enough tokens
    if (this.fireImmediately && this.tokenBucket.bucketSize > 0) {
      const removed = this.tokenBucket.tryRemoveTokens(count);
      if (!removed) {
        return -1;
      }
      this.tokensThisInterval += count;
      return this.tokenBucket.content;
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
    assertNonNegativeFinite(count, "count");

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
   * Returns the number of tokens remaining in the TokenBucket.
   * @returns The number of tokens remaining.
   */
  getTokensRemaining(): number {
    this.tokenBucket.drip();
    return this.tokenBucket.content;
  }

  /**
   * Returns the number of milliseconds to wait before the requested number of
   * tokens can be acquired (0 if available now).
   * @param count The number of tokens to acquire.
   * @returns The wait time in milliseconds.
   */
  getWaitTimeMs(count: number): number {
    assertNonNegativeFinite(count, "count");

    if (count > this.tokenBucket.bucketSize) {
      throw new RangeError(
        `Requested tokens ${count} exceeds maximum burst size ${this.tokenBucket.bucketSize}`
      );
    }

    if (count === 0) {
      return 0;
    }

    const now = getMilliseconds();

    // Check whether the current interval cap forces a wait until the next interval
    const intervalElapsed =
      now < this.curIntervalStart || now - this.curIntervalStart >= this.tokenBucket.interval;
    const tokensThisInterval = intervalElapsed ? 0 : this.tokensThisInterval;

    let intervalWaitMs = 0;
    if (count > this.tokenBucket.bucketSize - tokensThisInterval) {
      intervalWaitMs = Math.max(
        0,
        Math.ceil(this.curIntervalStart + this.tokenBucket.interval - now)
      );
    }

    // Check whether the token bucket needs time to drip enough tokens
    let bucketWaitMs = 0;
    if (this.tokenBucket.tokensPerInterval > 0 && this.tokenBucket.interval > 0) {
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
}
