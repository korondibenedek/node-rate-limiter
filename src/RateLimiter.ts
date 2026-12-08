import { Interval, TokenBucket } from "./TokenBucket";
import { getMilliseconds, wait } from "./clock";

export type RateLimiterOpts = {
  tokensPerInterval: number;
  interval: Interval;
  fireImmediately?: boolean;
  maxBurst?: number;
  maxWaitMs?: number;
};

function assertNonNegativeFinite(value: number, name: string): void {
  if (!Number.isFinite(value) || value < 0) {
    throw new RangeError(`${name} must be a non-negative finite number, got ${value}`);
  }
}

/**
 * A generic rate limiter. Underneath the hood, this uses a token bucket plus
 * an additional check to limit how many tokens we can remove each interval.
 *
 * @param options
 * @param options.tokensPerInterval Maximum number of tokens that can be
 *  removed at any given moment and over the course of one interval.
 * @param options.interval The interval length in milliseconds, or as
 *  one of the following strings: 'second', 'minute', 'hour', day'.
 * @param options.fireImmediately Whether or not the promise will resolve
 *  immediately when rate limiting is in effect (default is false).
 * @param options.maxBurst Maximum number of tokens that can be accumulated
 *  and removed in a single burst (default is tokensPerInterval).
 * @param options.maxWaitMs Optional maximum wait time in milliseconds. If
 *  removeTokens would require waiting longer than this, it rejects immediately
 *  without deducting any tokens.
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

    const bucketSize = maxBurst !== undefined ? maxBurst : tokensPerInterval;
    assertNonNegativeFinite(bucketSize, "maxBurst");
    if (bucketSize < tokensPerInterval) {
      throw new RangeError(
        `maxBurst must be greater than or equal to tokensPerInterval, got ${bucketSize} < ${tokensPerInterval}`
      );
    }

    if (maxWaitMs !== undefined) {
      assertNonNegativeFinite(maxWaitMs, "maxWaitMs");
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
   * tokens and we haven't spent too many tokens in this interval already, this
   * will happen immediately. Otherwise, the removal will happen when enough
   * tokens become available.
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

    if (this.fireImmediately && this.tokenBucket.bucketSize > 0) {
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
   * If the bucket (and any parent buckets) contains enough tokens and we
   * haven't spent too many tokens in this interval already, this will return
   * true. Otherwise, false is returned.
   * @param {Number} count The number of tokens to remove.
   * @param {Boolean} True if the tokens were successfully removed, otherwise
   *  false.
   */
  tryRemoveTokens(count: number): boolean {
    assertNonNegativeFinite(count, "count");

    // Make sure the request isn't for more than we can handle
    if (count > this.tokenBucket.bucketSize) return false;

    const now = getMilliseconds();

    // Advance the current interval and reset the current interval token count
    // if needed
    if (now < this.curIntervalStart || now - this.curIntervalStart >= this.tokenBucket.interval) {
      this.curIntervalStart = now;
      this.tokensThisInterval = 0;
    }

    // If we don't have enough tokens left in this interval, return false
    if (count > this.tokenBucket.bucketSize - this.tokensThisInterval) return false;

    // Try to remove the requested number of tokens from the token bucket
    const removed = this.tokenBucket.tryRemoveTokens(count);
    if (removed) {
      this.tokensThisInterval += count;
    }
    return removed;
  }

  /**
   * Returns the number of tokens remaining in the TokenBucket.
   * @returns {Number} The number of tokens remaining.
   */
  getTokensRemaining(): number {
    this.tokenBucket.drip();
    return this.tokenBucket.content;
  }

  /**
   * Returns the number of milliseconds needed to wait before the requested
   * number of tokens can be acquired (0 if available immediately).
   * @param count The number of tokens to acquire.
   * @returns The wait time in milliseconds.
   */
  getWaitTimeMs(count: number): number {
    assertNonNegativeFinite(count, "count");

    if (count > this.tokenBucket.bucketSize) {
      throw new RangeError(
        `Requested tokens ${count} exceeds maxBurst ${this.tokenBucket.bucketSize}`
      );
    }

    if (count === 0) {
      return 0;
    }

    const now = getMilliseconds();

    const intervalElapsed =
      now < this.curIntervalStart || now - this.curIntervalStart >= this.tokenBucket.interval;
    const tokensThisInterval = intervalElapsed ? 0 : this.tokensThisInterval;

    let intervalWaitMs = 0;
    if (count > this.tokenBucket.bucketSize - tokensThisInterval) {
      intervalWaitMs = Math.ceil(this.curIntervalStart + this.tokenBucket.interval - now);
    }

    let currentContent: number;
    if (this.tokenBucket.tokensPerInterval === 0) {
      currentContent = this.tokenBucket.bucketSize;
    } else {
      const deltaMs = Math.max(now - this.tokenBucket.lastDrip, 0);
      const dripAmount = deltaMs * (this.tokenBucket.tokensPerInterval / this.tokenBucket.interval);
      currentContent = Math.min(this.tokenBucket.content + dripAmount, this.tokenBucket.bucketSize);
    }

    let bucketWaitMs = 0;
    if (count > currentContent && this.tokenBucket.tokensPerInterval > 0) {
      bucketWaitMs = Math.ceil(
        (count - currentContent) * (this.tokenBucket.interval / this.tokenBucket.tokensPerInterval)
      );
    }

    return Math.max(intervalWaitMs, bucketWaitMs);
  }
}
