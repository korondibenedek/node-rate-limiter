import { Interval, TokenBucket } from "./TokenBucket";
import { getMilliseconds, wait } from "./clock";

export type RateLimiterOpts = {
  tokensPerInterval: number;
  interval: Interval;
  fireImmediately?: boolean;
  maxBurst?: number;
  maxWaitMs?: number;
};

function assertValidNonNegativeNumber(value: number, name: string): void {
  if (!Number.isFinite(value) || value < 0) {
    throw new RangeError(`${name} must be a non-negative finite number, received ${value}`);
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
 * @param options.maxBurst Optional maximum number of tokens that can be
 *  accumulated for bursting (default is tokensPerInterval).
 * @param options.maxWaitMs Optional maximum number of milliseconds to wait
 *  in removeTokens before rejecting immediately with a wait-limit error.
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
    assertValidNonNegativeNumber(tokensPerInterval, "tokensPerInterval");

    const bucketSize = maxBurst !== undefined ? maxBurst : tokensPerInterval;
    assertValidNonNegativeNumber(bucketSize, "maxBurst");
    if (bucketSize < tokensPerInterval) {
      throw new RangeError(
        `maxBurst must be greater than or equal to tokensPerInterval (${tokensPerInterval}), received ${bucketSize}`
      );
    }

    if (maxWaitMs !== undefined) {
      assertValidNonNegativeNumber(maxWaitMs, "maxWaitMs");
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
    assertValidNonNegativeNumber(count, "count");

    // Make sure the request isn't for more than we can handle
    if (count > this.tokenBucket.bucketSize) {
      throw new Error(
        `Requested tokens ${count} exceeds maximum tokens per interval ${this.tokenBucket.bucketSize}`
      );
    }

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
      this.tokenBucket.drip();
      if (this.tokenBucket.bucketSize > 0 && count > this.tokenBucket.content) {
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
    assertValidNonNegativeNumber(count, "count");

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
   * Returns the number of milliseconds to wait before the requested number of
   * tokens can be acquired (0 if available now).
   * @param count The number of tokens to acquire.
   * @returns The wait time in milliseconds.
   */
  getWaitTimeMs(count: number): number {
    assertValidNonNegativeNumber(count, "count");

    if (count > this.tokenBucket.bucketSize) {
      throw new RangeError(
        `Requested tokens ${count} exceeds maxBurst ${this.tokenBucket.bucketSize}`
      );
    }

    if (count === 0) {
      return 0;
    }

    const now = getMilliseconds();

    let curIntervalStart = this.curIntervalStart;
    let tokensThisInterval = this.tokensThisInterval;
    if (now < curIntervalStart || now - curIntervalStart >= this.tokenBucket.interval) {
      curIntervalStart = now;
      tokensThisInterval = 0;
    }

    const intervalWaitMs =
      count > this.tokenBucket.bucketSize - tokensThisInterval
        ? Math.max(0, Math.ceil(curIntervalStart + this.tokenBucket.interval - now))
        : 0;

    const bucketWaitMs = this.tokenBucket.getWaitTimeMs(count);

    return Math.max(intervalWaitMs, bucketWaitMs);
  }
}
