import { getMilliseconds, wait } from "./clock";

export type Interval = number | "second" | "sec" | "minute" | "min" | "hour" | "hr" | "day";

export type TokenBucketOpts = {
  bucketSize: number;
  tokensPerInterval: number;
  interval: Interval;
  parentBucket?: TokenBucket;
  maxWaitMs?: number;
};

function assertNonNegativeFinite(name: string, value: number): void {
  if (!Number.isFinite(value) || value < 0) {
    throw new RangeError(`${name} must be a non-negative finite number, got ${value}`);
  }
}

/**
 * A hierarchical token bucket for rate limiting. See
 * http://en.wikipedia.org/wiki/Token_bucket for more information.
 */
export class TokenBucket {
  bucketSize: number;
  tokensPerInterval: number;
  interval: number;
  parentBucket?: TokenBucket;
  maxWaitMs?: number;
  content: number;
  lastDrip: number;

  constructor({
    bucketSize,
    tokensPerInterval,
    interval,
    parentBucket,
    maxWaitMs,
  }: TokenBucketOpts) {
    assertNonNegativeFinite("bucketSize", bucketSize);
    assertNonNegativeFinite("tokensPerInterval", tokensPerInterval);
    if (maxWaitMs !== undefined) {
      assertNonNegativeFinite("maxWaitMs", maxWaitMs);
    }

    this.bucketSize = bucketSize;
    this.tokensPerInterval = tokensPerInterval;

    if (typeof interval === "string") {
      switch (interval) {
        case "sec":
        case "second":
          this.interval = 1000;
          break;
        case "min":
        case "minute":
          this.interval = 1000 * 60;
          break;
        case "hr":
        case "hour":
          this.interval = 1000 * 60 * 60;
          break;
        case "day":
          this.interval = 1000 * 60 * 60 * 24;
          break;
        default:
          throw new Error(`Invalid interval "${interval}"`);
      }
    } else {
      if (!Number.isFinite(interval) || interval <= 0) {
        throw new RangeError(`interval must be a positive finite number, got ${interval}`);
      }
      this.interval = interval;
    }

    this.parentBucket = parentBucket;
    this.maxWaitMs = maxWaitMs;
    this.content = 0;
    this.lastDrip = getMilliseconds();
  }

  /**
   * Remove the requested number of tokens. If the bucket (and any parent
   * buckets) contains enough tokens this will happen immediately. Otherwise,
   * the removal will happen when enough tokens become available.
   * @param count The number of tokens to remove.
   * @returns A promise for the remainingTokens count.
   */
  async removeTokens(count: number): Promise<number> {
    assertNonNegativeFinite("count", count);

    // Is this an infinite size bucket?
    if (this.bucketSize === 0) {
      return Number.POSITIVE_INFINITY;
    }

    // Make sure the bucket can hold the requested number of tokens
    if (count > this.bucketSize) {
      throw new Error(`Requested tokens ${count} exceeds bucket size ${this.bucketSize}`);
    }

    // Reject immediately if the required wait exceeds maxWaitMs
    if (this.maxWaitMs !== undefined) {
      const waitMs = this.getWaitTimeMs(count);
      if (waitMs > this.maxWaitMs) {
        throw new Error(`Wait time ${waitMs}ms exceeds maxWaitMs (${this.maxWaitMs}ms)`);
      }
    }

    // Drip new tokens into this bucket
    this.drip();

    const comeBackLater = async () => {
      // How many ms do we need to wait to accumulate the remaining tokens?
      const waitMs = Math.ceil((count - this.content) * (this.interval / this.tokensPerInterval));
      await wait(waitMs);
      return this.removeTokens(count);
    };

    // If we don't have enough tokens in this bucket, come back later
    if (count > this.content) {
      return comeBackLater();
    }

    if (this.parentBucket != undefined) {
      // Remove the requested tokens from the parent bucket first
      const remainingTokens = await this.parentBucket.removeTokens(count);

      // Check that we still have enough tokens in this bucket
      if (count > this.content) {
        return comeBackLater();
      }

      // Tokens were removed from the parent bucket, now remove them from
      // this bucket. Note that we look at the current bucket and parent
      // bucket's remaining tokens and return the smaller of the two values
      this.content -= count;
      return Math.min(remainingTokens, this.content);
    } else {
      // Remove the requested tokens from this bucket
      this.content -= count;
      return this.content;
    }
  }

  /**
   * Attempt to remove the requested number of tokens and return immediately.
   * If the bucket (and any parent buckets) contains enough tokens this will
   * return true, otherwise false is returned.
   * @param count The number of tokens to remove.
   * @returns True if the tokens were successfully removed, otherwise false.
   */
  tryRemoveTokens(count: number): boolean {
    assertNonNegativeFinite("count", count);

    // Is this an infinite size bucket?
    if (!this.bucketSize) {
      return true;
    }

    // Make sure the bucket can hold the requested number of tokens
    if (count > this.bucketSize) {
      return false;
    }

    // Drip new tokens into this bucket
    this.drip();

    // If we don't have enough tokens in this bucket, return false
    if (count > this.content) {
      return false;
    }

    // Try to remove the requested tokens from the parent bucket
    if (this.parentBucket && !this.parentBucket.tryRemoveTokens(count)) {
      return false;
    }

    // Remove the requested tokens from this bucket and return
    this.content -= count;
    return true;
  }

  /**
   * Returns the number of milliseconds to wait until the requested number of
   * tokens will be available, or 0 if they are available now.
   * @param count The number of tokens to acquire.
   * @returns Wait time in milliseconds.
   */
  getWaitTimeMs(count: number): number {
    assertNonNegativeFinite("count", count);

    // Is this an infinite size bucket?
    if (this.bucketSize === 0) {
      return 0;
    }

    // Make sure the bucket can hold the requested number of tokens
    if (count > this.bucketSize) {
      throw new RangeError(`Requested tokens ${count} exceeds bucket size ${this.bucketSize}`);
    }

    if (count === 0) {
      return 0;
    }

    let localWaitMs = 0;
    if (this.tokensPerInterval > 0) {
      const now = getMilliseconds();
      const deltaMS = Math.max(now - this.lastDrip, 0);
      const dripAmount = deltaMS * (this.tokensPerInterval / this.interval);
      const currentContent = Math.min(this.content + dripAmount, this.bucketSize);
      if (count > currentContent) {
        localWaitMs = Math.ceil(
          (count - currentContent) * (this.interval / this.tokensPerInterval)
        );
      }
    }

    if (this.parentBucket != undefined) {
      return Math.max(localWaitMs, this.parentBucket.getWaitTimeMs(count));
    }

    return localWaitMs;
  }

  /**
   * Add any new tokens to the bucket since the last drip.
   * @returns True if new tokens were added, otherwise false.
   */
  drip(): boolean {
    if (this.tokensPerInterval === 0) {
      const prevContent = this.content;
      this.content = this.bucketSize;
      return this.content > prevContent;
    }

    const now = getMilliseconds();
    const deltaMS = Math.max(now - this.lastDrip, 0);
    this.lastDrip = now;

    const dripAmount = deltaMS * (this.tokensPerInterval / this.interval);
    const prevContent = this.content;
    this.content = Math.min(this.content + dripAmount, this.bucketSize);
    return Math.floor(this.content) > Math.floor(prevContent);
  }
}
