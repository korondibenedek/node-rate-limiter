import { getMilliseconds, wait } from "./clock";
import { InputValidation } from "./M1";
import { Interval, TokenBucket } from "./TokenBucket";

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

  constructor({ tokensPerInterval, interval, fireImmediately, maxBurst ,maxWaitMs }: RateLimiterOpts) {
    InputValidation(tokensPerInterval);
    const bucketSize: number = maxBurst ?? tokensPerInterval;
    InputValidation(bucketSize);

    if(maxWaitMs !== undefined){
      InputValidation(maxWaitMs);
    }
    this.maxWaitMs = maxWaitMs;
    
    if(bucketSize < tokensPerInterval){
      throw new RangeError("Max Burst must be bigger than tokens per interval");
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
    InputValidation(count);
    // Make sure the request isn't for more than we can handle
    if (count > this.tokenBucket.bucketSize) {
      throw new Error(
        `Requested tokens ${count} exceeds maximum tokens per interval ${this.tokenBucket.bucketSize}`
      );
    }
    
    const bucketWaitMs = this.tokenBucket.getWaitTimeMs(count);
    if(!this.fireImmediately && this.maxWaitMs !== undefined && bucketWaitMs > this.maxWaitMs ){
      throw new Error("Max-wait error");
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
    this.tokenBucket.drip();

    if (count > this.tokenBucket.bucketSize - this.tokensThisInterval || this.fireImmediately && count > this.tokenBucket.content) {
      if (this.fireImmediately) {
        return -1;
      } else {
        const waitMs = Math.ceil(this.curIntervalStart + this.tokenBucket.interval - now);
        if(this.maxWaitMs !== undefined && waitMs > this.maxWaitMs){
          throw new Error("Max-wait error");
        }
        await wait(waitMs);
        const remainingTokens = await this.tokenBucket.removeTokens(count);
        this.tokensThisInterval += count;
        return remainingTokens;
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
    InputValidation(count);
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
}
