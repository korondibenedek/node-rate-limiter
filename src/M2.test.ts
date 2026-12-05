import * as clock from "./clock";
import { RateLimiter } from "./RateLimiter";

describe("M2 - maxBurst", () => {
  beforeEach(() => {
    jest.useFakeTimers("modern");
    jest.spyOn(clock, "getMilliseconds").mockImplementation(() => Date.now());
  });

  afterEach(() => {
    jest.restoreAllMocks();
    jest.useRealTimers();
  });

  it("validates maxBurst and defaults to tokensPerInterval", () => {
    const defaultLimiter = new RateLimiter({ tokensPerInterval: 5, interval: 1000 });
    expect(defaultLimiter.tokenBucket.bucketSize).toBe(5);

    expect(() => new RateLimiter({ tokensPerInterval: 10, interval: 1000, maxBurst: 5 })).toThrow(RangeError);
    expect(() => new RateLimiter({ tokensPerInterval: 5, interval: 1000, maxBurst: -1 })).toThrow(RangeError);
  });

  it("allows bursting up to maxBurst and refills at tokensPerInterval", async () => {
    const limiter = new RateLimiter({
      tokensPerInterval: 5,
      interval: 1000,
      maxBurst: 10,
      fireImmediately: true,
    });

    // Full burst available initially
    expect(limiter.tryRemoveTokens(10)).toBe(true);
    expect(limiter.tryRemoveTokens(1)).toBe(false);

    // After 1 interval, only tokensPerInterval (5) refills
    jest.advanceTimersByTime(1000);
    expect(await limiter.removeTokens(6)).toBe(-1);
    expect(await limiter.removeTokens(5)).toBe(0);

    // After several idle intervals, caps at maxBurst (10)
    jest.advanceTimersByTime(5000);
    expect(limiter.getTokensRemaining()).toBe(10);
    expect(limiter.tryRemoveTokens(10)).toBe(true);
  });
});
