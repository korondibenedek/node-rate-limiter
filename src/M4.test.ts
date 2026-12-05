import * as clock from "./clock";
import { RateLimiter } from "./RateLimiter";

describe("M4 - maxWaitMs", () => {
  beforeEach(() => {
    jest.useFakeTimers("modern");
    jest.spyOn(clock, "getMilliseconds").mockImplementation(() => Date.now());
  });

  afterEach(() => {
    jest.restoreAllMocks();
    jest.useRealTimers();
  });

  it("enforces maxWaitMs limit", async () => {
    expect(() => new RateLimiter({ tokensPerInterval: 5, interval: 1000, maxWaitMs: -1 })).toThrow(RangeError);

    const limiter = new RateLimiter({ tokensPerInterval: 5, interval: 1000, maxWaitMs: 500 });
    await limiter.removeTokens(5);

    await expect(limiter.removeTokens(3)).rejects.toThrow(); //bucketWaitMs exceeded
    await expect(limiter.removeTokens(1)).rejects.toThrow(); //waitMs exceeded

    jest.advanceTimersByTime(600);
    const pending = limiter.removeTokens(1);
    jest.advanceTimersByTime(400);
    expect(await pending).toBe(4);
  });
});
