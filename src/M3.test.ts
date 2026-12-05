import * as clock from "./clock";
import { TokenBucket } from "./TokenBucket";

describe("M3 - getWaitTimeMs", () => {
  beforeEach(() => {
    jest.useFakeTimers("modern");
    jest.spyOn(clock, "getMilliseconds").mockImplementation(() => Date.now());
  });

  afterEach(() => {
    jest.restoreAllMocks();
    jest.useRealTimers();
  });

  it("returns correct wait time and validates count", () => {
    const bucket = new TokenBucket({ bucketSize: 10, tokensPerInterval: 5, interval: 1000 });

    expect(bucket.getWaitTimeMs(5)).toBe(1000);
    expect(() => bucket.getWaitTimeMs(11)).toThrow(RangeError);
    expect(() => bucket.getWaitTimeMs(-1)).toThrow(RangeError);

    jest.advanceTimersByTime(600); // 3 tokens dripped
    expect(bucket.getWaitTimeMs(5)).toBe(400);
    expect(bucket.getWaitTimeMs(2)).toBe(0);
  });
});
