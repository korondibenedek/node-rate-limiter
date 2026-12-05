import { InputValidation } from "./M1"
import { RateLimiter } from "./RateLimiter";
import { TokenBucket } from "./TokenBucket";

describe("M1-testing", ()=>{
    it("Invalid inputs", ()=> {
        expect(()=> InputValidation(-1)).toThrow(RangeError);
        expect(()=> InputValidation(NaN)).toThrow(RangeError);
        expect(()=> InputValidation(Infinity)).toThrow(RangeError);
    });
  
    it("Valid inputs", ()=>{
        expect(()=> InputValidation(0)).not.toThrow();
        expect(()=> InputValidation(10)).not.toThrow();
        expect(()=> InputValidation(0.5)).not.toThrow();
    });

    it("Constructor validations", ()=> {
        expect(() => new RateLimiter({ tokensPerInterval: -1, interval: "sec" })).toThrow(RangeError);
        expect(() => new TokenBucket({ bucketSize: -1, tokensPerInterval: 1, interval: 100 })).toThrow(RangeError);
        expect(() => new TokenBucket({ bucketSize: 10, tokensPerInterval: -1, interval: 100 })).toThrow(RangeError);
    });

    it("Removing invalid tokens", async ()=> {
        const limiter = new RateLimiter({tokensPerInterval: 5, interval: "second"});

        await expect(limiter.removeTokens(-1)).rejects.toThrow(RangeError);
    });

    it("Trying to remove invalid tokens", ()=> {
        const limiter = new RateLimiter({tokensPerInterval: 5, interval: "second"});
        expect(() => limiter.tryRemoveTokens(-1)).toThrow(RangeError);
    });
});