import { performance } from "just-performance";
import { InputValidation } from "./M1";

export function getMilliseconds(): number {
  return performance.now();
}

export function wait(ms: number): Promise<void> {
  InputValidation(ms)
  return new Promise((resolve) => setTimeout(resolve, ms));
}
