import { performance } from "just-performance";

export function getMilliseconds(): number {
  return performance.now();
}

export function wait(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}
