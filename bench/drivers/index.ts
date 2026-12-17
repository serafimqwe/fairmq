/** Every driver by name, loaded on demand so a run only imports the libraries it measures. */
import type { Driver } from "./types.js";

export const DRIVER_NAMES = ["fairqueue", "bullmq", "groupmq"] as const;

export async function loadDriver(name: string): Promise<Driver> {
  switch (name) {
    case "fairqueue":
      return (await import("./fairqueue/driver.js")).default;
    case "bullmq":
      return (await import("./bullmq/driver.js")).default;
    case "groupmq":
      return (await import("./groupmq/driver.js")).default;
    default:
      throw new Error(`unknown driver ${name}; known: ${DRIVER_NAMES.join(", ")}`);
  }
}
