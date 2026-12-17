/** Every driver by name, loaded on demand so a run only imports the libraries it measures. */
import type { Driver } from "./types.js";

export const DRIVERS: Record<string, () => Promise<Driver>> = {
  fairqueue: async () => (await import("./fairqueue/driver.js")).default,
};

export async function loadDriver(name: string): Promise<Driver> {
  const load = DRIVERS[name];
  if (load === undefined) {
    throw new Error(`unknown driver ${name}; known: ${Object.keys(DRIVERS).join(", ")}`);
  }
  return load();
}
