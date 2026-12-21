import { createServer } from "node:net";
import type { AddressInfo } from "node:net";
import { setTimeout as sleep } from "node:timers/promises";
import { GenericContainer, getContainerRuntimeClient, Wait } from "testcontainers";
import type { StartedTestContainer } from "testcontainers";

export interface TestRedis {
  url: string;
  stop: () => Promise<void>;
  /** Stops the server and starts it again on the same port, running `whileDown` in between. */
  restart: (whileDown?: () => Promise<void>) => Promise<void>;
  /** Freezes the server (`docker pause`): connections stay open, nothing answers. */
  pause: () => Promise<void>;
  unpause: () => Promise<void>;
}

export interface TestRedisOptions {
  /** Extra server flags, e.g. `["--appendonly", "yes"]`. */
  args?: Array<string>;
}

// Testcontainers takes ms; long enough for Valkey's shutdown to flush and fsync the AOF.
const GRACEFUL_STOP_MS = 10_000;
const PORT_TRIES = 5;

/** A throwaway Valkey per test file, `noeviction` like production; `TEST_REDIS_IMAGE` swaps the server. */
export async function startTestRedis(opts: TestRedisOptions = {}): Promise<TestRedis> {
  const image = process.env.TEST_REDIS_IMAGE ?? "valkey/valkey:8-alpine";
  const server = image.startsWith("redis") ? "redis-server" : "valkey-server";
  // A fixed host port survives a restart, so clients reconnect to the same URL like in production.
  const { container, hostPort } = await retryPortClash(async () => {
    const port = await freePort();
    const started: StartedTestContainer = await new GenericContainer(image)
      .withCommand([server, "--maxmemory-policy", "noeviction", ...(opts.args ?? [])])
      .withExposedPorts({ container: 6379, host: port })
      .withWaitStrategy(Wait.forLogMessage(/Ready to accept connections/))
      .start();
    return { container: started, hostPort: port };
  });
  const runtime = await getContainerRuntimeClient();
  const handle = runtime.container.getById(container.getId());
  return {
    url: `redis://${container.getHost()}:${hostPort}`,
    stop: async () => {
      await container.stop();
    },
    restart: async (whileDown) => {
      await runtime.container.stop(handle, { timeout: GRACEFUL_STOP_MS });
      try {
        await whileDown?.();
      } finally {
        await retryPortClash(() => runtime.container.start(handle));
      }
    },
    pause: async () => {
      await handle.pause();
    },
    unpause: async () => {
      await handle.unpause();
    },
  };
}

// The probed port is free on the host, not in Docker Desktop's VM, where a socket can hold it.
async function retryPortClash<T>(start: () => Promise<T>): Promise<T> {
  for (let attempt = 1; ; attempt++) {
    try {
      return await start();
    } catch (error) {
      if (
        attempt >= PORT_TRIES ||
        !/address already in use|port is already allocated/.test(String(error))
      ) {
        throw error;
      }
      await sleep(200 * attempt);
    }
  }
}

async function freePort(): Promise<number> {
  const probe = createServer();
  await new Promise<void>((resolve) => {
    probe.listen(0, resolve);
  });
  // SAFETY: a TCP server listening on a port has an AddressInfo address.
  const { port } = probe.address() as AddressInfo;
  await new Promise((resolve) => {
    probe.close(resolve);
  });
  return port;
}
