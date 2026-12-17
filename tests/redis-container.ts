import { GenericContainer, Wait } from "testcontainers";
import type { StartedTestContainer } from "testcontainers";

/**
 * A throwaway Valkey per test file. Same image and same policy as the dev
 * compose: `noeviction`, because a queue must not lose items to memory
 * pressure. `TEST_REDIS_IMAGE` swaps the server (CI also runs `redis:7.2`).
 */
export async function startTestRedis(): Promise<{ url: string; stop: () => Promise<void> }> {
  const image = process.env.TEST_REDIS_IMAGE ?? "valkey/valkey:8-alpine";
  const server = image.startsWith("redis") ? "redis-server" : "valkey-server";
  const container: StartedTestContainer = await new GenericContainer(image)
    .withCommand([server, "--maxmemory-policy", "noeviction"])
    .withExposedPorts(6379)
    .withWaitStrategy(Wait.forLogMessage(/Ready to accept connections/))
    .start();
  return {
    url: `redis://${container.getHost()}:${container.getMappedPort(6379)}`,
    stop: async () => {
      await container.stop();
    },
  };
}
