import { GenericContainer, Wait, type StartedTestContainer } from "testcontainers";

/**
 * A throwaway Valkey per test file. Same image and same policy as the dev
 * compose: `noeviction`, because a queue must not lose items to memory
 * pressure.
 */
export async function startTestRedis(): Promise<{ url: string; stop: () => Promise<void> }> {
  const container: StartedTestContainer = await new GenericContainer("valkey/valkey:8-alpine")
    .withCommand(["valkey-server", "--maxmemory-policy", "noeviction"])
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
