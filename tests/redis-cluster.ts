import { GenericContainer, Wait } from "testcontainers";
import type { StartedTestContainer } from "testcontainers";
import { Cluster } from "ioredis";
import type { ClusterOptions } from "ioredis";

export interface TestCluster {
  /** A new client for the cluster; `natMap` translates the nodes' in-container addresses. */
  connect: (opts?: ClusterOptions) => Cluster;
  /** The in-container port of the master that serves `slot` now. */
  masterPort: (slot: number) => Promise<number>;
  /** The in-container port of a replica of the master on `port`. */
  replicaPort: (port: number) => Promise<number>;
  /** `kill -9` of one node: no shutdown, no handover, like a crashed host. */
  kill: (port: number) => Promise<void>;
  /** Run a `valkey-cli` command against one node, by its in-container port. */
  cli: (port: number, ...args: Array<string>) => Promise<string>;
  stop: () => Promise<void>;
}

interface ClusterNode {
  id: string;
  port: number;
  master: boolean;
  masterId: string;
  ranges: Array<[number, number]>;
}

const PORTS = [7000, 7001, 7002, 7003, 7004, 7005];

/**
 * Three masters, each with a replica, in one container: one image to pull, no Docker network,
 * and the nodes announce 127.0.0.1, which `natMap` maps to the host's ports.
 */
export async function startTestCluster(): Promise<TestCluster> {
  const image = process.env.TEST_REDIS_IMAGE ?? "valkey/valkey:8-alpine";
  const bin = image.startsWith("redis") ? "redis" : "valkey";
  const servers = PORTS.map(
    (port) =>
      `${bin}-server --port ${port} --cluster-enabled yes --cluster-config-file /tmp/n${port}.conf ` +
      `--cluster-node-timeout 1000 --cluster-announce-ip 127.0.0.1 --maxmemory-policy noeviction ` +
      `--save '' --appendonly no --daemonize yes --pidfile /tmp/v${port}.pid --logfile /tmp/v${port}.log`,
  );
  const nodes = PORTS.map((port) => `127.0.0.1:${port}`).join(" ");
  const script = [
    ...servers,
    `for p in ${PORTS.join(" ")}; do until ${bin}-cli -p $p ping >/dev/null 2>&1; do sleep 0.1; done; done`,
    `${bin}-cli --cluster create ${nodes} --cluster-replicas 1 --cluster-yes >/tmp/create.log`,
    `for p in ${PORTS.join(" ")}; do until ${bin}-cli -p $p cluster info | grep -q cluster_state:ok; do sleep 0.1; done; done`,
    // A replica still in its first sync would lose what it was sent before the failover tests.
    `for p in ${PORTS.join(" ")}; do until ${bin}-cli -p $p role | head -1 | grep -q master || ${bin}-cli -p $p info replication | grep -q master_link_status:up; do sleep 0.1; done; done`,
    "echo CLUSTER READY",
    "exec tail -f /dev/null",
  ].join("\n");
  const container: StartedTestContainer = await new GenericContainer(image)
    .withEntrypoint(["sh", "-c"])
    .withCommand([script])
    .withExposedPorts(...PORTS)
    .withWaitStrategy(Wait.forLogMessage(/CLUSTER READY/))
    .withStartupTimeout(60_000)
    .start();
  const host = container.getHost();
  const natMap = Object.fromEntries(
    PORTS.map((port) => [`127.0.0.1:${port}`, { host, port: container.getMappedPort(port) }]),
  );
  const cli = async (port: number, ...args: Array<string>) => {
    const { output, exitCode } = await container.exec([`${bin}-cli`, "-p", String(port), ...args]);
    if (exitCode !== 0) {
      throw new Error(`${bin}-cli ${args.join(" ")}: ${output}`);
    }
    return output.trim();
  };
  // The view of the first node that answers, without the failed ones.
  const clusterNodes = async (): Promise<Array<ClusterNode>> => {
    for (const port of PORTS) {
      const out = await cli(port, "cluster", "nodes").catch(() => "");
      if (out === "") {
        continue;
      }
      return out
        .split("\n")
        .map((line) => line.split(" "))
        .filter(([, , flags = ""]) => !flags.includes("fail"))
        .map(([id = "", address = "", flags = "", masterId = "", , , , , ...ranges]) => ({
          id,
          port: Number(address.split("@")[0]?.split(":")[1]),
          master: flags.includes("master"),
          masterId,
          ranges: ranges.map((range): [number, number] => {
            const [from = -1, to = from] = range.split("-").map(Number);
            return [from, to];
          }),
        }));
    }
    throw new Error("no cluster node answers");
  };
  return {
    connect: (opts = {}) =>
      new Cluster([{ host, port: container.getMappedPort(PORTS[0] ?? 7000) }], {
        natMap,
        ...opts,
      }),
    cli,
    masterPort: async (slot) => {
      const master = (await clusterNodes()).find(
        (n) => n.master && n.ranges.some(([from, to]) => slot >= from && slot <= to),
      );
      if (master === undefined) {
        throw new Error(`no master serves slot ${slot}`);
      }
      return master.port;
    },
    replicaPort: async (port) => {
      const nodes = await clusterNodes();
      const masterId = nodes.find((n) => n.port === port)?.id;
      const replica = nodes.find((n) => !n.master && n.masterId === masterId);
      if (replica === undefined) {
        throw new Error(`no replica of ${port}`);
      }
      return replica.port;
    },
    kill: async (port) => {
      await container.exec(["sh", "-c", `kill -9 $(cat /tmp/v${port}.pid)`]);
    },
    stop: async () => {
      await container.stop();
    },
  };
}
