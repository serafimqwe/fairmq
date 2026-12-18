import type { Cluster, Redis } from "ioredis";

const SLOTS = 16_384;

/** The slot Valkey assigns to `key`: CRC16 (XMODEM) of its hash tag, or of the whole key without one. */
export function keySlot(key: string): number {
  const open = key.indexOf("{");
  const close = open < 0 ? -1 : key.indexOf("}", open + 1);
  const tag = close > open + 1 ? key.slice(open + 1, close) : key;
  let crc = 0;
  for (const byte of Buffer.from(tag)) {
    crc ^= byte << 8;
    for (let bit = 0; bit < 8; bit++) {
      crc = crc & 0x80_00 ? ((crc << 1) ^ 0x10_21) & 0xff_ff : (crc << 1) & 0xff_ff;
    }
  }
  return crc % SLOTS;
}

export function isCluster(client: Redis | Cluster): client is Cluster {
  return client.isCluster;
}

export function nodeKey(node: Redis): string {
  return `${node.options.host}:${node.options.port}`;
}

/** The client's connection to the node `key` names (`host:port`); `undefined` if it has none. */
export function nodeByKey(cluster: Cluster, key: string): Redis | undefined {
  return cluster.nodes("master").find((node) => nodeKey(node) === key);
}

/** The client's connection to the master serving `key`'s slot, as its slot map says now. */
export function nodeServing(cluster: Cluster, key: string): Redis | undefined {
  const owner = cluster.slots[keySlot(key)]?.[0];
  return owner === undefined ? undefined : nodeByKey(cluster, owner);
}

/** The connection that runs a command for `key`: on a cluster, the node `node` names or else the slot's master. */
export function connectionTo(
  client: Redis | Cluster,
  key: string,
  node?: string,
): Redis | undefined {
  if (!isCluster(client)) {
    return client;
  }
  return node === undefined ? nodeServing(client, key) : nodeByKey(client, node);
}

/** `SCRIPT LOAD` on the client's server, or on each master of a cluster. */
export async function loadEverywhere(
  client: Redis | Cluster,
  scripts: ReadonlyArray<string>,
): Promise<void> {
  if (isCluster(client)) {
    // A cluster knows its masters only once ready; the ping waits for that.
    await client.ping();
  }
  const nodes = isCluster(client) ? client.nodes("master") : [client];
  await Promise.all(nodes.flatMap((node) => scripts.map((lua) => node.script("LOAD", lua))));
}
