/** Worker liveness: the heartbeat each worker sends with its lease renewal, and its listing. */

/** A live worker, as `workers()` lists it; times on Valkey's clock. */
export interface GroupedWorkerInfo {
  /** The worker's id, as `GroupedWorker.id`. */
  id: string;
  host: string;
  pid: number;
  concurrency: number;
  /** Items in flight at the last heartbeat. */
  busy: number;
  /** Epoch ms of the worker's first heartbeat. */
  startedAt: number;
  /** Ms since the last heartbeat. */
  lastSeenMs: number;
}

/** What a worker reports with each lease renewal (`extend`). */
export interface GroupedHeartbeat {
  workerId: string;
  /** How long the worker stays listed without another heartbeat. */
  ttlMs: number;
  host: string;
  pid: number;
  concurrency: number;
  busy: number;
}

// A queue has a handful of workers; the cap only keeps one script call bounded.
export const WORKERS_LIMIT = 1000;

// Three renewals missed in a row: one slow tick is not a death.
export const HEARTBEATS_MISSED = 3;

export function heartbeatArgs(beat: GroupedHeartbeat | undefined) {
  return {
    worker: beat?.workerId ?? "",
    ttl: beat === undefined ? 0 : Math.max(1, Math.round(beat.ttlMs)),
    host: beat?.host ?? "",
    pid: beat?.pid ?? 0,
    concurrency: beat?.concurrency ?? 0,
    busy: beat?.busy ?? 0,
  };
}

const FIELDS_PER_WORKER = 7;

export function toWorkerInfos(flat: Array<string | number>): Array<GroupedWorkerInfo> {
  const workers: Array<GroupedWorkerInfo> = [];
  for (let i = 0; i + FIELDS_PER_WORKER - 1 < flat.length; i += FIELDS_PER_WORKER) {
    workers.push({
      id: String(flat[i]),
      host: String(flat[i + 1]),
      pid: Number(flat[i + 2]),
      concurrency: Number(flat[i + 3]),
      busy: Number(flat[i + 4]),
      startedAt: Number(flat[i + 5]),
      lastSeenMs: Number(flat[i + 6]),
    });
  }
  return workers.sort((a, b) => a.startedAt - b.startedAt || a.id.localeCompare(b.id));
}
