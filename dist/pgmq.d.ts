import { a as RunHandler, n as WorkflowDb, t as TxEnqueue } from "./index-B6x2P-pR.js";

//#region src/adapters/pgmq/pgmq.d.ts

/** Configuration shared by the pgmq enqueue and drain helpers. */
interface PgmqOpts {
  /** Queue name. Default `iterativeflow_wakes`. */
  queue?: string;
}
/**
 * Create the pgmq queue (run once at deploy). Requires the `pgmq` extension:
 * `CREATE EXTENSION pgmq;`. Safe to call repeatedly — `pgmq.create` is a no-op
 * when the queue already exists.
 */
declare const createPgmqQueue: (db: WorkflowDb, opts?: PgmqOpts) => Promise<void>;
/**
 * A {@link TxEnqueue} that records a wake as a pgmq message instead of a graphile
 * job. Runs inside the run's suspend/start transaction, so the wake commits
 * atomically with the run state. A `run_at` in the future becomes a pgmq
 * `delay`, so the message stays invisible until the wake is due.
 */
declare const createPgmqEnqueue: (opts?: PgmqOpts) => TxEnqueue;
/** Options for {@link drainAndRunPgmq}. */
interface DrainPgmqOpts extends PgmqOpts {
  /**
   * Visibility timeout (seconds): how long a read message stays invisible while
   * `handleRun` processes it. If the process crashes, the message reappears
   * after this window — the at-least-once recovery path. Default 60.
   */
  vt?: number;
  /** Max messages to read per drain. Default 100. */
  qty?: number;
}
/**
 * One serverless tick over pgmq: read every visible wake, advance each run with
 * `engine.handleRun`, and delete the message on success. A message whose
 * `handleRun` throws is left to reappear after the visibility timeout —
 * `handleRun`'s claim makes the redelivery idempotent.
 */
declare const drainAndRunPgmq: (engine: RunHandler, db: WorkflowDb, opts?: DrainPgmqOpts) => Promise<{
  ran: string[];
}>;
//#endregion
export { type DrainPgmqOpts, type PgmqOpts, type RunHandler, createPgmqEnqueue, createPgmqQueue, drainAndRunPgmq };
//# sourceMappingURL=pgmq.d.ts.map