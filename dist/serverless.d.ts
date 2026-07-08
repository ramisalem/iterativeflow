import { a as RunHandler, n as WorkflowDb, r as Dispatcher, t as TxEnqueue } from "./index-B6x2P-pR.js";

//#region src/adapters/serverless/dispatcher.d.ts

/**
 * A {@link Dispatcher} with no resident poll loop. Serverless hosts drive runs
 * by calling `engine.handleRun(runId)` from an HTTP route and `drainDueWakes`
 * from a scheduled trigger, so `listen()` starts nothing. Provided so a
 * serverless engine can still call `listen()`/`stop()` uniformly.
 */
declare const createServerlessDispatcher: () => Dispatcher;
//#endregion
//#region src/adapters/serverless/outbox.d.ts
/** Configuration shared by the outbox enqueue, drain, and table helpers. */
interface WakeOutboxOpts {
  /** Fully-qualified table name (schema-qualified if needed). Default `iterativeflow_wake_outbox`. */
  table?: string;
}
/**
 * Create the wake-outbox table if it does not exist. Run once at deploy time
 * (or from a migration). The table is the serverless queue: rows are inserted
 * transactionally with a run's suspend/start and drained by an external trigger.
 */
declare const createWakeOutboxTable: (db: WorkflowDb, opts?: WakeOutboxOpts) => Promise<void>;
/**
 * A {@link TxEnqueue} that records a wake in the outbox instead of a graphile
 * job. Runs inside the run's suspend/start transaction, so the wake commits
 * atomically with the run state — no dual write. One row per run (`run_id` is
 * the key); re-enqueueing a run replaces its `run_at`, mirroring graphile's
 * `job_key` replace semantics.
 */
declare const createOutboxEnqueue: (opts?: WakeOutboxOpts) => TxEnqueue;
/** Inputs to {@link drainDueWakes}. */
interface DrainOpts extends WakeOutboxOpts {
  /** Wake instant to compare against `run_at`. Pass a fixed clock in tests. */
  now: Date;
  /** Max runs to claim per drain. Default 100. */
  limit?: number;
}
/**
 * Claim every run whose wake is due (`run_at <= now`) and remove it from the
 * outbox, returning the run ids for the host to pass to `engine.handleRun`.
 *
 * Claim-by-delete: a crash between drain and `handleRun` leaves the run in a
 * non-terminal `workflow.*` state, which the reconciler cron re-enqueues — that
 * is the at-least-once recovery path, so the outbox itself stays simple.
 * `handleRun`'s claim makes a double-drain harmless (the second attempt is lost).
 */
declare const drainDueWakes: (db: WorkflowDb, opts: DrainOpts) => Promise<string[]>;
//#endregion
//#region src/adapters/serverless/runner.d.ts
/** Options for {@link drainAndRun}. `now` defaults to the current instant. */
type DrainAndRunOpts = Omit<DrainOpts, "now"> & {
  now?: Date;
};
/**
 * One serverless tick: drain every due wake and advance each run once. Wire to a
 * scheduled trigger (cron, queue consumer) that POSTs a `/drain` route. Runs
 * sequentially; a host wanting parallelism can call `engine.handleRun` per id
 * from {@link drainDueWakes} directly.
 */
declare const drainAndRun: (engine: RunHandler, db: WorkflowDb, opts?: DrainAndRunOpts) => Promise<{
  ran: string[];
}>;
//#endregion
export { type DrainAndRunOpts, type DrainOpts, type RunHandler, type WakeOutboxOpts, createOutboxEnqueue, createServerlessDispatcher, createWakeOutboxTable, drainAndRun, drainDueWakes };
//# sourceMappingURL=serverless.d.ts.map