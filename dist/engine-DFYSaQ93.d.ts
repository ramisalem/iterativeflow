import { D as SignalDeliveryResult, E as RetryResult, K as StandardSchemaV1, L as RunStatus, S as StepOpts, T as ListRunsOpts, U as Duration, b as StartOpts, c as DefineFlowOpts, d as FlowTables, f as HealthReport, g as MetricsRecorder, h as Logger, l as FlowContext, m as ListRunsPage, n as WorkflowDb, o as CronSpec, r as Dispatcher, s as DefaultFlowTables, t as TxEnqueue, u as FlowHandle, v as RunDetail, x as StepArg, y as SignalOpts } from "./index-B6x2P-pR.js";
import { Pool } from "pg";

//#region src/builder/contract.d.ts

/**
 * The light, body-free identity of a flow: `name`, `version`, and input schema,
 * plus a phantom output type `O`. An enqueue-only process imports the contract
 * (not the flow body) to obtain a typed `.start` handle via
 * {@link Engine.enqueueHandle}, so it never pulls the body's heavy transitive
 * deps into its image. The worker builds the real flow *from* the same contract
 * (`flow(contract)`), so name/version/input/output cannot drift between them.
 *
 * `O` is carried only by the phantom `__output` marker — never set at runtime.
 * It threads the output type the implementation must satisfy through to
 * `FlowHandle<I, O>` and constrains `flow(contract).output(...)`.
 */
interface FlowContract<I, O> {
  /** Flow name — the routing key (`flow:run:<name>@<version>`) and `runs.name`. */
  readonly name: string;
  /** Schema version. Must match the implementing flow's version. */
  readonly version: number;
  /** Standard Schema validator for the run input. */
  readonly input?: StandardSchemaV1<unknown, I>;
  /** Phantom carrier for the output type `O`. Never present at runtime. */
  readonly __output?: O;
}
/**
 * Define a {@link FlowContract}. Pass the output type as the second type
 * argument so the implementation and `.start()` callers stay typed:
 *
 * @example
 * ```ts
 * const cloneContract = defineContract<{ mediaId: string }, { status: "done" }>({
 *   name: "clone-media",
 *   version: 1,
 *   input: z.object({ mediaId: z.string() }),
 * });
 * ```
 */
declare const defineContract: <I, O = unknown>(contract: {
  name: string;
  version: number;
  input?: StandardSchemaV1<unknown, I>;
}) => FlowContract<I, O>;
//#endregion
//#region src/builder/types.d.ts
/** Node in a builder-produced flow plan: one `ctx.step(...)` call. */
interface StepNode {
  /** Discriminator. */
  kind: "step";
  /** Step name — also the base of its cursor key. */
  name: string;
  /** Step body (the function passed to `.step(name, fn)`). */
  fn: (arg: StepArg<unknown>) => unknown;
  /** Per-step options (retries, backoff, timeout, classify). */
  opts?: StepOpts;
}
/** Node in a builder-produced flow plan: one `ctx.sleep(...)` call. */
interface SleepNode {
  /** Discriminator. */
  kind: "sleep";
  /** How long to suspend before resuming. */
  duration: Duration;
}
/** Node in a builder-produced flow plan: one `ctx.signal(...)` await. */
interface SignalNode {
  /** Discriminator. */
  kind: "signal";
  /** Signal name — `signal:<name>` is the canonical cursor key. */
  name: string;
  /** Per-signal options (schema, timeout). */
  opts?: SignalOpts<unknown>;
  /** Combine the channel value with the delivered payload; defaults to replacing the channel. */
  merge?: (input: unknown, payload: unknown) => unknown;
}
/** Node in a builder-produced flow plan: iterate child nodes until `until(channel)` is `true`. */
interface LoopNode {
  /** Discriminator. */
  kind: "loop";
  /** Stop condition evaluated against the channel value before each iteration. */
  until: (input: unknown) => boolean;
  /** Body executed each iteration. */
  nodes: ReadonlyArray<FlowNode>;
}
/** Discriminated union of builder-produced flow plan nodes. */
type FlowNode = StepNode | SleepNode | SignalNode | LoopNode;
/** Result of `flow(...).build()`. The shape `engine.register(...)` accepts. */
interface FlowDefinition<I, O> {
  /** Flow name. */
  readonly name: string;
  /** Schema version. Bump on body-shape changes. */
  readonly version: number;
  /** Standard Schema validator for the run input. */
  readonly input?: StandardSchemaV1<unknown, I>;
  /** Static node tree (drives drift detection via `checkCompat`). */
  readonly nodes: ReadonlyArray<FlowNode>;
  /** Compiled body — the function the engine actually runs. */
  readonly body: (ctx: FlowContext, input: I) => Promise<O>;
  /**
   * Schemas declared via `.signal(name, { schema })` collected from the static
   * node tree at build time. Lets the engine validate incoming payloads at
   * `engine.signal(...)` delivery time, before they are persisted.
   */
  readonly signalSchemas?: ReadonlyMap<string, StandardSchemaV1<unknown, unknown>>;
}
//#endregion
//#region src/engine/loggers.d.ts
/** Minimal {@link Logger} that prints structured payloads to `console`. */
declare const consoleLogger: () => Logger;
//#endregion
//#region src/engine/engine.d.ts
/**
 * Options for {@link createEngine}. `db` and `pool` are required; `tables`
 * is optional and defaults to the internal `workflow.*` table objects.
 *
 * Pass `tables` to make `engine.status()` and `engine.listRuns()` return
 * rows with your drizzle-inferred types (including custom columns).
 */
interface EngineOpts<T extends FlowTables = DefaultFlowTables> {
  /** Drizzle handle bound to the Postgres database hosting the workflow tables. */
  db: WorkflowDb;
  /**
   * Postgres connection pool. Caller-owned — `pool.end()` is the caller's
   * responsibility after `engine.stop()`. Size to at least
   * `worker.concurrency + handles awaiting result() + reconciler headroom`.
   */
  pool: Pool;
  /**
   * Optional — pass `flowTables` from `./iterativeflow-schema` only if you
   * customized table names, the `pgSchema` name, or added columns the
   * engine should see. Defaults to the internal `workflow.*` tables.
   */
  tables?: T;
  /** Structured logger; defaults to a noop. */
  logger?: Logger;
  /** Optional telemetry recorder; every method is optional. */
  metrics?: MetricsRecorder;
  /** graphile-worker runner settings. Omit for defaults. */
  worker?: {
    /** Postgres schema for graphile-worker. Default `"graphile_worker"`. */
    schema?: string;
    /** Worker concurrency. Default 5. Should be `<= pool.max`. */
    concurrency?: number;
    /** Poll interval (ms) when no NOTIFY arrives. Default 1000. */
    pollInterval?: number;
    /** Override the transaction-scoped enqueue (advanced/test — defaults to graphile). */
    enqueue?: TxEnqueue;
  };
  /**
   * Override the run {@link Dispatcher} (advanced — defaults to the resident
   * graphile worker). Swap for a serverless dispatcher that exposes
   * `engine.handleRun` to an HTTP route instead of polling.
   */
  dispatcher?: Dispatcher;
  /**
   * How `handle.result()` / `handle.wait()` deliver completion.
   *
   * - `"listen"` (default) — block on the `flow_terminal` LISTEN channel; needs
   *   a resident process.
   * - `"poll"` — there is no resident listener (serverless): `result()`/`wait()`
   *   on a non-terminal run throw, directing callers to `engine.status(runId)`
   *   or a terminal webhook. `result()` on an already-terminal run still returns.
   */
  results?: "listen" | "poll";
  /**
   * Orphan reconciler — re-enqueues runs whose status looks stuck. **ON by
   * default.** Pass `false` to disable, or an object to tune.
   */
  reconciler?: false | {
    /** Sweep cadence (5-field cron). Default `"* * * * *"` (every minute). */
    schedule?: string;
    /** Runs idle longer than this are re-enqueue candidates. Default 60_000. */
    graceMs?: number;
    /** `running` runs untouched longer than this are treated as stuck. Default 600_000. */
    runningStuckMs?: number;
  };
  /**
   * Retention sweeps — **delete** old terminal runs and event rows so the
   * tables don't grow unbounded. **OFF by default.** Pass an object to enable;
   * `false` is the same as omitting it.
   */
  retention?: false | {
    /** Drop terminal runs older than this on each sweep. */
    runsOlderThan?: Duration;
    /** Drop event rows older than this on each sweep. */
    eventsOlderThan?: Duration;
    /** Sweep cadence (5-field cron). Default `"0 * * * *"` (hourly). */
    schedule?: string;
    /** Rows deleted per sweep batch. Default 1000. */
    batchSize?: number;
  };
  /** Hard caps on execution and payload sizes. Omit for defaults. */
  limits?: {
    /**
     * Ceiling on a run's `attempts`; exceeding it fails the run with
     * `RUN_ATTEMPTS_EXHAUSTED`. Default 100.
     */
    maxRunAttempts?: number;
    /** Fallback step timeout (ms) when `StepOpts.timeoutMs` is unset. */
    defaultStepTimeoutMs?: number;
    /** Max bytes per `handle.start` input (JSON). */
    maxInputBytes?: number;
    /** Max bytes per `ctx.step` return value (JSON). */
    maxStepResultBytes?: number;
    /** Max bytes per `engine.signal` payload (JSON). */
    maxSignalPayloadBytes?: number;
    /** Maximum `ctx.invoke` chain depth (root = 1). Default 10. */
    maxInvokeDepth?: number;
    /** Maximum direct children spawned by a single run via `ctx.invoke`. Default 1000. */
    maxChildrenPerRun?: number;
  };
}
/**
 * Runtime API surface returned by {@link createEngine}. Generic over the
 * caller's {@link FlowTables} so `status()` and `listRuns()` return rows
 * with the consumer's drizzle-inferred row types.
 */
interface Engine<T extends FlowTables = DefaultFlowTables> {
  /** Register a flow built with `flow(...)` or `defineFlow(...)`. */
  register<I, O>(def: FlowDefinition<I, O> | DefineFlowOpts<I, O>): FlowHandle<I, O>;
  /**
   * Build a typed enqueue-only {@link FlowHandle} from a {@link FlowContract}
   * without registering a body. The process can `.start`/`.result` the flow but
   * never claims it (it adds nothing to the worker's task list) — the worker
   * that {@link Engine.register}ed the body runs it. Lets an API process start
   * flows from the light contract without importing the body's heavy deps.
   */
  enqueueHandle<I, O>(contract: FlowContract<I, O>): FlowHandle<I, O>;
  /**
   * Low-level, untyped escape hatch behind {@link Engine.enqueueHandle}, for
   * dynamic/codegen callers with no static contract. Prefer `enqueueHandle`.
   */
  enqueue(name: string, version: number, input: unknown, opts?: StartOpts): Promise<{
    runId: string;
    status: RunStatus;
  }>;
  /** Register a cron task. Must be called before {@link Engine.listen}. */
  defineCron(spec: CronSpec): void;
  /**
   * Run one stateless claim → replay → run-to-suspend → persist cycle for a
   * run. The resident dispatcher calls this from its poll loop; a serverless
   * dispatcher exposes it to an HTTP route so one invocation advances the run,
   * then exits.
   */
  handleRun(runId: string): Promise<void>;
  /** Start consuming the queue. Idempotent. */
  listen(): Promise<void>;
  /** Drain in-flight runs and stop dispatching. Idempotent. */
  stop(): Promise<void>;
  /** Wire `stop()` to the given process signals (default `["SIGTERM","SIGINT"]`). */
  attachShutdownSignals(signals?: ReadonlyArray<NodeJS.Signals>): () => void;
  /**
   * Deliver a payload to an armed signal, or buffer it for a future arm.
   * Returns the {@link SignalDeliveryResult} so callers branch on the outcome.
   */
  signal(runId: string, signalName: string, payload?: unknown): Promise<SignalDeliveryResult>;
  /** Mark a run canceled. Aborts the in-flight step's AbortSignal if running. */
  cancel(runId: string, reason?: string): Promise<void>;
  /**
   * Re-enqueue a `failed` run for replay. Memoized `ok` step results are
   * preserved, the `failed_terminal` step row is deleted, the run is reset
   * to `pending` with `attempts=0`. The body re-executes from the failing
   * step. Returns the {@link RetryResult} so callers can branch on whether
   * the run was actually queued, missing, or not in `failed` status.
   */
  retry(runId: string): Promise<RetryResult>;
  /**
   * Re-enqueue runs whose status looks stuck (orphaned by a crash between a
   * drain and `handleRun`, or a worker that died mid-run). The resident
   * dispatcher runs this on a cron; a serverless host drives it from a scheduled
   * `/cron` trigger. Returns how many runs were re-enqueued.
   */
  reconcile(): Promise<{
    reEnqueued: number;
  }>;
  /** Snapshot of run + steps + timers + signals. */
  status(runId: string): Promise<RunDetail<T> | undefined>;
  /** Liveness ping. */
  health(): Promise<HealthReport>;
  /** Paginated list of runs filtered by name/status/tag/created-window. */
  listRuns(opt?: ListRunsOpts): Promise<ListRunsPage<T>>;
  /** Delete event rows older than `olderThan`. Returns the count removed. */
  pruneEvents(opt: {
    olderThan: Date;
    batchSize?: number;
  }): Promise<number>;
  /** Delete terminal-status run rows older than `olderThan`. Returns the count removed. */
  pruneRuns(opt: {
    olderThan: Date;
    status?: ReadonlyArray<"done" | "failed" | "canceled">;
    batchSize?: number;
  }): Promise<number>;
}
/**
 * Construct an engine. Wires the registry, storage, worker, and reconciler.
 *
 * Generic over `T extends FlowTables`: when you pass `tables`, the row
 * types returned by `engine.status()` and `engine.listRuns()` reflect
 * your drizzle schema (including columns you added). Without `tables`,
 * `T` defaults to the engine's internal table objects.
 */
declare const createEngine: <T extends FlowTables = DefaultFlowTables>(opt: EngineOpts<T>) => Engine<T>;
/** Hand-written flow factory — same as `flow().build()` for the simple `(ctx, input) => out` case. */
declare const defineFlow: <I, O>(opts: DefineFlowOpts<I, O>) => DefineFlowOpts<I, O>;
//#endregion
export { consoleLogger as a, LoopNode as c, StepNode as d, FlowContract as f, defineFlow as i, SignalNode as l, EngineOpts as n, FlowDefinition as o, defineContract as p, createEngine as r, FlowNode as s, Engine as t, SleepNode as u };
//# sourceMappingURL=engine-DFYSaQ93.d.ts.map