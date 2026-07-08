import { A as EventRow, B as StepRow, C as SuspendReason, D as SignalDeliveryResult, E as RetryResult, F as RUN_STATUSES, G as BackoffPolicy, H as TimerRow, I as RunRow, K as StandardSchemaV1, L as RunStatus, M as FLOW_ERROR_CODES, N as FlowError, O as SignalIssue, P as FlowErrorCode, R as STEP_STATUSES, S as StepOpts, T as ListRunsOpts, U as Duration, V as StepStatus, W as DurationString, _ as Row, b as StartOpts, c as DefineFlowOpts, d as FlowTables, f as HealthReport, g as MetricsRecorder, h as Logger, i as DispatcherStartOpts, j as EventType, k as EVENT_TYPES, l as FlowContext, m as ListRunsPage, n as WorkflowDb, o as CronSpec, p as InvokeOpts, r as Dispatcher, s as DefaultFlowTables, t as TxEnqueue, u as FlowHandle, v as RunDetail, w as WaitUntil, x as StepArg, y as SignalOpts, z as SignalRow } from "./index-B6x2P-pR.js";
import { a as consoleLogger, c as LoopNode, d as StepNode, f as FlowContract, i as defineFlow, l as SignalNode, n as EngineOpts, o as FlowDefinition, p as defineContract, r as createEngine, s as FlowNode, t as Engine, u as SleepNode } from "./engine-DFYSaQ93.js";

//#region src/util/errors.d.ts
/** Construct a plain {@link FlowError} for storage/event payloads. */
declare const flowError: (code: FlowErrorCode, message: string) => FlowError;
/**
 * Thrown from inside a step or directly from a flow body. Set `nonRetryable`
 * to bypass retries when the failure is permanent (e.g. validation error).
 */
declare class FlowRuntimeError extends Error {
  /** Stable error code carried over into the persisted {@link FlowError}. */
  readonly code: string;
  /** When `true`, retries are skipped and the step / run is marked terminal. */
  readonly nonRetryable: boolean;
  /** @param opt - `code` is required; `nonRetryable` defaults to `false`. */
  constructor(opt: {
    code: string;
    message: string;
    nonRetryable?: boolean;
    cause?: unknown;
  });
}
/** Normalize any thrown value into a {@link FlowError} suitable for persisting. */
declare const toFlowError: (err: unknown) => FlowError;
//#endregion
//#region src/engine/suspend.d.ts
interface SuspendOpts {
  wakeAt?: Date;
  wakeOn?: string;
  reason: SuspendReason;
}
/**
 * Control-flow signal thrown by `ctx.sleep` / `ctx.signal` / `ctx.invoke` to
 * park a run; the engine catches it and writes a transient status. It is not a
 * failure.
 *
 * Because it extends `Error`, a `try/catch` around a `ctx.*` call **swallows the
 * suspend** and the run never parks. Any catch wrapping `ctx.*` must re-throw it:
 *
 * @example
 * ```ts
 * try {
 *   await ctx.signal("approval", { timeout: "24h" });
 * } catch (err) {
 *   if (isSuspend(err)) throw err; // let the run park
 *   // ...handle real errors
 * }
 * ```
 */
declare class FlowSuspend extends Error {
  readonly wakeAt?: Date;
  readonly wakeOn?: string;
  readonly reason: SuspendReason;
  constructor(opt: SuspendOpts);
}
/** Type guard for {@link FlowSuspend}. Use to re-throw suspends from a `catch` that wraps `ctx.*`. */
declare const isSuspend: (err: unknown) => err is FlowSuspend;
//#endregion
//#region src/builder/flow.d.ts
interface FlowState {
  readonly name: string;
  readonly version: number;
  readonly input?: StandardSchemaV1<unknown, unknown>;
  readonly nodes: ReadonlyArray<FlowNode>;
  readonly outputFn?: (arg: {
    input: unknown;
  }) => unknown;
}
/**
 * Returned by `.output(...)` — the only continuation it supports is `build()`,
 * which finalizes a flow whose output type is the value returned by `output`.
 */
declare class TerminalFlowBuilder<I, O> {
  private readonly state;
  /** @internal */
  constructor(state: FlowState);
  /** Finalize and return a {@link FlowDefinition} for `engine.register(...)`. */
  build(): FlowDefinition<I, O>;
}
/**
 * Fluent flow builder. Every method returns a NEW instance so chains never
 * mutate one another. `Channel` tracks the value threaded between steps; `Out`
 * is the contract-imposed upper bound on `.output(...)` (`unknown` — no bound —
 * for `flow(name)`; the contract's output type for `flow(contract)`).
 */
declare class FlowBuilder<I, Channel, Out = unknown> {
  private readonly state;
  /** @internal */
  constructor(state: FlowState);
  private withState;
  private append;
  /** Set the schema version. Bump when you reshape the body; must not regress. */
  version(version: number): FlowBuilder<I, Channel, Out>;
  /** Attach a Standard Schema validator for the run input. Resets the channel type to the input. */
  input<I2>(schema: StandardSchemaV1<unknown, I2>): FlowBuilder<I2, I2, Out>;
  /** Append a memoized step. Its return value becomes the next channel value. */
  step<T>(name: string, fn: (arg: StepArg<Channel>) => T | Promise<T>, opts?: StepOpts): FlowBuilder<I, Awaited<T>, Out>;
  /** Append a sleep — pauses the run until `duration` elapses. Channel is unchanged. */
  sleep(duration: Duration): FlowBuilder<I, Channel, Out>;
  /** Append a loop. The sub-builder's chain is executed until `opts.until(channel)` is `true`. */
  loop(opts: {
    until: (input: Channel) => boolean;
  }, body: (sub: FlowBuilder<I, Channel>) => FlowBuilder<I, Channel>): FlowBuilder<I, Channel, Out>;
  /** Append a signal await. The delivered payload becomes the next channel value. */
  signal<T>(name: string, opts?: SignalOpts<T>): FlowBuilder<I, T, Out>;
  /** Append a signal await with a custom `merge` that combines the channel and payload. */
  signal<T, R>(name: string, opts: SignalOpts<T>, merge: (input: Channel, payload: T) => R): FlowBuilder<I, R, Out>;
  /**
   * Set a final transform run on the channel value before the run completes.
   * For a contract-seeded flow the returned value is constrained to the
   * contract's output type (`O2 extends Out`); for `flow(name)` it is inferred.
   */
  output<O2 extends Out>(fn: (arg: {
    input: Channel;
  }) => O2): TerminalFlowBuilder<I, O2>;
  /** Finalize and return a {@link FlowDefinition} for `engine.register(...)`. */
  build(): FlowDefinition<I, Channel>;
}
/**
 * Start a new flow builder. Each chaining call returns a NEW builder instance —
 * branches don't share state, so `const a = flow("x"); const b = a.step(...);`
 * leaves `a` untouched.
 *
 * Pass a {@link FlowContract} instead of a name to seed `name`/`version`/`input`
 * from the contract and constrain `.output(...)` to the contract's output type —
 * the worker's body then cannot drift from the enqueue-only `.start` callers.
 */
declare function flow(name: string): FlowBuilder<unknown, undefined, unknown>;
/** Seed a builder from a {@link FlowContract} — pins `name`/`version`/`input` and constrains `.output(...)` to the contract's output type. */
declare function flow<I, O>(contract: FlowContract<I, O>): FlowBuilder<I, I, O>;
//#endregion
//#region src/storage/setup.d.ts
/**
 * Apply the `workflow.*` schema by executing the bundled migration.
 * Idempotent: the SQL uses `IF NOT EXISTS` everywhere.
 */
declare const applyFlowSchema: (db: WorkflowDb) => Promise<void>;
/** Drop the entire `workflow` schema. Destructive — meant for test teardown. */
declare const dropFlowSchema: (db: WorkflowDb) => Promise<void>;
//#endregion
export { type BackoffPolicy, type CronSpec, type DefaultFlowTables, type DefineFlowOpts, type Dispatcher, type DispatcherStartOpts, type Duration, type DurationString, EVENT_TYPES, type Engine, type EngineOpts, type EventRow, type EventType, FLOW_ERROR_CODES, type FlowBuilder, type FlowContext, type FlowContract, type FlowDefinition, type FlowError, type FlowErrorCode, type FlowHandle, type FlowNode, FlowRuntimeError, FlowSuspend, type FlowTables, type HealthReport, type InvokeOpts, type ListRunsOpts, type ListRunsPage, type Logger, type LoopNode, type MetricsRecorder, RUN_STATUSES, type RetryResult, type Row, type RunDetail, type RunRow, type RunStatus, STEP_STATUSES, type SignalDeliveryResult, type SignalIssue, type SignalNode, type SignalOpts, type SignalRow, type SleepNode, type StartOpts, type StepArg, type StepNode, type StepOpts, type StepRow, type StepStatus, type SuspendOpts, type SuspendReason, type TerminalFlowBuilder, type TimerRow, type TxEnqueue, type WaitUntil, type WorkflowDb, applyFlowSchema, consoleLogger, createEngine, defineContract, defineFlow, dropFlowSchema, flow, flowError, isSuspend, toFlowError };
//# sourceMappingURL=index.d.ts.map