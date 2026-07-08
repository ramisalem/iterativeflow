import "drizzle-orm";
import { PgDatabase, PgQueryResultHKT } from "drizzle-orm/pg-core";
import { StandardSchemaV1 } from "@standard-schema/spec";

//#region src/util/backoff.d.ts

/**
 * Backoff curve for step retries.
 * - `"exponential"` (default): `base * 2^(attempt - 1)` + 10% jitter, capped at `cap`.
 * - `"linear"`: `base * attempt`, capped at `cap`.
 * - `"fixed"`: always `base` (capped at `cap`).
 * - function: caller-provided `attempt -> delay ms`.
 */
type BackoffPolicy = "exponential" | "linear" | "fixed" | ((attempt: number) => number);
//#endregion
//#region src/util/duration.d.ts
declare const UNITS: {
  readonly ms: 1;
  readonly s: 1000;
  readonly sec: 1000;
  readonly secs: 1000;
  readonly second: 1000;
  readonly seconds: 1000;
  readonly m: 60000;
  readonly min: 60000;
  readonly mins: 60000;
  readonly minute: 60000;
  readonly minutes: 60000;
  readonly h: 3600000;
  readonly hr: 3600000;
  readonly hrs: 3600000;
  readonly hour: 3600000;
  readonly hours: 3600000;
  readonly d: 86400000;
  readonly day: 86400000;
  readonly days: 86400000;
  readonly w: 604800000;
  readonly wk: 604800000;
  readonly wks: 604800000;
  readonly week: 604800000;
  readonly weeks: 604800000;
  readonly y: 31557600000;
  readonly yr: 31557600000;
  readonly yrs: 31557600000;
  readonly year: 31557600000;
  readonly years: 31557600000;
};
type Unit = keyof typeof UNITS;
/** String form of a duration: `"5m"`, `"30 seconds"`, `"2h"`, etc. */
type DurationString = `${number}${Unit}` | `${number} ${Unit}`;
/** Duration accepted everywhere: number (ms), a {@link DurationString}, or an absolute `Date`. */
type Duration = number | DurationString | Date;
//#endregion
//#region src/storage/schema.d.ts
/** Run lifecycle states. Terminal: `done`, `failed`, `canceled`. */
declare const RUN_STATUSES: readonly ["pending", "running", "sleeping", "awaiting_signal", "retrying", "done", "failed", "canceled"];
/** Run lifecycle states. Terminal: `done`, `failed`, `canceled`. */
type RunStatus = (typeof RUN_STATUSES)[number];
/** Step lifecycle states. Terminal: `ok`, `failed_terminal`. */
declare const STEP_STATUSES: readonly ["running", "ok", "failed_retry", "failed_terminal"];
/** Step lifecycle states. Terminal: `ok`, `failed_terminal`. */
type StepStatus = (typeof STEP_STATUSES)[number];
/** Event types recorded in `workflow.events` (audit trail). */
declare const EVENT_TYPES: readonly ["started", "step_started", "step_ok", "step_failed", "step_terminal", "sleep_scheduled", "sleep_fired", "signal_armed", "signal_delivered", "signal_timeout", "suspended", "resumed", "completed", "failed", "canceled"];
/** Event types recorded in `workflow.events` (audit trail). */
type EventType = (typeof EVENT_TYPES)[number];
/** Engine-known error codes. User-defined codes are also valid via the open string union. */
declare const FLOW_ERROR_CODES: readonly ["STEP_FAILED", "STEP_RESULT_TOO_LARGE", "STEP_INVALID_AWAIT", "SIGNAL_PAYLOAD_INVALID", "SIGNAL_TIMEOUT", "FLOW_UNKNOWN", "INPUT_INVALID", "RUN_CANCELED", "RUN_ATTEMPTS_EXHAUSTED", "INVOKE_DEPTH_EXCEEDED", "INVOKE_FANOUT_EXCEEDED", "REPLAY_NON_DETERMINISTIC", "REPLAY_INCOMPATIBLE_VERSION", "SCHEMA_MISMATCH"];
/** Engine-known error codes; open string union allows user-defined codes. */
type FlowErrorCode = (typeof FLOW_ERROR_CODES)[number] | (string & {});
/** Structured error payload persisted on failed runs and emitted in failure events. */
interface FlowError {
  /** Stable error code (engine-known or user-defined). */
  code: FlowErrorCode;
  /** Human-readable description. */
  message: string;
  /** Optional captured stack trace. */
  stack?: string;
}
/**
 * Row shape of `workflow.runs`. Hand-written so the public `.d.ts` doesn't
 * depend on the bundled drizzle column brand — a consumer's drizzle copy
 * can't dereference the vendored brand, which silently collapses every
 * column to `unknown` at the call site. A compile-time equivalence check
 * below pins this interface to drizzle's runtime inference so a column
 * rename or type change here fails the build instead of drifting.
 */
interface RunRow {
  id: string;
  name: string;
  version: number;
  status: RunStatus;
  parentRunId: string | null;
  parentCursorKey: string | null;
  input: unknown;
  output: unknown;
  error: FlowError | null;
  attempts: number;
  idempotencyKey: string | null;
  tags: string[] | null;
  createdAt: Date;
  startedAt: Date | null;
  completedAt: Date | null;
  updatedAt: Date;
}
/** Row shape of `workflow.steps`. See {@link RunRow} for why this is hand-written. */
interface StepRow {
  runId: string;
  cursorKey: string;
  status: StepStatus;
  result: unknown;
  error: FlowError | null;
  attempts: number;
  startedAt: Date;
  completedAt: Date | null;
}
/** Row shape of `workflow.timers`. See {@link RunRow} for why this is hand-written. */
interface TimerRow {
  runId: string;
  cursorKey: string;
  fireAt: Date;
  firedAt: Date | null;
}
/** Row shape of `workflow.signals`. See {@link RunRow} for why this is hand-written. */
interface SignalRow {
  runId: string;
  cursorKey: string;
  delivered: boolean;
  payload: unknown;
  expiresAt: Date | null;
  createdAt: Date;
  deliveredAt: Date | null;
}
/** Row shape of `workflow.events`. See {@link RunRow} for why this is hand-written. */
interface EventRow {
  id: number;
  runId: string;
  type: EventType;
  cursorKey: string | null;
  payload: unknown;
  at: Date;
}
//#endregion
//#region src/storage/types.d.ts
interface EnqueueOpts {
  runAt?: Date;
  priority?: number;
}
/** Single validation failure for a signal payload, shaped after Standard Schema's `Issue`. */
interface SignalIssue {
  /** Path into the payload where the failure occurred. */
  readonly path?: ReadonlyArray<string | number>;
  /** Human-readable description. */
  readonly message: string;
}
/** Outcome of `engine.signal(...)`. Branch on `kind` to decide HTTP response. */
type SignalDeliveryResult = {
  kind: "delivered";
  cursorKey: string;
} | {
  kind: "buffered";
  cursorKey: string;
} | {
  kind: "duplicate";
} | {
  kind: "expired";
  cursorKey: string;
} | {
  kind: "invalid_payload";
  issues: ReadonlyArray<SignalIssue>;
};
/** Outcome of `engine.retry(...)`. Branch on `kind` to decide HTTP response. */
type RetryResult = {
  kind: "queued";
} | {
  kind: "missing";
} | {
  kind: "not_failed";
  status: RunStatus;
};
/** Filters for `engine.listRuns(...)`. All optional; absent fields don't constrain. */
interface ListRunsOpts {
  /** Match `runs.name`. */
  name?: string;
  /** Match any of these statuses. */
  status?: ReadonlyArray<RunStatus>;
  /** Match runs whose `tags` array contains this tag. */
  tag?: string;
  /** Only runs created on or after this instant. */
  since?: Date;
  /** Only runs created on or before this instant. */
  until?: Date;
  /** Max rows. Default 50; throws if greater than 500. */
  limit?: number;
  /** Keyset cursor from a prior page's `next`. */
  cursor?: {
    createdAt: Date;
    id: string;
  };
}
//#endregion
//#region src/engine/types.d.ts
/**
 * Extract a drizzle table's row shape via `$inferSelect`. Works for any
 * drizzle-orm version because we only require the structural property,
 * not a specific drizzle internal type.
 */
type Row<T> = T extends {
  $inferSelect: infer R;
} ? R : never;
/**
 * The five workflow tables. Each must expose `$inferSelect` (every drizzle
 * table does) so the engine can flow your row types through `engine.status()`
 * / `engine.listRuns()` end-to-end — no casts at the consumer site.
 *
 * **Extension model.** Adding columns to a table is supported and round-trips
 * through the engine: the storage layer's `db.select().from(tables.X)` runs
 * against your actual table object, so extra columns land in the returned
 * row and stay visible in `Row<T['X']>`. The engine internally types its
 * SQL against its own column set (the InternalTables alias), but it never
 * pretends your extra columns are absent — it just doesn't read them.
 *
 * What you can't change without `SCHEMA_MISMATCH`: the *names* of the
 * columns the engine reads (`id`, `status`, `cursor_key`, etc.).
 *
 * Pass `flowTables` from your generated `iterativeflow-schema.ts` into
 * `createEngine({ tables })` only when you customize names; the default
 * uses the engine's internal table objects.
 */
interface FlowTables {
  runs: {
    $inferSelect: object;
  };
  steps: {
    $inferSelect: object;
  };
  signals: {
    $inferSelect: object;
  };
  timers: {
    $inferSelect: object;
  };
  events: {
    $inferSelect: object;
  };
}
/**
 * The engine's own table shape — used as the generic default when consumers
 * don't pass `tables` to `createEngine`. Defined structurally over the
 * exported row types so the public type surface doesn't leak the internal
 * drizzle table objects.
 */
interface DefaultFlowTables {
  runs: {
    $inferSelect: RunRow;
  };
  steps: {
    $inferSelect: StepRow;
  };
  signals: {
    $inferSelect: SignalRow;
  };
  timers: {
    $inferSelect: TimerRow;
  };
  events: {
    $inferSelect: EventRow;
  };
}
/** Argument passed to a step body. */
interface StepArg<I = unknown> {
  /** Channel input from the previous builder step. `undefined` for `ctx.step(...)` invocations. */
  readonly input: I;
  /**
   * Cancellation/timeout signal for the step body. Propagates the configured
   * `StepOpts.timeoutMs` and `engine.cancel(runId)` to fetch / pg / undici
   * / abortable APIs.
   */
  readonly signal: AbortSignal;
  /** 1-indexed retry attempt for THIS step (1 = first call, 2 = first retry, ...). */
  readonly attempt: number;
}
/** Options for a single `ctx.step(...)` invocation. */
interface StepOpts {
  /**
   * Additional attempts after the first failure. Default `0` — a step runs
   * once and its failure is terminal. Opt in to retrying with `retries: N`
   * (total attempts = retries + 1). Attempts are counted when a step starts,
   * so a worker crash mid-step consumes one too. Steps re-run on crash
   * recovery (at-least-once), so keep side-effecting bodies idempotent.
   */
  retries?: number;
  /** Backoff curve for retries. */
  backoff?: BackoffPolicy;
  /** Base delay for the backoff curve (ms). */
  baseBackoffMs?: number;
  /** Maximum delay between attempts (ms). */
  capBackoffMs?: number;
  /** Decides whether an error is retryable. `"permanent"` skips remaining retries. */
  classify?: (err: Error) => "transient" | "permanent";
  /** Hard timeout for a single attempt (ms). Triggers `signal.abort()` and a retry. */
  timeoutMs?: number;
}
/** Options for a single `ctx.signal(...)` await. */
interface SignalOpts<T> {
  /** Standard Schema validator applied to the delivered payload. */
  schema?: StandardSchemaV1<unknown, T>;
  /** Suspend the run with `SIGNAL_TIMEOUT` after this duration without delivery. */
  timeout?: Duration;
}
/** Runtime context passed to every flow body. */
interface FlowContext {
  /** The current run's UUID. */
  readonly runId: string;
  /** 1-indexed run-level attempt counter (1 = first execution). */
  readonly attempt: number;
  /** Execute a step exactly once across replays. Result is memoized in storage. */
  step<T>(name: string, fn: (arg: StepArg) => Promise<T> | T, opts?: StepOpts): Promise<T>;
  /** Suspend the run until `duration` has elapsed. */
  sleep(duration: Duration): Promise<void>;
  /** Suspend the run until an external `engine.signal(runId, name, ...)` arrives. */
  signal<T = unknown>(name: string, opts?: SignalOpts<T>): Promise<T>;
  /** Start a child flow and await its terminal output. */
  invoke<I, O>(handle: FlowHandle<I, O>, input: I, opts?: InvokeOpts): Promise<O>;
  /** Structured logger scoped to the current `runId`. */
  log(message: string, payload?: Record<string, unknown>): void;
}
/** Options for `ctx.invoke(...)`. */
interface InvokeOpts {
  /** Tags propagated to the child run; not inherited automatically. */
  tags?: ReadonlyArray<string>;
  /** Idempotency key for the child run. Scoped under the child's (name, version). */
  idempotencyKey?: string;
}
/** Hand-written flow definition. Equivalent to `flow().build()` for the simple `(ctx, input) => out` case. */
interface DefineFlowOpts<I, O> {
  /** Flow name. */
  name: string;
  /** Schema version; defaults to `1`. Bump when you reshape the flow body. */
  version?: number;
  /** Standard Schema validator applied to the run input. */
  input?: StandardSchemaV1<unknown, I>;
  /** Flow body. Receives `FlowContext` and the validated input. */
  body: (ctx: FlowContext, input: I) => Promise<O> | O;
}
/** Specification for a cron task registered via `engine.defineCron(...)`. */
interface CronSpec {
  /** Cron task name; must not collide with engine-reserved names. */
  name: string;
  /** 5-field cron pattern (minute hour dom month dow). UTC unless `timezone` is set. */
  schedule: string;
  /** IANA timezone (e.g. "America/Los_Angeles"). Default UTC. */
  timezone?: string;
  /** Overlap policy: `skip` (default) prevents concurrent runs via advisory lock, `allow` runs in parallel. */
  overlap?: "skip" | "allow";
  /** Jitter (ms) applied to each scheduled fire to spread load. */
  jitterMs?: number;
  /** Catch up runs missed during downtime (ms). Default 0 — no backfill. */
  backfillPeriod?: number;
  /** Task body. Errors are re-thrown so graphile-worker retries. */
  run: () => Promise<unknown> | unknown;
}
/** Options for `handle.start(...)`. */
interface StartOpts {
  /** Idempotency key scoped under `(flowName, flowVersion)`. Repeated starts return the original run. */
  idempotencyKey?: string;
  /** Graphile-worker priority (-32768..32767, lower = sooner). */
  priority?: number;
  /** Delay the first run by this duration. */
  delay?: Duration;
  /** Free-form tags for filtering via `engine.listRuns({ tag })`. */
  tags?: ReadonlyArray<string>;
}
/**
 * Wait condition for {@link FlowHandle.wait}. Either a step name (first
 * occurrence — cursor key matches the step name exactly) or a signal name
 * (first occurrence — cursor key is `signal:<name>`).
 */
type WaitUntil = {
  step: string;
} | {
  signal: string;
};
/** Handle returned by `engine.register(...)` — the typed entry point to a flow. */
interface FlowHandle<I, O> {
  /** Registered flow name. */
  readonly name: string;
  /** Registered flow version. */
  readonly version: number;
  /** Insert a row and enqueue. The worker (started by `engine.listen()`) consumes it. */
  start(input: I, opts?: StartOpts): Promise<{
    runId: string;
    status: RunStatus;
  }>;
  /** Resolved output if the run is `done`, else `undefined`. */
  output(runId: string): Promise<O | undefined>;
  /**
   * Block until the run reaches a terminal state (done/failed/canceled).
   * Subscribes via Postgres LISTEN with a row-poll fallback.
   */
  result(runId: string, opt?: {
    timeoutMs?: number;
  }): Promise<O>;
  /**
   * Block until a specific in-flow event occurs:
   * - `{ step: "fetch" }` — resolves when the *first occurrence* of `ctx.step("fetch")`
   *   finishes with status `ok` or `failed_terminal`.
   * - `{ signal: "approve" }` — resolves when the *first occurrence* of
   *   `ctx.signal("approve")` is delivered (or buffered for a future arm).
   *
   * Backed by `LISTEN flow_progress`. Rejects on `timeoutMs`. Does NOT reject
   * automatically on terminal — callers who want either-or should compose with
   * `handle.result()` via `Promise.race`.
   */
  wait(runId: string, opts: {
    until: WaitUntil;
    timeoutMs?: number;
  }): Promise<void>;
}
/** Structured logger contract. Bring your own (pino, winston, console, ...). */
interface Logger {
  /** Verbose / trace events. */
  debug(message: string, payload?: Record<string, unknown>): void;
  /** Informational events. */
  info(message: string, payload?: Record<string, unknown>): void;
  /** Recoverable degradations. */
  warn(message: string, payload?: Record<string, unknown>): void;
  /** Errors. First argument is the `Error`, payload is structured context. */
  error(err: Error, payload?: Record<string, unknown>): void;
}
/** Why a run suspended — reported via `MetricsRecorder.runSuspended` and the `suspended` event payload. */
type SuspendReason = "sleep" | "awaiting_signal" | "step_retry";
/**
 * Optional engine telemetry. Every method is optional; the engine wraps each
 * call defensively so a throwing recorder cannot crash a run.
 */
interface MetricsRecorder {
  /** Fired once when a fresh run row is inserted. */
  runStarted?(opt: {
    name: string;
    version: number;
  }): void;
  /** Fired when a run reaches `done`. `durationMs` is wall-clock from claim to terminal. */
  runCompleted?(opt: {
    name: string;
    version: number;
    durationMs: number;
  }): void;
  /** Fired when a run reaches `failed`. `code` is the persisted `FlowError.code`. */
  runFailed?(opt: {
    name: string;
    version: number;
    code: string;
  }): void;
  /** Fired on each `FlowSuspend` thrown by the body (sleep, await_signal, step_retry). */
  runSuspended?(opt: {
    name: string;
    version: number;
    reason: SuspendReason;
  }): void;
  /** Fired after every step attempt (ok, retry, or terminal). */
  stepFinished?(opt: {
    name: string;
    version: number;
    step: string;
    status: "ok" | "failed_retry" | "failed_terminal";
    durationMs: number;
  }): void;
  /** Fired per `engine.signal(...)` call. `kind` is the {@link SignalDeliveryResult} variant. */
  signalDelivered?(opt: {
    signal: string;
    kind: SignalDeliveryResult["kind"];
  }): void;
  /** Fired per reconciler tick. */
  reconcilerSweep?(opt: {
    scanned: number;
    reEnqueued: number;
  }): void;
}
/** Snapshot returned by `engine.health()`. `ok` is `db && worker`. */
interface HealthReport {
  /** Composite: `db && worker`. */
  ok: boolean;
  /** Latest `SELECT 1` succeeded. */
  db: boolean;
  /** Graphile-worker is running. */
  worker: boolean;
  /** `true` while the engine is subscribed to `LISTEN flow_terminal`. */
  listen: boolean;
  /** When `engine.listen()` last succeeded. */
  startedAt?: Date;
}
/**
 * Full snapshot returned by `engine.status(runId)`. Generic over your
 * {@link FlowTables} so consumer rows (including custom columns added to
 * the generated schema) flow through with their drizzle-inferred types.
 */
interface RunDetail<T extends FlowTables = DefaultFlowTables> {
  /** Row from `workflow.runs` (or your customized runs table). */
  run: Row<T["runs"]>;
  /** Rows from `workflow.steps` for this run. */
  steps: Row<T["steps"]>[];
  /** Rows from `workflow.timers` for this run. */
  timers: Row<T["timers"]>[];
  /** Rows from `workflow.signals` for this run. */
  signals: Row<T["signals"]>[];
}
/**
 * One page returned by `engine.listRuns(...)`. Generic over your
 * {@link FlowTables} so the row type reflects your schema.
 */
interface ListRunsPage<T extends FlowTables = DefaultFlowTables> {
  /** Rows for this page (most recent first). */
  runs: Row<T["runs"]>[];
  /** Cursor for the next page, or undefined when this is the last. */
  next?: {
    createdAt: Date;
    id: string;
  };
}
//#endregion
//#region src/engine/scheduler.d.ts
/** The slice of the engine a drain/dispatch needs — just the run entrypoint. */
interface RunHandler {
  handleRun(runId: string): Promise<void>;
}
/** Inputs a {@link Dispatcher} needs to begin driving runs and crons. */
interface DispatcherStartOpts {
  /** The stateless claim → replay → run-to-suspend → persist cycle for one run. */
  handleRun: (runId: string) => Promise<void>;
  /** Internal (reconcile/retention) + user crons to fire on schedule. */
  crons: CronSpec[];
  /** Run a cron body within the engine's tracing wrapper. */
  runCron: (name: string, fn: () => Promise<void>) => Promise<void>;
  /** Flow identities this process registered — routes jobs to a matching worker. */
  flows: ReadonlyArray<{
    name: string;
    version: number;
  }>;
}
/**
 * Drives runs: pulls work and calls `handleRun`. A resident dispatcher owns a
 * poll loop; a serverless dispatcher no-ops `start` and lets the host invoke
 * `engine.handleRun` per request.
 */
interface Dispatcher {
  /** Begin dispatching. Resident impls start a worker; serverless impls no-op. */
  start(opts: DispatcherStartOpts): Promise<void>;
  /** Drain in-flight runs and stop dispatching. Idempotent. */
  stop(): Promise<void>;
  /** Whether the dispatcher is actively consuming — surfaced by `health()`. */
  running(): boolean;
}
//#endregion
//#region src/storage/db.d.ts
/**
 * Drizzle Postgres database accepted by the workflow engine. Loose generics
 * keep this compatible with both drizzle 0.x and 1.x — the engine only
 * touches its own `workflow.*` tables, so the consumer's schema/relations
 * shape doesn't matter to it.
 */
type WorkflowDb = PgDatabase<PgQueryResultHKT, any, any>;
//#endregion
//#region src/storage/drizzle/types.d.ts
/**
 * Transaction-scoped enqueue routed by flow identity. The runtime supplies the
 * active `tx` (or root db). `name`/`version` select the per-flow graphile task
 * identifier so only a worker that registered the flow can claim the job.
 */
type TxEnqueue = (tx: WorkflowDb, job: {
  runId: string;
  name: string;
  version: number;
}, opts?: EnqueueOpts) => Promise<void>;
//#endregion
export { EventRow as A, StepRow as B, SuspendReason as C, SignalDeliveryResult as D, RetryResult as E, RUN_STATUSES as F, BackoffPolicy as G, TimerRow as H, RunRow as I, StandardSchemaV1 as K, RunStatus as L, FLOW_ERROR_CODES as M, FlowError as N, SignalIssue as O, FlowErrorCode as P, STEP_STATUSES as R, StepOpts as S, ListRunsOpts as T, Duration as U, StepStatus as V, DurationString as W, Row as _, RunHandler as a, StartOpts as b, DefineFlowOpts as c, FlowTables as d, HealthReport as f, MetricsRecorder as g, Logger as h, DispatcherStartOpts as i, EventType as j, EVENT_TYPES as k, FlowContext as l, ListRunsPage as m, WorkflowDb as n, CronSpec as o, InvokeOpts as p, Dispatcher as r, DefaultFlowTables as s, TxEnqueue as t, FlowHandle as u, RunDetail as v, WaitUntil as w, StepArg as x, SignalOpts as y, SignalRow as z };
//# sourceMappingURL=index-B6x2P-pR.d.ts.map