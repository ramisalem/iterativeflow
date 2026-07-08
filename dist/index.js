import { t as locateShippedAsset } from "./asset-locate-DnP8lLaE.js";
import { a as flowTables, i as STEP_STATUSES, n as FLOW_ERROR_CODES, r as RUN_STATUSES, t as EVENT_TYPES } from "./schema-CmMfRtHP.js";
import { t as ts } from "./sql-params-Brd29uY_.js";
import { i as rowsOf, n as TERMINAL, r as noopEnqueue, t as RESUMABLE } from "./types-BVAd7zM6.js";
import { readFileSync } from "node:fs";
import { dirname } from "node:path";
import { fileURLToPath } from "node:url";
import { and, asc, desc, eq, gte, inArray, lt, lte, or, sql } from "drizzle-orm";
import { getTableConfig } from "drizzle-orm/pg-core";
import { parseCronItems, run } from "graphile-worker";
import { SpanStatusCode, trace } from "@opentelemetry/api";

//#region src/util/errors.ts
/** Construct a plain {@link FlowError} for storage/event payloads. */
const flowError = (code, message) => ({
	code,
	message
});
/**
* Thrown from inside a step or directly from a flow body. Set `nonRetryable`
* to bypass retries when the failure is permanent (e.g. validation error).
*/
var FlowRuntimeError = class extends Error {
	/** Stable error code carried over into the persisted {@link FlowError}. */
	code;
	/** When `true`, retries are skipped and the step / run is marked terminal. */
	nonRetryable;
	/** @param opt - `code` is required; `nonRetryable` defaults to `false`. */
	constructor(opt) {
		super(opt.message, opt.cause === void 0 ? void 0 : { cause: opt.cause });
		this.name = "FlowRuntimeError";
		this.code = opt.code;
		this.nonRetryable = opt.nonRetryable ?? false;
	}
};
/**
* Coerce any thrown value into an `Error`, wrapping non-Error throws.
*
* @internal
*/
const asError = (err) => err instanceof Error ? err : new Error(String(err));
/** Normalize any thrown value into a {@link FlowError} suitable for persisting. */
const toFlowError = (err) => {
	if (err instanceof FlowRuntimeError) return {
		code: err.code,
		message: err.message,
		stack: err.stack
	};
	if (err instanceof Error) return {
		code: err.code ?? err.name ?? "UNKNOWN",
		message: err.message,
		stack: err.stack
	};
	return {
		code: "UNKNOWN",
		message: String(err)
	};
};

//#endregion
//#region src/adapters/graphile/cron.ts
const CRON_TASK_PREFIX = "cron:";
const wrapBody = (spec) => async () => {
	if (spec.jitterMs && spec.jitterMs > 0) await new Promise((r) => setTimeout(r, Math.floor(spec.jitterMs * Math.random())));
	await spec.run();
};
const hashCronName = (name) => {
	let h = 0;
	for (let i = 0; i < name.length; i++) {
		h = (h << 5) - h + name.charCodeAt(i);
		h |= 0;
	}
	return h;
};
/**
* Cron tick handler enforcing overlap policy. With `overlap: "allow"` it runs
* immediately; otherwise it holds a session advisory lock so a tick is skipped
* when a previous tick on any instance is still running. Jitter is applied
* inside the lock.
*
* @internal
*/
const buildCronHandler = (spec, logger, runCron, pool) => async () => {
	try {
		if (spec.overlap === "allow") {
			await runCron(spec.name, () => wrapBody(spec)());
			return;
		}
		const client = await pool.connect();
		try {
			const lockKey = hashCronName(spec.name);
			if (!(await client.query("SELECT pg_try_advisory_lock($1) AS ok", [lockKey])).rows[0]?.ok) {
				logger.debug("flow.cron.skipped_overlap", { cron: spec.name });
				return;
			}
			try {
				await runCron(spec.name, () => wrapBody(spec)());
			} finally {
				await client.query("SELECT pg_advisory_unlock($1)", [lockKey]).catch(() => void 0);
			}
		} finally {
			client.release();
		}
	} catch (err) {
		logger.error(asError(err), {
			event: "flow.cron.failed",
			cron: spec.name
		});
		throw err;
	}
};
/**
* Best-effort purge of `cron:*` jobs whose task no longer matches a registered
* cron — left behind when a cron is removed from code. graphile-worker stops
* scheduling the removed cron but already-enqueued jobs linger with no handler.
* Never throws: a reap failure must not block worker startup.
*
* @internal
*/
const reapOrphanedCronJobs = async (db, schema, crons, logger) => {
	const sch = sql.identifier(schema);
	const known = crons.map((c) => `${CRON_TASK_PREFIX}${c.name}`);
	const keepClause = known.length ? sql`AND task_identifier NOT IN (${sql.join(known.map((k) => sql`${k}`), sql`, `)})` : sql``;
	try {
		const count = rowsOf(await db.execute(sql`
        SELECT count(*)::int AS n FROM ${sch}.complete_jobs(
          ARRAY(
            SELECT id FROM ${sch}.jobs
            WHERE task_identifier LIKE ${`${CRON_TASK_PREFIX}%`}
              AND locked_at IS NULL
              ${keepClause}
          )
        )
      `))[0]?.n ?? 0;
		if (count > 0) logger.info("flow.cron.reaped", { count });
	} catch (err) {
		logger.error(asError(err), { event: "flow.cron.reap_failed" });
	}
};

//#endregion
//#region src/adapters/graphile/dispatcher.ts
/**
* Default {@link Dispatcher}: a resident graphile-worker that polls the queue
* and calls `handleRun`. The engine's `listen()`/`stop()`/`health()` route
* through this seam instead of calling the worker directly.
*
* @internal
*/
const createGraphileDispatcher = (cfg) => {
	let worker = null;
	return {
		async start(opts) {
			worker = await startGraphileWorker({
				pool: cfg.pool,
				db: cfg.db,
				schema: cfg.schema,
				concurrency: cfg.concurrency,
				pollInterval: cfg.pollInterval,
				logger: cfg.logger,
				crons: opts.crons,
				flows: opts.flows,
				runCron: opts.runCron,
				runWorkflow: opts.handleRun
			});
		},
		async stop() {
			if (worker) {
				await worker.stop();
				worker = null;
			}
		},
		running: () => worker !== null
	};
};

//#endregion
//#region src/adapters/graphile/index.ts
/**
* graphile task identifier for a flow. Per-flow (not a shared `"flow:run"`) so
* graphile routes a run only to workers that registered that exact
* `name@version` — a worker physically cannot claim a flow it didn't register.
*
* @internal
*/
const flowTaskId = (name, version) => `flow:run:${name}@${version}`;
const createGraphileTxEnqueue = (workerSchema = "graphile_worker") => {
	const schema = sql.identifier(workerSchema);
	return async (tx, job, opts) => {
		const jobKey = `flow:${job.runId}`;
		const runAt = opts?.runAt ? ts(opts.runAt) : sql`NULL`;
		await tx.execute(sql`
      SELECT ${schema}.add_job(
        identifier => ${flowTaskId(job.name, job.version)},
        payload => ${sql`json_build_object('runId', ${job.runId}::text)`},
        run_at => ${runAt},
        priority => ${opts?.priority ?? null},
        job_key => ${jobKey},
        job_key_mode => ${"replace"}
      )
    `);
	};
};
const validateCron = (pattern) => {
	const fields = pattern.trim().split(/\s+/);
	if (fields.length !== 5) throw new Error(`Invalid cron pattern "${pattern}": expected 5 fields, got ${fields.length}`);
};
const startGraphileWorker = async (opt) => {
	for (const c of opt.crons) validateCron(c.schedule);
	const parsedCronItems = parseCronItems(opt.crons.map((c) => ({
		task: `${CRON_TASK_PREFIX}${c.name}`,
		match: buildMatchPattern(c.schedule),
		identifier: c.name,
		...c.backfillPeriod ? { options: { backfillPeriod: c.backfillPeriod } } : {}
	})));
	const cronTasks = Object.fromEntries(opt.crons.map((c) => [`${CRON_TASK_PREFIX}${c.name}`, buildCronHandler(c, opt.logger, opt.runCron, opt.pool)]));
	const flowTasks = Object.fromEntries(opt.flows.map(({ name, version }) => [flowTaskId(name, version), async (payload, helpers) => {
		const { runId } = payload;
		if (!runId) {
			helpers.logger.warn("flow task missing runId");
			return;
		}
		await opt.runWorkflow(runId);
	}]));
	const options = {
		pgPool: opt.pool,
		schema: opt.schema ?? "graphile_worker",
		concurrency: opt.concurrency ?? 5,
		pollInterval: opt.pollInterval ?? 1e3,
		noHandleSignals: true,
		parsedCronItems,
		taskList: {
			...flowTasks,
			...cronTasks
		}
	};
	const runner = await run(options);
	await reapOrphanedCronJobs(opt.db, options.schema ?? "graphile_worker", opt.crons, opt.logger);
	opt.logger.info("flow.worker.started", {
		schema: options.schema,
		concurrency: options.concurrency,
		flows: opt.flows.map(({ name, version }) => `${name}@${version}`),
		crons: opt.crons.map((c) => `${c.name}@${c.schedule}`)
	});
	return {
		runner,
		async stop() {
			await runner.stop();
		}
	};
};
const buildMatchPattern = (schedule) => schedule;

//#endregion
//#region src/storage/drizzle/claim.ts
const loadSnapshotIn = async (tx, tables, runId) => {
	const { steps, timers, signals } = tables;
	const [stepRows, timerRows, signalRows] = await Promise.all([
		tx.select().from(steps).where(eq(steps.runId, runId)),
		tx.select().from(timers).where(eq(timers.runId, runId)),
		tx.select().from(signals).where(eq(signals.runId, runId))
	]);
	return {
		steps: new Map(stepRows.map((s) => [s.cursorKey, s])),
		timers: new Map(timerRows.map((t) => [t.cursorKey, t])),
		signals: new Map(signalRows.map((h) => [h.cursorKey, h]))
	};
};
/**
* Atomic claim: lock the row, decide claim/missing/terminal/lost, transition
* to `running`, bump `attempts`, load the snapshot — all in one transaction.
*
* @internal
*/
const claimRun = ({ db, tables }) => async (runId) => db.transaction(async (tx) => {
	const { runs } = tables;
	const locked = await tx.select().from(runs).where(eq(runs.id, runId)).for("update").limit(1);
	if (locked.length === 0) return { kind: "missing" };
	const row = locked[0];
	if (TERMINAL.includes(row.status)) return {
		kind: "terminal",
		status: row.status
	};
	if (row.status === "running") return { kind: "lost" };
	const resumed = row.status !== "pending";
	if ((await tx.update(runs).set({
		status: "running",
		startedAt: sql`COALESCE(${runs.startedAt}, NOW())`,
		attempts: sql`${runs.attempts} + 1`
	}).where(and(eq(runs.id, runId), inArray(runs.status, [
		"pending",
		"sleeping",
		"awaiting_signal",
		"retrying"
	]))).returning({ id: runs.id })).length === 0) return { kind: "lost" };
	const snapshot = await loadSnapshotIn(tx, tables, runId);
	return {
		kind: "claimed",
		claim: {
			run: {
				...row,
				status: "running",
				attempts: row.attempts + 1
			},
			snapshot,
			resumed
		}
	};
});

//#endregion
//#region src/storage/drizzle/invoke-budget.ts
/**
* Compute `{depth, childCount}` for a run in one round-trip via a recursive
* CTE. Used by `ctx.invoke` to enforce `maxInvokeDepth` /
* `maxChildrenPerRun`.
*
* @internal
*/
const invokeBudget = ({ db, tables }) => async (runId) => {
	const { runs } = tables;
	const row = rowsOf(await db.execute(sql`
        WITH RECURSIVE chain AS (
          SELECT id, parent_run_id, 1 AS depth FROM ${runs} WHERE id = ${runId}::uuid
          UNION ALL
          SELECT r.id, r.parent_run_id, c.depth + 1
          FROM ${runs} r JOIN chain c ON r.id = c.parent_run_id
        )
        SELECT
          COALESCE(MAX(depth), 1)::int AS depth,
          (SELECT COUNT(*)::int FROM ${runs} WHERE parent_run_id = ${runId}::uuid) AS child_count
        FROM chain
      `))[0];
	return {
		depth: row?.depth ?? 1,
		childCount: row?.child_count ?? 0
	};
};

//#endregion
//#region src/storage/drizzle/notify.ts
/**
* Fire `pg_notify('flow_terminal', runId)` so subscribed engines wake their
* `handle.result(runId)` waiters. If the run has a parent, also re-enqueue
* the parent (it may be sleeping in `ctx.invoke`).
*
* @internal
*/
const notifyTerminal = ({ db, tables, enqueue }) => async (runId) => {
	const { runs } = tables;
	const row = await db.select({ parentRunId: runs.parentRunId }).from(runs).where(eq(runs.id, runId)).limit(1);
	if (row[0]?.parentRunId) await enqueue(db, row[0].parentRunId);
	await db.execute(sql`SELECT pg_notify('flow_terminal', ${runId})`);
};

//#endregion
//#region src/storage/drizzle/ops.ts
/**
* Build the row-level CRUD ops over `{ db, tables, enqueue }`. Same body
* works for the root connection (no transaction active) and for a
* tx-scoped `WorkflowDb` (via `Storage.transaction`).
*
* @internal
*/
const buildOps = ({ db, tables, enqueue }) => {
	const { runs, steps, timers, signals, events } = tables;
	return {
		ops: {
			async createRun(opt) {
				const values = {
					name: opt.name,
					version: opt.version,
					input: opt.input,
					idempotencyKey: opt.idempotencyKey ?? null,
					tags: opt.tags ? [...opt.tags] : null,
					parentRunId: opt.parentRunId ?? null,
					parentCursorKey: opt.parentCursorKey ?? null,
					status: "pending"
				};
				if (!opt.idempotencyKey) {
					const inserted$1 = await db.insert(runs).values(values).returning({
						id: runs.id,
						status: runs.status
					});
					return {
						runId: inserted$1[0].id,
						status: inserted$1[0].status,
						created: true
					};
				}
				const inserted = await db.insert(runs).values(values).onConflictDoNothing({
					target: [
						runs.name,
						runs.version,
						runs.idempotencyKey
					],
					where: sql`${runs.idempotencyKey} IS NOT NULL`
				}).returning({
					id: runs.id,
					status: runs.status
				});
				if (inserted.length > 0) return {
					runId: inserted[0].id,
					status: inserted[0].status,
					created: true
				};
				const existing = await db.select({
					id: runs.id,
					status: runs.status
				}).from(runs).where(and(eq(runs.name, opt.name), eq(runs.version, opt.version), eq(runs.idempotencyKey, opt.idempotencyKey))).limit(1);
				if (existing.length === 0) throw new Error("createRun: conflict but row not found");
				return {
					runId: existing[0].id,
					status: existing[0].status,
					created: false
				};
			},
			async loadRun(runId) {
				return (await db.select().from(runs).where(eq(runs.id, runId)).limit(1))[0];
			},
			async loadSnapshot(runId) {
				const [stepRows, timerRows, signalRows] = await Promise.all([
					db.select().from(steps).where(eq(steps.runId, runId)),
					db.select().from(timers).where(eq(timers.runId, runId)),
					db.select().from(signals).where(eq(signals.runId, runId))
				]);
				return {
					steps: new Map(stepRows.map((s) => [s.cursorKey, s])),
					timers: new Map(timerRows.map((t) => [t.cursorKey, t])),
					signals: new Map(signalRows.map((h) => [h.cursorKey, h]))
				};
			},
			async markRunning(runId) {
				await db.update(runs).set({
					status: "running",
					startedAt: sql`COALESCE(${runs.startedAt}, NOW())`,
					attempts: sql`${runs.attempts} + 1`
				}).where(eq(runs.id, runId));
			},
			async markSleeping(runId) {
				await db.update(runs).set({ status: "sleeping" }).where(eq(runs.id, runId));
			},
			async markAwaitingSignal(runId) {
				await db.update(runs).set({ status: "awaiting_signal" }).where(eq(runs.id, runId));
			},
			async markRetrying(runId) {
				await db.update(runs).set({ status: "retrying" }).where(eq(runs.id, runId));
			},
			async markCompleted(runId, output) {
				await db.update(runs).set({
					status: "done",
					output,
					completedAt: /* @__PURE__ */ new Date()
				}).where(and(eq(runs.id, runId), sql`${runs.status} != 'canceled'`));
			},
			async markFailed(runId, error) {
				await db.update(runs).set({
					status: "failed",
					error,
					completedAt: /* @__PURE__ */ new Date()
				}).where(and(eq(runs.id, runId), sql`${runs.status} != 'canceled'`));
			},
			async markCanceled(runId, reason) {
				await db.update(runs).set({
					status: "canceled",
					error: reason ? {
						code: "RUN_CANCELED",
						message: reason
					} : null,
					completedAt: /* @__PURE__ */ new Date()
				}).where(eq(runs.id, runId));
			},
			async loadStep(runId, cursorKey) {
				return (await db.select().from(steps).where(and(eq(steps.runId, runId), eq(steps.cursorKey, cursorKey))).limit(1))[0];
			},
			async startStep(runId, cursorKey, attempts) {
				const startedAt = /* @__PURE__ */ new Date();
				const insertRow = {
					runId,
					cursorKey,
					status: "running",
					result: null,
					error: null,
					attempts,
					startedAt,
					completedAt: null
				};
				await db.insert(steps).values(insertRow).onConflictDoUpdate({
					target: [steps.runId, steps.cursorKey],
					set: {
						status: "running",
						attempts,
						startedAt,
						completedAt: null
					}
				});
			},
			async finishStep(opt) {
				const [row] = await db.update(steps).set({
					status: opt.status,
					result: opt.result === void 0 ? null : opt.result,
					error: opt.error ?? null,
					attempts: opt.attempts,
					completedAt: /* @__PURE__ */ new Date()
				}).where(and(eq(steps.runId, opt.runId), eq(steps.cursorKey, opt.cursorKey))).returning();
				if (opt.status === "ok" || opt.status === "failed_terminal") await db.execute(sql`SELECT pg_notify('flow_progress', ${`step:${opt.runId}:${opt.cursorKey}`})`);
				return row;
			},
			async loadTimer(runId, cursorKey) {
				return (await db.select().from(timers).where(and(eq(timers.runId, runId), eq(timers.cursorKey, cursorKey))).limit(1))[0];
			},
			async createTimer(runId, cursorKey, fireAt) {
				await db.insert(timers).values({
					runId,
					cursorKey,
					fireAt
				}).onConflictDoNothing({ target: [timers.runId, timers.cursorKey] });
			},
			async fireTimer(runId, cursorKey) {
				const [row] = await db.update(timers).set({ firedAt: /* @__PURE__ */ new Date() }).where(and(eq(timers.runId, runId), eq(timers.cursorKey, cursorKey))).returning();
				return row;
			},
			async loadSignal(runId, cursorKey) {
				return (await db.select().from(signals).where(and(eq(signals.runId, runId), eq(signals.cursorKey, cursorKey))).limit(1))[0];
			},
			async preDeliverSignal(runId, cursorKey, payload) {
				return (await db.insert(signals).values({
					runId,
					cursorKey,
					delivered: true,
					deliveredAt: /* @__PURE__ */ new Date(),
					payload: payload === void 0 ? null : payload
				}).onConflictDoNothing({ target: [signals.runId, signals.cursorKey] }).returning({ runId: signals.runId })).length > 0;
			},
			async recordEvent(opt) {
				await db.insert(events).values({
					runId: opt.runId,
					type: opt.type,
					cursorKey: opt.cursorKey ?? null,
					payload: opt.payload === void 0 ? null : opt.payload
				});
			}
		},
		lockRun: async (runId) => {
			return (await db.select().from(runs).where(eq(runs.id, runId)).for("update").limit(1))[0];
		},
		enqueue: async (runId, opts) => {
			await enqueue(db, runId, opts);
		}
	};
};

//#endregion
//#region src/storage/drizzle/prune.ts
/** @internal */
const pruneEvents = ({ db, tables }) => async ({ olderThan, batchSize = 1e3 }) => {
	const { events } = tables;
	const candidates = await db.select({ id: events.id }).from(events).where(lte(events.at, olderThan)).limit(batchSize);
	if (candidates.length === 0) return 0;
	const ids = candidates.map((r) => r.id);
	return (await db.delete(events).where(inArray(events.id, ids)).returning({ id: events.id })).length;
};
/** @internal */
const pruneRuns = ({ db, tables }) => async ({ olderThan, status = [
	"done",
	"failed",
	"canceled"
], batchSize = 1e3 }) => {
	const { runs } = tables;
	const candidates = await db.select({ id: runs.id }).from(runs).where(and(lte(runs.updatedAt, olderThan), inArray(runs.status, [...status]))).limit(batchSize);
	if (candidates.length === 0) return 0;
	const ids = candidates.map((r) => r.id);
	return (await db.delete(runs).where(inArray(runs.id, ids)).returning({ id: runs.id })).length;
};

//#endregion
//#region src/storage/drizzle/queries.ts
/** @internal */
const loadRunDetail = ({ db, tables }) => async (runId) => {
	const { runs, steps, timers, signals } = tables;
	const detail = await Promise.all([
		db.select().from(runs).where(eq(runs.id, runId)).limit(1),
		db.select().from(steps).where(eq(steps.runId, runId)),
		db.select().from(timers).where(eq(timers.runId, runId)),
		db.select().from(signals).where(eq(signals.runId, runId))
	]);
	const run$1 = detail[0][0];
	if (!run$1) return void 0;
	return {
		run: run$1,
		steps: detail[1],
		timers: detail[2],
		signals: detail[3]
	};
};
/** @internal */
const loadOutput = ({ db, tables }) => async (runId) => {
	const { runs } = tables;
	const row = await db.select({
		output: runs.output,
		status: runs.status
	}).from(runs).where(eq(runs.id, runId)).limit(1);
	if (row.length === 0 || row[0].status !== "done") return void 0;
	return row[0].output;
};
/** @internal */
const listRuns = ({ db, tables }) => async (query) => {
	const { runs } = tables;
	const conds = [];
	if (query.name) conds.push(eq(runs.name, query.name));
	if (query.status?.length) conds.push(inArray(runs.status, [...query.status]));
	if (query.tag) conds.push(sql`${runs.tags} && ARRAY[${query.tag}]::text[]`);
	if (query.since) conds.push(gte(runs.createdAt, query.since));
	if (query.until) conds.push(lte(runs.createdAt, query.until));
	if (query.cursor) conds.push(sql`(${runs.createdAt}, ${runs.id}) < (${ts(query.cursor.createdAt)}, ${query.cursor.id}::uuid)`);
	const limit = query.limit ?? 50;
	if (limit > 500) throw new Error(`listRuns: limit ${limit} exceeds the maximum of 500`);
	const rows = await db.select().from(runs).where(conds.length ? and(...conds) : void 0).orderBy(desc(runs.createdAt), desc(runs.id)).limit(limit + 1);
	const page = rows.slice(0, limit);
	return {
		runs: page,
		next: rows.length > limit ? {
			createdAt: page[page.length - 1].createdAt,
			id: page[page.length - 1].id
		} : void 0
	};
};
/** @internal */
const findChildRun = ({ db, tables }) => async (parentRunId, parentCursorKey) => {
	const { runs } = tables;
	return (await db.select().from(runs).where(and(eq(runs.parentRunId, parentRunId), eq(runs.parentCursorKey, parentCursorKey))).limit(1))[0];
};
/** @internal */
const listChildren = ({ db, tables }) => (parentRunId) => {
	const { runs } = tables;
	return db.select().from(runs).where(eq(runs.parentRunId, parentRunId));
};

//#endregion
//#region src/storage/drizzle/reconcile.ts
/**
* Re-enqueue runs whose status looks stuck: `pending`/`sleeping`/`retrying`
* past their fire/expiry, `awaiting_signal` with a delivered or expired
* signal, or `running` past the stuck threshold. Locks each candidate,
* re-checks its status, then re-enqueues via the worker's tx-enqueue.
*
* A stuck `running` run is first reset to `retrying`: it was left `running` by
* a crashed worker, and `claimRun` rejects `running` as "lost", so without the
* reset the re-enqueued job could never re-claim it.
*
* Date params are bound through drizzle's column encoders (via `lt`) so
* postgres-js, neon-serverless, and node-postgres all encode them
* consistently. The EXISTS subqueries stay raw — they only reference
* server-side `NOW()` and column refs, no JS-side values to encode.
*
* @internal
*/
const reenqueueOrphans = ({ db, tables, enqueue, logger }) => async ({ olderThan, runningStuckOlderThan, batchSize = 100 }) => {
	const { runs, timers, signals } = tables;
	const timerDue = sql`EXISTS (
      SELECT 1 FROM ${timers} t
      WHERE t.run_id = ${runs.id}
        AND t.fired_at IS NULL
        AND t.fire_at <= NOW()
    )`;
	const signalResolved = sql`EXISTS (
      SELECT 1 FROM ${signals} s
      WHERE s.run_id = ${runs.id}
        AND (s.delivered = true OR (s.expires_at IS NOT NULL AND s.expires_at <= NOW()))
    )`;
	const stale = await db.select({ runId: runs.id }).from(runs).where(or(and(lt(runs.updatedAt, olderThan), or(eq(runs.status, "pending"), and(inArray(runs.status, ["sleeping", "retrying"]), timerDue), and(eq(runs.status, "awaiting_signal"), signalResolved))), and(eq(runs.status, "running"), lt(runs.updatedAt, runningStuckOlderThan)))).orderBy(asc(runs.updatedAt), asc(runs.id)).limit(batchSize);
	if (stale.length === 0) return 0;
	let reEnqueued = 0;
	for (const { runId } of stale) try {
		await db.transaction(async (tx) => {
			await tx.select({ id: runs.id }).from(runs).where(eq(runs.id, runId)).for("update").limit(1);
			const cur = await tx.select({
				status: runs.status,
				updatedAt: runs.updatedAt
			}).from(runs).where(eq(runs.id, runId)).limit(1);
			if (!cur[0]) return;
			const { status, updatedAt } = cur[0];
			if (!RESUMABLE.includes(status)) return;
			if (status === "running" && updatedAt >= runningStuckOlderThan) return;
			if (status === "running") await tx.update(runs).set({ status: "retrying" }).where(eq(runs.id, runId));
			await enqueue(tx, runId);
		});
		reEnqueued += 1;
	} catch (err) {
		logger.error(err instanceof Error ? err : new Error(String(err)), {
			event: "flow.reenqueue_failed",
			runId
		});
	}
	logger.info("flow.reenqueueOrphans", {
		scanned: stale.length,
		reEnqueued
	});
	return reEnqueued;
};

//#endregion
//#region src/storage/drizzle/retry.ts
/**
* Atomic retry of a failed run: lock the row, verify status, delete the
* `failed_terminal` step row(s) so the failing step re-executes, reset
* the run to `pending` with `attempts=0`, record a `resumed` event, and
* enqueue. Ok step results stay memoized — this is replay, not restart.
*
* @internal
*/
const retryRun = ({ db, tables, enqueue }) => async (runId) => db.transaction(async (tx) => {
	const { runs, steps, events } = tables;
	const locked = await tx.select({
		id: runs.id,
		status: runs.status
	}).from(runs).where(eq(runs.id, runId)).for("update").limit(1);
	if (locked.length === 0) return { kind: "missing" };
	const row = locked[0];
	if (row.status !== "failed") return {
		kind: "not_failed",
		status: row.status
	};
	await tx.delete(steps).where(and(eq(steps.runId, runId), eq(steps.status, "failed_terminal")));
	await tx.update(runs).set({
		status: "pending",
		error: null,
		attempts: 0,
		completedAt: null
	}).where(eq(runs.id, runId));
	await tx.insert(events).values({
		runId,
		type: "resumed"
	});
	await enqueue(tx, runId);
	return { kind: "queued" };
});

//#endregion
//#region src/storage/drizzle/schema-version.ts
/**
* Probe `information_schema.tables` for every consumer-supplied table at its
* configured `(schema, name)`. Returns `2` when all are present, `0` if any
* are missing.
*
* @internal
*/
const getSchemaVersion = ({ db, tables }) => async () => {
	const probes = [
		tables.runs,
		tables.steps,
		tables.signals,
		tables.timers,
		tables.events
	];
	for (const tbl of probes) {
		const cfg = getTableConfig(tbl);
		if (!rowsOf(await db.execute(sql`
          SELECT EXISTS(
            SELECT 1 FROM information_schema.tables
            WHERE table_schema = ${cfg.schema ?? "public"}
              AND table_name = ${cfg.name}
          ) AS present
        `))[0]?.present) return 0;
	}
	return 2;
};

//#endregion
//#region src/storage/drizzle/signals.ts
const lockRunIn = async (tx, tables, runId) => {
	const { runs } = tables;
	await tx.select({ id: runs.id }).from(runs).where(eq(runs.id, runId)).for("update").limit(1);
};
/**
* Deliver a signal by name. Resolves an armed waiter (`delivered`), buffers
* for a future arm (`buffered`), or returns `expired` / `duplicate`.
*
* @internal
*/
const deliverSignal = ({ db, tables, enqueue }) => async (runId, signalName, payload) => {
	const canonicalKey = `signal:${signalName}`;
	const { signals, events } = tables;
	return db.transaction(async (tx) => {
		await lockRunIn(tx, tables, runId);
		const armed = await tx.select({
			cursorKey: signals.cursorKey,
			expiresAt: signals.expiresAt
		}).from(signals).where(and(eq(signals.runId, runId), eq(signals.delivered, false), sql`(${signals.cursorKey} = ${canonicalKey} OR ${signals.cursorKey} LIKE ${`${canonicalKey}:%`})`, sql`(${signals.expiresAt} IS NULL OR ${signals.expiresAt} > NOW())`)).limit(1);
		if (armed.length > 0) {
			const targetKey = armed[0].cursorKey;
			if ((await tx.update(signals).set({
				delivered: true,
				deliveredAt: /* @__PURE__ */ new Date(),
				payload: payload === void 0 ? null : payload
			}).where(and(eq(signals.runId, runId), eq(signals.cursorKey, targetKey), eq(signals.delivered, false))).returning({ runId: signals.runId })).length === 0) return { kind: "duplicate" };
			await tx.insert(events).values({
				runId,
				type: "signal_delivered",
				cursorKey: targetKey,
				payload: { cursorKey: targetKey }
			});
			await enqueue(tx, runId);
			await tx.execute(sql`SELECT pg_notify('flow_progress', ${`signal:${runId}:${targetKey}`})`);
			return {
				kind: "delivered",
				cursorKey: targetKey
			};
		}
		const expired = await tx.select({ cursorKey: signals.cursorKey }).from(signals).where(and(eq(signals.runId, runId), eq(signals.delivered, false), sql`(${signals.cursorKey} = ${canonicalKey} OR ${signals.cursorKey} LIKE ${`${canonicalKey}:%`})`, sql`${signals.expiresAt} IS NOT NULL AND ${signals.expiresAt} <= NOW()`)).limit(1);
		if (expired.length > 0) return {
			kind: "expired",
			cursorKey: expired[0].cursorKey
		};
		if ((await tx.insert(signals).values({
			runId,
			cursorKey: canonicalKey,
			delivered: true,
			deliveredAt: /* @__PURE__ */ new Date(),
			payload: payload === void 0 ? null : payload
		}).onConflictDoNothing({ target: [signals.runId, signals.cursorKey] }).returning({ runId: signals.runId })).length === 0) return { kind: "duplicate" };
		await tx.insert(events).values({
			runId,
			type: "signal_delivered",
			cursorKey: canonicalKey,
			payload: {
				cursorKey: canonicalKey,
				buffered: true
			}
		});
		await tx.execute(sql`SELECT pg_notify('flow_progress', ${`signal:${runId}:${canonicalKey}`})`);
		return {
			kind: "buffered",
			cursorKey: canonicalKey
		};
	});
};
/**
* From inside a flow body: consume a buffered signal at `cursorKey`, or arm
* an empty row so a later `deliverSignal` can find and resolve it.
*
* @internal
*/
const armOrConsumeSignal = ({ db, tables }) => async (runId, cursorKey, expiresAt) => db.transaction(async (tx) => {
	await lockRunIn(tx, tables, runId);
	const { signals, events } = tables;
	const existing = await tx.select().from(signals).where(and(eq(signals.runId, runId), eq(signals.cursorKey, cursorKey))).limit(1);
	if (existing[0]?.delivered) return {
		kind: "consumed",
		payload: existing[0].payload,
		row: existing[0]
	};
	if (!existing[0]) {
		await tx.insert(signals).values({
			runId,
			cursorKey,
			expiresAt: expiresAt ?? null,
			delivered: false
		}).onConflictDoNothing({ target: [signals.runId, signals.cursorKey] });
		await tx.insert(events).values({
			runId,
			type: "signal_armed",
			cursorKey,
			payload: { expiresAt: expiresAt ?? null }
		});
	}
	return { kind: "armed" };
});

//#endregion
//#region src/storage/drizzle/index.ts
/**
* Compose the Drizzle-backed {@link Storage}. `transaction(fn)` rebuilds ops
* over the inner `tx` so writes inside the closure commit atomically.
*/
const createDrizzleStorage = (opt) => {
	const { db, enqueue, logger } = opt;
	const tables = opt.tables ?? flowTables;
	const enqueueRun = async (tx, runId, opts) => {
		const [r] = await tx.select({
			name: tables.runs.name,
			version: tables.runs.version
		}).from(tables.runs).where(eq(tables.runs.id, runId)).limit(1);
		if (!r) throw new Error(`enqueue: run ${runId} not found`);
		await enqueue(tx, {
			runId,
			name: r.name,
			version: r.version
		}, opts);
	};
	const deps = {
		db,
		tables,
		enqueue: enqueueRun,
		logger
	};
	return {
		...buildOps({
			db,
			tables,
			enqueue: enqueueRun
		}).ops,
		async transaction(fn) {
			return db.transaction(async (tx) => {
				const inner = buildOps({
					db: tx,
					tables,
					enqueue: enqueueRun
				});
				return fn({
					...inner.ops,
					lockRun: inner.lockRun,
					enqueue: inner.enqueue
				});
			});
		},
		claimRun: claimRun(deps),
		deliverSignal: deliverSignal(deps),
		armOrConsumeSignal: armOrConsumeSignal(deps),
		loadRunDetail: loadRunDetail(deps),
		loadOutput: loadOutput(deps),
		listRuns: listRuns(deps),
		findChildRun: findChildRun(deps),
		listChildren: listChildren(deps),
		invokeBudget: invokeBudget(deps),
		getSchemaVersion: getSchemaVersion(deps),
		notifyTerminal: notifyTerminal(deps),
		reenqueueOrphans: reenqueueOrphans(deps),
		pruneEvents: pruneEvents(deps),
		pruneRuns: pruneRuns(deps),
		retryRun: retryRun(deps)
	};
};

//#endregion
//#region src/util/duration.ts
const UNITS = {
	ms: 1,
	s: 1e3,
	sec: 1e3,
	secs: 1e3,
	second: 1e3,
	seconds: 1e3,
	m: 6e4,
	min: 6e4,
	mins: 6e4,
	minute: 6e4,
	minutes: 6e4,
	h: 36e5,
	hr: 36e5,
	hrs: 36e5,
	hour: 36e5,
	hours: 36e5,
	d: 864e5,
	day: 864e5,
	days: 864e5,
	w: 6048e5,
	wk: 6048e5,
	wks: 6048e5,
	week: 6048e5,
	weeks: 6048e5,
	y: 315576e5,
	yr: 315576e5,
	yrs: 315576e5,
	year: 315576e5,
	years: 315576e5
};
const DURATION_RE = new RegExp(`^(-?\\d+(?:\\.\\d+)?)\\s*(${Object.keys(UNITS).sort((a, b) => b.length - a.length).join("|")})$`, "i");
const parseDurationString = (s) => {
	const m = DURATION_RE.exec(s.trim());
	if (!m) throw new Error(`Invalid duration: ${s}`);
	return Math.round(Number(m[1]) * UNITS[m[2].toLowerCase()]);
};
const toMs = (duration) => {
	if (duration instanceof Date) return Math.max(0, duration.getTime() - Date.now());
	const ms = typeof duration === "number" ? duration : parseDurationString(duration);
	if (ms < 0) throw new Error(`Duration must be non-negative, got ${ms}ms`);
	return ms;
};
const toFireAt = (duration) => {
	if (duration instanceof Date) return duration;
	return new Date(Date.now() + toMs(duration));
};

//#endregion
//#region src/util/safe-logger.ts
const stderrOnce = (msg, err) => {
	try {
		console.error(`[iterativeflow] ${msg}:`, err instanceof Error ? `${err.name}: ${err.message}` : String(err));
	} catch {}
};
/** @internal */
const wrapLogger = (logger) => {
	const failed = /* @__PURE__ */ new Set();
	const guard = (method) => {
		const bound = logger[method].bind(logger);
		return ((...args) => {
			try {
				bound(...args);
			} catch (err) {
				if (!failed.has(method)) {
					failed.add(method);
					stderrOnce(`logger.${method} threw — further logger.${method} calls suppressed`, err);
				}
			}
		});
	};
	return {
		debug: guard("debug"),
		info: guard("info"),
		warn: guard("warn"),
		error: guard("error")
	};
};

//#endregion
//#region src/util/safe-metrics.ts
/** @internal */
const wrapMetrics = (metrics, logger) => {
	const failed = /* @__PURE__ */ new Set();
	const out = {};
	for (const key of Object.keys(metrics)) {
		const orig = metrics[key];
		if (typeof orig !== "function") continue;
		const bound = orig.bind(metrics);
		out[key] = (payload) => {
			try {
				bound(payload);
			} catch (err) {
				if (!failed.has(key)) {
					failed.add(key);
					logger.warn("flow.metrics.threw", {
						method: key,
						message: err instanceof Error ? err.message : String(err)
					});
				}
			}
		};
	}
	return out;
};

//#endregion
//#region src/util/tracing.ts
const tracer = trace.getTracer("iterativeflow");
const withTaskSpan = (kind, id, fn) => tracer.startActiveSpan(`flow.${kind}.${id}`, async (span) => {
	span.setAttribute("messaging.system", "graphile-worker");
	span.setAttribute("messaging.destination.name", id);
	span.setAttribute("flow.kind", kind);
	span.setAttribute("flow.id", id);
	try {
		await fn();
	} catch (err) {
		try {
			span.recordException(err);
			span.setStatus({
				code: SpanStatusCode.ERROR,
				message: err instanceof Error ? err.message : String(err)
			});
		} catch {}
		throw err;
	} finally {
		span.end();
	}
});

//#endregion
//#region src/engine/boot-validators.ts
/** @internal */
const validateLogger = (logger) => {
	for (const m of [
		"debug",
		"info",
		"warn",
		"error"
	]) if (typeof logger[m] !== "function") throw new Error(`logger.${m} must be a function`);
};
/** @internal */
const validateRetention = (retention) => {
	if (!retention) return;
	if (retention.runsOlderThan !== void 0) toMs(retention.runsOlderThan);
	if (retention.eventsOlderThan !== void 0) toMs(retention.eventsOlderThan);
};
/** @internal */
const warnIfPoolUndersized = (poolMax, concurrency, logger) => {
	if (typeof poolMax === "number" && concurrency > poolMax) logger.warn("flow.config.pool_too_small", {
		concurrency,
		poolMax
	});
};
/**
* Warn if the reconciler's `running` stuck threshold is smaller than the
* fallback step timeout. A live step running between those bounds is
* indistinguishable from a crashed process — the reconciler would
* resurrect it, producing two concurrent attempts of the same run.
*
* @internal
*/
const warnIfStuckShorterThanStepTimeout = (runningStuckMs, defaultStepTimeoutMs, logger) => {
	if (defaultStepTimeoutMs === void 0) return;
	if (runningStuckMs < defaultStepTimeoutMs) logger.warn("flow.config.stuck_shorter_than_step_timeout", {
		runningStuckMs,
		defaultStepTimeoutMs,
		hint: "raise reconciler.runningStuckMs >= limits.defaultStepTimeoutMs (plus headroom) so the reconciler doesn't resurrect a still-running step"
	});
};
/**
* Warn if no fallback step timeout is configured. A step body without a
* per-call `StepOpts.timeoutMs` AND no engine-wide
* `defaultStepTimeoutMs` can hang forever, pinning a graphile-worker
* slot — under load the pool drains and the engine wedges.
*
* @internal
*/
const warnIfUnboundedStepTimeout = (defaultStepTimeoutMs, logger) => {
	if (defaultStepTimeoutMs !== void 0) return;
	logger.warn("flow.config.unbounded_step_timeout", { hint: "set limits.defaultStepTimeoutMs (or pass StepOpts.timeoutMs on every ctx.step) — a hung step otherwise pins a worker slot indefinitely" });
};
/**
* Warn if no retention cron is configured. The `events` table grows on
* every step / sleep / signal / suspend; terminal `runs` accumulate
* forever. Reconciler scans (and any `engine.listRuns` query) slow with
* row count.
*
* @internal
*/
const warnIfNoRetention = (retention, logger) => {
	if (retention?.runsOlderThan !== void 0 || retention?.eventsOlderThan !== void 0) return;
	logger.warn("flow.config.no_retention", { hint: "set EngineOpts.retention (or define your own prune cron) — `workflow.events` and terminal `workflow.runs` grow unboundedly otherwise" });
};

//#endregion
//#region src/engine/cancel-cascade.ts
/**
* BFS over `parent_run_id` to cancel a run and every still-in-flight
* descendant. Aborts the in-flight `AbortSignal` for each, marks the run
* `canceled`, records an event, and notifies any `handle.result(runId)`
* waiter — local and remote (via `storage.notifyTerminal`).
*
* @internal
*/
const createCancelCascade = (deps) => async (runId, reason) => {
	const seen = /* @__PURE__ */ new Set();
	const stack = [runId];
	while (stack.length) {
		const cur = stack.pop();
		if (seen.has(cur)) continue;
		seen.add(cur);
		const children = await deps.storage.listChildren(cur);
		for (const c of children) {
			if (c.status === "done" || c.status === "failed" || c.status === "canceled") continue;
			stack.push(c.id);
		}
		const controller = deps.runControllers.get(cur);
		if (controller) controller.abort(reason ?? "canceled");
		await deps.storage.transaction(async (tx) => {
			await tx.lockRun(cur);
			await tx.markCanceled(cur, reason);
			await tx.recordEvent({
				runId: cur,
				type: "canceled",
				payload: { reason }
			});
		});
		await deps.storage.notifyTerminal(cur).catch(() => void 0);
		deps.notifyTerminal(cur);
	}
};

//#endregion
//#region src/util/payload-cap.ts
/** @internal */
const enforcePayloadCap = (label, value, cap) => {
	if (cap === void 0 || value === void 0 || value === null) return;
	const bytes = Buffer.byteLength(JSON.stringify(value), "utf8");
	if (bytes > cap) throw new Error(`${label} exceeds limit: ${bytes} > ${cap} bytes`);
};

//#endregion
//#region src/util/standard-schema.ts
const validate = async (schema, value) => {
	const r = schema["~standard"].validate(value);
	return r instanceof Promise ? await r : r;
};
const formatIssues = (issues) => issues.map((i) => {
	const path = i.path?.map((p) => typeof p === "object" ? String(p.key) : String(p)).join(".");
	return path ? `${path}: ${i.message}` : i.message;
}).join("; ");

//#endregion
//#region src/engine/handle.ts
const cursorKeyFor = (until) => "step" in until ? {
	kind: "step",
	cursorKey: until.step
} : {
	kind: "signal",
	cursorKey: `signal:${until.signal}`
};
/**
* Factory for the public-facing {@link FlowHandle}. One handle per registered
* `(name, version)`. Owns `start` (idempotent insert + enqueue), `output`
* (terminal-state read), and `result` (LISTEN-backed block until terminal).
*
* @internal
*/
const createHandleFactory = (deps) => (name, version, inputSchema) => ({
	name,
	version,
	async start(input, startOpts = {}) {
		let validated = input;
		if (inputSchema) {
			const parsed = await validate(inputSchema, input);
			if (parsed.issues) throw new Error(`Flow "${name}" input failed schema: ${formatIssues(parsed.issues)}`);
			validated = parsed.value;
		}
		enforcePayloadCap(`Flow "${name}" input`, validated, deps.maxInputBytes);
		await deps.schemaCheck.ensure();
		const runAt = startOpts.delay ? toFireAt(startOpts.delay) : void 0;
		const result = await deps.storage.transaction(async (tx) => {
			const { runId, status, created } = await tx.createRun({
				name,
				version,
				input: validated,
				idempotencyKey: startOpts.idempotencyKey,
				tags: startOpts.tags
			});
			if (created) {
				await tx.recordEvent({
					runId,
					type: "started",
					payload: { idempotent: false }
				});
				await tx.enqueue(runId, {
					runAt,
					priority: startOpts.priority
				});
			}
			return {
				runId,
				status,
				created
			};
		});
		if (result.created) deps.metrics.runStarted?.({
			name,
			version
		});
		return {
			runId: result.runId,
			status: result.status
		};
	},
	output: (runId) => deps.storage.loadOutput(runId),
	async result(runId, resultOpts) {
		const existing = await deps.storage.loadRunDetail(runId);
		if (!existing) throw new Error(`run ${runId} not found`);
		if (existing.run.status === "done") return existing.run.output;
		if (existing.run.status === "failed" || existing.run.status === "canceled") {
			const err$1 = existing.run.error ?? {
				code: existing.run.status === "canceled" ? "RUN_CANCELED" : "FLOW_UNKNOWN",
				message: `run ${runId} ended ${existing.run.status}`
			};
			throw new Error(`flow "${name}" ${existing.run.status}: ${err$1.message}`);
		}
		deps.ensureListen();
		const pending = deps.terminalWaiters.wait(runId, resultOpts?.timeoutMs);
		const recheck = await deps.storage.loadRunDetail(runId);
		if (recheck && (recheck.run.status === "done" || recheck.run.status === "failed" || recheck.run.status === "canceled")) deps.terminalWaiters.notify(runId);
		await pending;
		const final = await deps.storage.loadRunDetail(runId);
		if (!final) throw new Error(`run ${runId} disappeared after notify`);
		if (final.run.status === "done") return final.run.output;
		const err = final.run.error ?? {
			code: final.run.status === "canceled" ? "RUN_CANCELED" : "FLOW_UNKNOWN",
			message: `run ${runId} ended ${final.run.status}`
		};
		throw new Error(`flow "${name}" ${final.run.status}: ${err.message}`);
	},
	async wait(runId, waitOpts) {
		const { kind, cursorKey } = cursorKeyFor(waitOpts.until);
		deps.ensureListen();
		const pending = deps.progressWaiters.wait(runId, kind, cursorKey, { timeoutMs: waitOpts.timeoutMs });
		if (kind === "step") {
			const row = await deps.storage.loadStep(runId, cursorKey);
			if (row && (row.status === "ok" || row.status === "failed_terminal")) deps.progressWaiters.notify(runId, kind, cursorKey);
		} else if ((await deps.storage.loadSignal(runId, cursorKey))?.delivered) deps.progressWaiters.notify(runId, kind, cursorKey);
		return pending;
	}
});

//#endregion
//#region src/engine/internal-crons.ts
/** @internal */
const RECONCILE_CRON_NAME = "__iterativeflow_reconcile";
/** @internal */
const RETENTION_CRON_NAME = "__iterativeflow_retention";
/**
* Build the orphan-reconciler cron — re-enqueues runs whose status looks stuck.
* Sweeps every minute unless `schedule` overrides it.
*
* @internal
*/
const buildReconcilerCron = ({ storage, metrics, schedule, graceMs, stuckMs }) => ({
	name: RECONCILE_CRON_NAME,
	schedule: schedule ?? "* * * * *",
	run: async () => {
		const reEnqueued = await storage.reenqueueOrphans({
			olderThan: new Date(Date.now() - graceMs),
			runningStuckOlderThan: new Date(Date.now() - stuckMs)
		});
		metrics.reconcilerSweep?.({
			scanned: reEnqueued,
			reEnqueued
		});
	}
});
/**
* Build the retention cron from `EngineOpts.retention`. Returns the cron
* spec; the caller wires it into the worker.
*
* @internal
*/
const buildRetentionCron = ({ storage, retention }) => {
	const batchSize = retention.batchSize ?? 1e3;
	return {
		name: RETENTION_CRON_NAME,
		schedule: retention.schedule ?? "0 * * * *",
		run: async () => {
			if (retention.eventsOlderThan !== void 0) await storage.pruneEvents({
				olderThan: new Date(Date.now() - toMs(retention.eventsOlderThan)),
				batchSize
			});
			if (retention.runsOlderThan !== void 0) await storage.pruneRuns({
				olderThan: new Date(Date.now() - toMs(retention.runsOlderThan)),
				batchSize
			});
		}
	};
};

//#endregion
//#region src/engine/listen-loop.ts
const computeBackoffMs = (attempt) => {
	return Math.min(3e4, 1e3 * 2 ** Math.min(attempt, 5)) + Math.floor(Math.random() * 500);
};
const sleepCancellable = (ms, signal) => new Promise((resolve$1) => {
	if (signal.aborted) return resolve$1();
	const t = setTimeout(resolve$1, ms);
	signal.addEventListener("abort", () => {
		clearTimeout(t);
		resolve$1();
	}, { once: true });
});
/** @internal */
const createListenLoop = (opt) => {
	let state = "idle";
	let loopPromise = null;
	let abort = null;
	const start = () => {
		if (loopPromise !== null) return;
		abort = new AbortController();
		const aborter = abort;
		loopPromise = (async () => {
			let attempt = 0;
			while (!aborter.signal.aborted) {
				state = attempt === 0 ? "connecting" : "reconnecting";
				let client = null;
				try {
					client = await opt.pool.connect();
					if (aborter.signal.aborted) {
						client.release();
						client = null;
						break;
					}
					const conn = client;
					const disconnect = new Promise((resolve$1) => {
						conn.on("notification", (msg) => {
							if (msg.payload) opt.onNotify(msg.channel, msg.payload);
						});
						conn.once("error", resolve$1);
						conn.once("end", () => resolve$1(/* @__PURE__ */ new Error("connection ended")));
					});
					for (const channel of opt.channels) await conn.query(`LISTEN ${channel}`);
					state = "listening";
					attempt = 0;
					const onAbortRelease = () => {
						try {
							conn.release(true);
						} catch {}
					};
					aborter.signal.addEventListener("abort", onAbortRelease, { once: true });
					const err = await disconnect;
					aborter.signal.removeEventListener("abort", onAbortRelease);
					opt.logger.warn("flow.listen.disconnected", { message: err.message });
				} catch (err) {
					opt.logger.warn("flow.listen.connect_failed", {
						message: err instanceof Error ? err.message : String(err),
						attempt
					});
				} finally {
					if (client) {
						try {
							client.removeAllListeners();
							client.release(true);
						} catch {}
						client = null;
					}
				}
				if (aborter.signal.aborted) break;
				attempt++;
				await sleepCancellable(computeBackoffMs(attempt - 1), aborter.signal);
			}
			state = "stopped";
		})();
	};
	return {
		start,
		state: () => state,
		async stop() {
			if (abort) abort.abort();
			if (loopPromise) await loopPromise.catch(() => void 0);
			loopPromise = null;
			abort = null;
			state = "idle";
		}
	};
};

//#endregion
//#region src/engine/loggers.ts
/**
* Used when `EngineOpts.logger` isn't provided. `debug`/`info` stay silent;
* `warn`/`error` pipe to stderr so boot validators and runtime errors are
* at least visible. A consumer who genuinely wants silence passes their
* own no-op logger.
*
* @internal
*/
const fallbackLogger = {
	debug: () => void 0,
	info: () => void 0,
	warn: (msg, payload) => {
		try {
			console.warn(`[iterativeflow] ${msg}`, payload ?? {});
		} catch {}
	},
	error: (err, payload) => {
		try {
			console.error(`[iterativeflow]`, err, payload ?? {});
		} catch {}
	}
};
/** Minimal {@link Logger} that prints structured payloads to `console`. */
const consoleLogger = () => ({
	debug: (m, p) => console.debug(m, p ?? {}),
	info: (m, p) => console.info(m, p ?? {}),
	warn: (m, p) => console.warn(m, p ?? {}),
	error: (e, p) => console.error(e, p ?? {})
});

//#endregion
//#region src/engine/progress-waiters.ts
const keyOf = (runId, kind, cursorKey) => `${runId}|${kind}|${cursorKey}`;
/** @internal */
const createProgressWaiters = () => {
	const map = /* @__PURE__ */ new Map();
	const notify$1 = (runId, kind, cursorKey) => {
		const k = keyOf(runId, kind, cursorKey);
		const waiters = map.get(k);
		if (!waiters) return;
		map.delete(k);
		for (const w of waiters) w.resolve();
	};
	return {
		notify: notify$1,
		wait(runId, kind, cursorKey, opts) {
			return new Promise((resolve$1, reject) => {
				const k = keyOf(runId, kind, cursorKey);
				const waiters = map.get(k) ?? /* @__PURE__ */ new Set();
				const cleanup = () => {
					if (timer) clearTimeout(timer);
					waiters.delete(waiter);
					if (waiters.size === 0) map.delete(k);
				};
				const waiter = { resolve: () => {
					cleanup();
					resolve$1();
				} };
				const timer = opts.timeoutMs ? setTimeout(() => {
					cleanup();
					reject(/* @__PURE__ */ new Error(`handle.wait timed out after ${opts.timeoutMs}ms waiting for ${kind} "${cursorKey}"`));
				}, opts.timeoutMs) : void 0;
				waiters.add(waiter);
				map.set(k, waiters);
				if (opts.abortPromise) opts.abortPromise.catch((err) => {
					cleanup();
					reject(err);
				});
			});
		}
	};
};
/** @internal — parse a `flow_progress` payload `kind:runId:cursorKey`. */
const parseProgressPayload = (payload) => {
	const firstColon = payload.indexOf(":");
	if (firstColon === -1) return null;
	const kindStr = payload.slice(0, firstColon);
	if (kindStr !== "step" && kindStr !== "signal") return null;
	const secondColon = payload.indexOf(":", firstColon + 1);
	if (secondColon === -1) return null;
	const runId = payload.slice(firstColon + 1, secondColon);
	const cursorKey = payload.slice(secondColon + 1);
	if (!runId || !cursorKey) return null;
	return {
		kind: kindStr,
		runId,
		cursorKey
	};
};

//#endregion
//#region src/engine/registry.ts
var FlowRegistry = class {
	map = /* @__PURE__ */ new Map();
	key(name, version) {
		return `${name}@${version}`;
	}
	register(def) {
		const k = this.key(def.name, def.version);
		if (this.map.has(k)) throw new Error(`Flow ${k} is already registered`);
		this.map.set(k, def);
	}
	get(name, version) {
		return this.map.get(this.key(name, version));
	}
	list() {
		return [...this.map.values()].map(({ name, version }) => ({
			name,
			version
		}));
	}
	/**
	* Resolve the signal schema declared on `(name, version)`'s flow, if any.
	* Used by the engine to validate signal payloads at delivery time.
	*/
	signalSchema(name, version, signalName) {
		return this.map.get(this.key(name, version))?.signalSchemas?.get(signalName);
	}
};

//#endregion
//#region src/util/backoff.ts
const DEFAULT_BASE_MS = 1e3;
const DEFAULT_CAP_MS = 300 * 1e3;
const computeBackoff = (attempt, opts = {}) => {
	const policy = opts.policy ?? "exponential";
	const base = opts.baseMs ?? DEFAULT_BASE_MS;
	const cap = opts.capMs ?? DEFAULT_CAP_MS;
	if (typeof policy === "function") return Math.min(policy(attempt), cap);
	if (policy === "fixed") return Math.min(base, cap);
	if (policy === "linear") return Math.min(base * attempt, cap);
	const exp = base * 2 ** Math.max(0, attempt - 1);
	const jitter = exp * .1 * Math.random();
	return Math.min(exp + jitter, cap);
};

//#endregion
//#region src/util/timeout.ts
/** @internal */
const runWithTimeout = async (fn, timeoutMs, label, externalSignal) => {
	const controller = new AbortController();
	const abortFromExternal = () => controller.abort(externalSignal.reason);
	if (externalSignal.aborted) abortFromExternal();
	else externalSignal.addEventListener("abort", abortFromExternal, { once: true });
	const work = Promise.resolve().then(() => fn(controller.signal));
	if (!timeoutMs || timeoutMs <= 0) try {
		return await work;
	} finally {
		externalSignal.removeEventListener("abort", abortFromExternal);
	}
	let timer;
	const timeout = new Promise((_, reject) => {
		timer = setTimeout(() => {
			const err = /* @__PURE__ */ new Error(`${label} exceeded timeoutMs=${timeoutMs}`);
			controller.abort(err);
			reject(err);
		}, timeoutMs);
	});
	try {
		return await Promise.race([work, timeout]);
	} finally {
		if (timer) clearTimeout(timer);
		externalSignal.removeEventListener("abort", abortFromExternal);
	}
};

//#endregion
//#region src/engine/cursor.ts
/** @internal */
const createKeyCursor = () => {
	const counts = /* @__PURE__ */ new Map();
	return { next(base) {
		const idx = counts.get(base) ?? 0;
		counts.set(base, idx + 1);
		return idx === 0 ? base : `${base}:${idx}`;
	} };
};
/** @internal */
const sleepBase = () => "sleep";
/** @internal */
const signalBase = (name) => `signal:${name}`;
/**
* Recover the base name from a recorded key by stripping a positive-integer
* `:N` suffix. Best-effort: the cursor scheme guarantees uniqueness of the
* suffix, not the absence of `:` in the base.
*
* @internal
*/
const baseOf = (key) => {
	const i = key.lastIndexOf(":");
	if (i === -1) return key;
	return /^[1-9]\d*$/.test(key.slice(i + 1)) ? key.slice(0, i) : key;
};
const emptyBag = () => ({
	keys: /* @__PURE__ */ new Set(),
	bases: /* @__PURE__ */ new Set(),
	loopBases: /* @__PURE__ */ new Set()
});
const visit = (out, cursor, nodes, insideLoop) => {
	for (const node of nodes) if (node.kind === "step") if (insideLoop) out.step.loopBases.add(node.name);
	else {
		out.step.bases.add(node.name);
		out.step.keys.add(cursor.next(node.name));
	}
	else if (node.kind === "sleep") {
		const base = sleepBase();
		if (insideLoop) out.timer.loopBases.add(base);
		else {
			out.timer.bases.add(base);
			out.timer.keys.add(cursor.next(base));
		}
	} else if (node.kind === "signal") {
		const base = signalBase(node.name);
		if (insideLoop) out.signal.loopBases.add(base);
		else {
			out.signal.bases.add(base);
			out.signal.keys.add(cursor.next(base));
		}
	} else if (node.kind === "loop") visit(out, cursor, node.nodes, true);
};
/**
* Enumerate every key the given node list would produce, partitioned by the
* snapshot bag the key lands in. Loop bodies contribute their *bases* but not
* their concrete keys (iteration count is dynamic).
*
* @internal
*/
const producibleKeys = (nodes) => {
	const cursor = createKeyCursor();
	const out = {
		step: emptyBag(),
		timer: emptyBag(),
		signal: emptyBag()
	};
	visit(out, cursor, nodes, false);
	return out;
};
/**
* Decide whether the persisted snapshot is still compatible with the current
* flow graph.
*
* A recorded key drifts when one of:
*  - it sits in a bag the new graph doesn't write to (kind change → `REPLAY_INCOMPATIBLE_VERSION`)
*  - its base is gone (`REPLAY_INCOMPATIBLE_VERSION`)
*  - the occurrence count for a non-loop base shrank inside the same bag (`REPLAY_NON_DETERMINISTIC`)
*
* @returns `null` when the snapshot is replayable.
* @internal
*/
const checkCompat = (snapshot, nodes) => {
	const producible = producibleKeys(nodes);
	const pairs = [
		[
			snapshot.steps,
			producible.step,
			"step"
		],
		[
			snapshot.timers,
			producible.timer,
			"timer"
		],
		[
			snapshot.signals,
			producible.signal,
			"signal"
		]
	];
	for (const [source, expected, kind] of pairs) for (const key of source.keys()) {
		if (expected.keys.has(key)) continue;
		const base = baseOf(key);
		if (expected.loopBases.has(key) || expected.loopBases.has(base)) continue;
		if (expected.bases.has(key) || expected.bases.has(base)) return flowError("REPLAY_NON_DETERMINISTIC", `replay diverged: recorded ${kind} "${key}" — occurrence count for "${base}" changed`);
		return flowError("REPLAY_INCOMPATIBLE_VERSION", `recorded ${kind} "${key}" is absent from the registered flow graph — removed, renamed, or changed kind`);
	}
	return null;
};

//#endregion
//#region src/engine/suspend.ts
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
var FlowSuspend = class extends Error {
	wakeAt;
	wakeOn;
	reason;
	constructor(opt) {
		super(`flow suspended (${opt.reason})`);
		this.name = "FlowSuspend";
		this.wakeAt = opt.wakeAt;
		this.wakeOn = opt.wakeOn;
		this.reason = opt.reason;
	}
};
/** Type guard for {@link FlowSuspend}. Use to re-throw suspends from a `catch` that wraps `ctx.*`. */
const isSuspend = (err) => err instanceof FlowSuspend;

//#endregion
//#region src/engine/context.ts
const emitEvent = (state, type, cursorKey, payload) => state.storage.recordEvent({
	runId: state.runId,
	type,
	cursorKey,
	payload
});
const emitStepFinished = (state, cursorKey, status, startedMs) => {
	if (!state.flow) return;
	state.metrics?.stepFinished?.({
		name: state.flow.name,
		version: state.flow.version,
		step: cursorKey,
		status,
		durationMs: Date.now() - startedMs
	});
};
const runStep = async (state, name, fn, opts = {}) => {
	const cursorKey = state.cursor.next(name);
	const existing = state.snapshot.steps.get(cursorKey);
	if (existing?.status === "ok") return existing.result;
	if (existing?.status === "failed_terminal") {
		const e = existing.error ?? {
			code: "STEP_FAILED",
			message: "step previously failed"
		};
		throw new FlowRuntimeError({
			code: e.code,
			message: e.message,
			nonRetryable: true
		});
	}
	const attempts = (existing?.attempts ?? 0) + 1;
	const maxAttempts = (opts.retries ?? 0) + 1;
	const startedMs = Date.now();
	await state.storage.startStep(state.runId, cursorKey, attempts);
	await emitEvent(state, "step_started", cursorKey, { attempts });
	let fnResult;
	let fnError = null;
	try {
		fnResult = await runWithTimeout((signal) => fn({
			input: void 0,
			signal,
			attempt: attempts
		}), opts.timeoutMs ?? state.defaultStepTimeoutMs, `step "${cursorKey}"`, state.abortSignal);
	} catch (err) {
		if (isSuspend(err)) throw new FlowRuntimeError({
			code: "STEP_INVALID_AWAIT",
			message: `ctx.sleep / ctx.signal / ctx.invoke cannot be called inside ctx.step("${cursorKey}"). Move them to top-level flow code.`,
			nonRetryable: true
		});
		fnError = err;
	}
	if (fnError === null) {
		const result = fnResult;
		enforcePayloadCap(`Step "${cursorKey}" result`, result, state.maxStepResultBytes);
		const finished = await state.storage.finishStep({
			runId: state.runId,
			cursorKey,
			status: "ok",
			result,
			attempts
		});
		await emitEvent(state, "step_ok", cursorKey, { attempts });
		state.snapshot.steps.set(cursorKey, finished);
		emitStepFinished(state, cursorKey, "ok", startedMs);
		return result;
	}
	const error = toFlowError(fnError);
	const isNonRetryable = fnError instanceof FlowRuntimeError && fnError.nonRetryable;
	const classification = opts.classify ? opts.classify(asError(fnError)) : "transient";
	if (isNonRetryable || classification === "permanent" || attempts >= maxAttempts) {
		await state.storage.finishStep({
			runId: state.runId,
			cursorKey,
			status: "failed_terminal",
			error,
			attempts
		});
		await emitEvent(state, "step_terminal", cursorKey, {
			code: error.code,
			attempts
		});
		emitStepFinished(state, cursorKey, "failed_terminal", startedMs);
		throw new FlowRuntimeError({
			...error,
			nonRetryable: true
		});
	}
	await state.storage.finishStep({
		runId: state.runId,
		cursorKey,
		status: "failed_retry",
		error,
		attempts
	});
	emitStepFinished(state, cursorKey, "failed_retry", startedMs);
	await emitEvent(state, "step_failed", cursorKey, {
		code: error.code,
		attempts
	});
	throw new FlowSuspend({
		reason: "step_retry",
		wakeAt: new Date(Date.now() + computeBackoff(attempts, {
			policy: opts.backoff,
			baseMs: opts.baseBackoffMs,
			capMs: opts.capBackoffMs
		}))
	});
};
const runSleep = async (state, duration) => {
	const cursorKey = state.cursor.next(sleepBase());
	const existing = state.snapshot.timers.get(cursorKey);
	if (existing?.firedAt) return;
	const fireAt = existing?.fireAt ?? toFireAt(duration);
	if (!existing) {
		await state.storage.createTimer(state.runId, cursorKey, fireAt);
		await emitEvent(state, "sleep_scheduled", cursorKey, { fireAt });
	}
	if (fireAt <= /* @__PURE__ */ new Date()) {
		const fired = await state.storage.fireTimer(state.runId, cursorKey);
		await emitEvent(state, "sleep_fired", cursorKey);
		state.snapshot.timers.set(cursorKey, fired);
		return;
	}
	throw new FlowSuspend({
		reason: "sleep",
		wakeAt: fireAt
	});
};
const validateSignalPayload = async (name, payload, opts) => {
	if (!opts.schema) return payload;
	const parsed = await validate(opts.schema, payload);
	if (parsed.issues) throw new FlowRuntimeError({
		code: "SIGNAL_PAYLOAD_INVALID",
		message: `Signal "${name}" payload failed schema: ${formatIssues(parsed.issues)}`,
		nonRetryable: true
	});
	return parsed.value;
};
const awaitSignal = async (state, name, opts = {}) => {
	const cursorKey = state.cursor.next(signalBase(name));
	const existing = state.snapshot.signals.get(cursorKey);
	if (existing?.delivered) return validateSignalPayload(name, existing.payload, opts);
	if (existing?.expiresAt && existing.expiresAt <= /* @__PURE__ */ new Date()) {
		await emitEvent(state, "signal_timeout", cursorKey);
		throw new FlowRuntimeError({
			code: "SIGNAL_TIMEOUT",
			message: `Signal "${name}" expired`,
			nonRetryable: true
		});
	}
	if (!existing) {
		const expiresAt = opts.timeout ? new Date(Date.now() + toMs(opts.timeout)) : void 0;
		const result = await state.storage.armOrConsumeSignal(state.runId, cursorKey, expiresAt);
		if (result.kind === "consumed") {
			state.snapshot.signals.set(cursorKey, result.row);
			return validateSignalPayload(name, result.payload, opts);
		}
		throw new FlowSuspend({
			reason: "awaiting_signal",
			wakeOn: cursorKey,
			wakeAt: expiresAt
		});
	}
	throw new FlowSuspend({
		reason: "awaiting_signal",
		wakeOn: cursorKey,
		wakeAt: existing.expiresAt ?? void 0
	});
};
const runInvoke = async (state, handle, input, opts) => {
	if (!state.startChild) throw new FlowRuntimeError({
		code: "STEP_INVALID_AWAIT",
		message: "ctx.invoke is not supported in this runtime",
		nonRetryable: true
	});
	const cursorKey = state.cursor.next(`invoke:${handle.name}@${handle.version}`);
	const existing = await state.storage.findChildRun(state.runId, cursorKey);
	if (existing) {
		if (existing.status === "done") return existing.output;
		if (existing.status === "failed" || existing.status === "canceled") {
			const e = existing.error ?? {
				code: existing.status === "canceled" ? "RUN_CANCELED" : "FLOW_UNKNOWN",
				message: `child flow "${handle.name}" ended ${existing.status}`
			};
			throw new FlowRuntimeError({
				code: e.code,
				message: `child flow "${handle.name}" ${existing.status}: ${e.message}`,
				nonRetryable: true
			});
		}
		throw new FlowSuspend({
			reason: "awaiting_signal",
			wakeOn: cursorKey
		});
	}
	const { depth, childCount } = await state.storage.invokeBudget(state.runId);
	if (depth >= state.maxInvokeDepth) throw new FlowRuntimeError({
		code: "INVOKE_DEPTH_EXCEEDED",
		message: `ctx.invoke chain would exceed maxInvokeDepth=${state.maxInvokeDepth} (current depth ${depth})`,
		nonRetryable: true
	});
	if (childCount >= state.maxChildrenPerRun) throw new FlowRuntimeError({
		code: "INVOKE_FANOUT_EXCEEDED",
		message: `run "${state.flow?.name ?? state.runId}" already has ${childCount} children; maxChildrenPerRun=${state.maxChildrenPerRun}`,
		nonRetryable: true
	});
	await state.startChild(cursorKey, handle, input, opts);
	throw new FlowSuspend({
		reason: "awaiting_signal",
		wakeOn: cursorKey
	});
};
/**
* The {@link FlowContext} exposed to user code inside a flow body. Deep module:
* the small step/sleep/signal/invoke interface fronts all of the run-execution
* logic (cursor walk, snapshot memoization, suspend throwing) co-located here.
*
* @internal
*/
var RuntimeFlowContext = class {
	runId;
	attempt;
	state;
	constructor(deps) {
		this.state = {
			...deps,
			cursor: createKeyCursor()
		};
		this.runId = deps.runId;
		this.attempt = deps.attempt;
	}
	step(name, fn, opts) {
		return runStep(this.state, name, fn, opts);
	}
	sleep(duration) {
		return runSleep(this.state, duration);
	}
	signal(name, opts) {
		return awaitSignal(this.state, name, opts);
	}
	invoke(handle, input, opts) {
		return runInvoke(this.state, handle, input, opts);
	}
	log(message, payload) {
		this.state.logger.info(message, {
			runId: this.runId,
			...payload
		});
	}
};

//#endregion
//#region src/engine/run-lifecycle.ts
const notify = (deps, runId) => {
	deps.terminalWaiters?.notify(runId);
};
const recordMetric = (deps, fn, payload) => {
	const m = deps.metrics;
	if (!m) return;
	const method = m[fn];
	method?.(payload);
};
const endRun = async (deps, runId, flow$1, status, payload) => {
	try {
		if (status === "completed") {
			await deps.storage.markCompleted(runId, payload.output);
			await deps.storage.recordEvent({
				runId,
				type: "completed",
				payload: null
			});
			recordMetric(deps, "runCompleted", {
				name: flow$1.name,
				version: flow$1.version,
				durationMs: payload.durationMs ?? 0
			});
		} else {
			await deps.storage.markFailed(runId, payload.error);
			await deps.storage.recordEvent({
				runId,
				type: "failed",
				payload: null
			});
			recordMetric(deps, "runFailed", {
				name: flow$1.name,
				version: flow$1.version,
				code: payload.error.code
			});
		}
		await deps.storage.notifyTerminal(runId);
	} catch (markErr) {
		deps.logger.error(markErr instanceof Error ? markErr : new Error(String(markErr)), {
			runId,
			event: `flow.${status === "completed" ? "markCompleted" : "markFailed"}_failed`
		});
	} finally {
		notify(deps, runId);
	}
};
const handleSuspend = async (deps, runId, err) => {
	await deps.storage.transaction(async (tx) => {
		await tx.lockRun(runId);
		if (err.reason === "awaiting_signal") await tx.markAwaitingSignal(runId);
		else if (err.reason === "step_retry") await tx.markRetrying(runId);
		else await tx.markSleeping(runId);
		await tx.recordEvent({
			runId,
			type: "suspended",
			payload: {
				reason: err.reason,
				wakeAt: err.wakeAt,
				wakeOn: err.wakeOn
			}
		});
		if (err.wakeAt) await tx.enqueue(runId, { runAt: err.wakeAt });
	});
	return {
		status: "suspended",
		wakeAt: err.wakeAt,
		wakeOn: err.wakeOn
	};
};
/**
* Execute one attempt of `runId`: claim, play the body, finalize. Returns the
* outcome so callers (and tests) can branch. The production orchestrator
* {@link createRunLifecycle} wraps this with a tracing span.
*
* @internal
*/
const playRunAttempt = async (deps, runId) => {
	const claim = await deps.storage.claimRun(runId);
	if (claim.kind === "missing") {
		deps.logger.warn("flow.run_not_found", { runId });
		return { status: "skipped" };
	}
	if (claim.kind === "terminal") return { status: "skipped" };
	if (claim.kind === "lost") {
		deps.logger.warn("flow.run_claim_lost", { runId });
		return { status: "skipped" };
	}
	const { run: run$1, snapshot, resumed } = claim.claim;
	const flow$1 = {
		name: run$1.name,
		version: run$1.version
	};
	if (run$1.attempts > deps.maxRunAttempts) {
		await endRun(deps, runId, flow$1, "failed", { error: {
			code: "RUN_ATTEMPTS_EXHAUSTED",
			message: `Run "${run$1.name}" exceeded maxRunAttempts=${deps.maxRunAttempts}`
		} });
		return { status: "failed" };
	}
	const def = deps.registry.get(run$1.name, run$1.version);
	if (!def) {
		await endRun(deps, runId, flow$1, "failed", { error: {
			code: "FLOW_UNKNOWN",
			message: `No flow registered for "${run$1.name}@${run$1.version}"`
		} });
		return { status: "failed" };
	}
	let input = run$1.input;
	if (def.inputSchema) {
		const parsed = await validate(def.inputSchema, run$1.input);
		if (parsed.issues) {
			await endRun(deps, runId, flow$1, "failed", { error: {
				code: "INPUT_INVALID",
				message: `Flow input failed schema: ${formatIssues(parsed.issues)}`
			} });
			return { status: "failed" };
		}
		input = parsed.value;
	}
	if (def.nodes) {
		const incompat = checkCompat(snapshot, def.nodes);
		if (incompat) {
			await endRun(deps, runId, flow$1, "failed", { error: incompat });
			return { status: "failed" };
		}
	}
	await deps.storage.recordEvent({
		runId,
		type: resumed ? "resumed" : "started"
	});
	const startMs = Date.now();
	const controller = new AbortController();
	if (deps.runControllers) deps.runControllers.set(runId, controller);
	const abortSignal = deps.runControllers ? controller.signal : deps.abortSignal ?? controller.signal;
	try {
		const ctx = new RuntimeFlowContext({
			runId,
			attempt: run$1.attempts,
			storage: deps.storage,
			snapshot,
			logger: deps.logger,
			abortSignal,
			defaultStepTimeoutMs: deps.defaultStepTimeoutMs,
			maxStepResultBytes: deps.maxStepResultBytes,
			maxInvokeDepth: deps.maxInvokeDepth,
			maxChildrenPerRun: deps.maxChildrenPerRun,
			metrics: deps.metrics,
			flow: flow$1,
			startChild: deps.startChild ? (cursorKey, childHandle, childInput, opts) => deps.startChild(runId, cursorKey, childHandle, childInput, opts) : void 0
		});
		await endRun(deps, runId, flow$1, "completed", {
			output: await def.run(ctx, input),
			durationMs: Date.now() - startMs
		});
		return { status: "completed" };
	} catch (err) {
		if (isSuspend(err)) {
			recordMetric(deps, "runSuspended", {
				name: flow$1.name,
				version: flow$1.version,
				reason: err.reason
			});
			return handleSuspend(deps, runId, err);
		}
		const error = toFlowError(err);
		if (!(err instanceof FlowRuntimeError)) deps.logger.error(err instanceof Error ? err : new Error(String(err)), {
			runId,
			event: "flow.unhandled_error"
		});
		await endRun(deps, runId, flow$1, "failed", { error });
		return { status: "failed" };
	} finally {
		if (deps.runControllers) deps.runControllers.delete(runId);
	}
};
/**
* Production orchestrator: wraps {@link playRunAttempt} in an OpenTelemetry
* span and discards the outcome (graphile-worker doesn't consume it).
*
* @internal
*/
const createRunLifecycle = (deps) => ({ execute: (runId) => withTaskSpan("flow", runId, async () => {
	await playRunAttempt(deps, runId);
}) });

//#endregion
//#region src/engine/schema-version-check.ts
const EXPECTED_SCHEMA_VERSION = 2;
/** @internal */
const createSchemaVersionCheck = (storage) => {
	let promise = null;
	return { ensure() {
		if (promise === null) {
			promise = (async () => {
				const version = await storage.getSchemaVersion();
				if (version !== EXPECTED_SCHEMA_VERSION) {
					const hint = version === 0 ? "schema not applied — run `drizzle-kit migrate` or `psql -f` the bundled migration" : `schema is at v${version}, engine expects v${EXPECTED_SCHEMA_VERSION} — run \`drizzle-kit generate && drizzle-kit migrate\``;
					const err = /* @__PURE__ */ new Error(`SCHEMA_MISMATCH: ${hint}`);
					err.code = "SCHEMA_MISMATCH";
					throw err;
				}
			})();
			promise.catch(() => {
				promise = null;
			});
		}
		return promise;
	} };
};

//#endregion
//#region src/engine/signal-router.ts
/**
* `engine.signal` routing: enforce the payload size cap, look up the
* builder-declared schema (if any) for the run's `(flow, version)`, validate
* the payload at *delivery* time, and only persist via `storage.deliverSignal`
* once validation passes. Schema lookup is skipped when the run does not exist.
*
* @internal
*/
const createSignalRouter = (deps) => async (runId, signalName, payload) => {
	enforcePayloadCap(`Signal "${signalName}" payload`, payload, deps.maxSignalPayloadBytes);
	const run$1 = await deps.storage.loadRun(runId);
	if (run$1) {
		const schema = deps.registry.signalSchema(run$1.name, run$1.version, signalName);
		if (schema) {
			const parsed = await validate(schema, payload);
			if (parsed.issues) {
				const result$1 = {
					kind: "invalid_payload",
					issues: parsed.issues.map((i) => ({
						path: i.path?.map((p) => typeof p === "object" && p !== null && "key" in p ? p.key : p),
						message: i.message
					}))
				};
				deps.metrics.signalDelivered?.({
					signal: signalName,
					kind: result$1.kind
				});
				return result$1;
			}
		}
	}
	const result = await deps.storage.deliverSignal(runId, signalName, payload);
	deps.metrics.signalDelivered?.({
		signal: signalName,
		kind: result.kind
	});
	return result;
};

//#endregion
//#region src/engine/start-child.ts
/**
* Create-or-skip a child run keyed by `(parentRunId, parentCursorKey)`. If a
* row already exists for that pair (resumed replay), returns its `runId`
* without enqueuing. Otherwise inserts, records the started event, and
* enqueues for the worker.
*
* @internal
*/
const createStartChild = (storage) => async (parentRunId, parentCursorKey, childHandle, input, invokeOpts) => {
	const idemSeed = `${parentRunId}:${parentCursorKey}`;
	return storage.transaction(async (tx) => {
		const { runId, created } = await tx.createRun({
			name: childHandle.name,
			version: childHandle.version,
			input,
			idempotencyKey: invokeOpts?.idempotencyKey ?? idemSeed,
			tags: invokeOpts?.tags,
			parentRunId,
			parentCursorKey
		});
		if (created) {
			await tx.recordEvent({
				runId,
				type: "started",
				payload: {
					parent: parentRunId,
					parentCursorKey
				}
			});
			await tx.enqueue(runId);
		}
		return runId;
	});
};

//#endregion
//#region src/engine/terminal-waiters.ts
/** @internal */
const createTerminalWaiters = () => {
	const map = /* @__PURE__ */ new Map();
	const notify$1 = (runId) => {
		const waiters = map.get(runId);
		if (!waiters) return;
		map.delete(runId);
		for (const w of waiters) w();
	};
	return {
		notify: notify$1,
		wait(runId, timeoutMs) {
			return new Promise((resolve$1, reject) => {
				const waiters = map.get(runId) ?? /* @__PURE__ */ new Set();
				const cleanup = () => {
					if (timer) clearTimeout(timer);
					waiters.delete(resolveFn);
					if (waiters.size === 0) map.delete(runId);
				};
				const resolveFn = () => {
					cleanup();
					resolve$1();
				};
				const timer = timeoutMs ? setTimeout(() => {
					cleanup();
					reject(/* @__PURE__ */ new Error(`handle.result timed out after ${timeoutMs}ms`));
				}, timeoutMs) : void 0;
				waiters.add(resolveFn);
				map.set(runId, waiters);
			});
		}
	};
};

//#endregion
//#region src/engine/engine.ts
const DEFAULT_CONCURRENCY = 5;
const DEFAULT_RECONCILER_GRACE_MS = toMs("1m");
const DEFAULT_RUNNING_STUCK_MS = toMs("10m");
const DEFAULT_MAX_RUN_ATTEMPTS = 100;
const DEFAULT_MAX_INVOKE_DEPTH = 10;
const DEFAULT_MAX_CHILDREN_PER_RUN = 1e3;
const DEFAULT_RECONCILER_SCHEDULE = "* * * * *";
/** Fill the `false | {...}` reconciler option with its defaults. */
const withReconcilerDefaults = (opt) => {
	const tuning = typeof opt === "object" ? opt : void 0;
	return {
		enabled: opt !== false,
		schedule: tuning?.schedule ?? DEFAULT_RECONCILER_SCHEDULE,
		graceMs: tuning?.graceMs ?? DEFAULT_RECONCILER_GRACE_MS,
		stuckMs: tuning?.runningStuckMs ?? DEFAULT_RUNNING_STUCK_MS
	};
};
/**
* Construct an engine. Wires the registry, storage, worker, and reconciler.
*
* Generic over `T extends FlowTables`: when you pass `tables`, the row
* types returned by `engine.status()` and `engine.listRuns()` reflect
* your drizzle schema (including columns you added). Without `tables`,
* `T` defaults to the engine's internal table objects.
*/
const createEngine = (opt) => {
	const rawLogger = opt.logger ?? fallbackLogger;
	validateLogger(rawLogger);
	const logger = wrapLogger(rawLogger);
	const workerCfg = opt.worker ?? {};
	const limits = opt.limits ?? {};
	const reconciler = withReconcilerDefaults(opt.reconciler);
	const retention = opt.retention === false ? void 0 : opt.retention;
	validateRetention(retention);
	try {
		warnIfPoolUndersized(opt.pool.options?.max, workerCfg.concurrency ?? DEFAULT_CONCURRENCY, logger);
	} catch {}
	warnIfStuckShorterThanStepTimeout(reconciler.stuckMs, limits.defaultStepTimeoutMs, logger);
	warnIfUnboundedStepTimeout(limits.defaultStepTimeoutMs, logger);
	warnIfNoRetention(retention, logger);
	const registry = new FlowRegistry();
	const enqueue = workerCfg.enqueue ?? createGraphileTxEnqueue(workerCfg.schema);
	const tables = opt.tables;
	const storage = createDrizzleStorage({
		db: opt.db,
		logger,
		enqueue,
		tables
	});
	const cronSpecs = [];
	const metrics = wrapMetrics(opt.metrics ?? {}, logger);
	const runControllers = /* @__PURE__ */ new Map();
	const terminalWaiters = createTerminalWaiters();
	const progressWaiters = createProgressWaiters();
	const schemaCheck = createSchemaVersionCheck(storage);
	const startChild = createStartChild(storage);
	const cancelCascade = createCancelCascade({
		storage,
		runControllers,
		notifyTerminal: terminalWaiters.notify
	});
	const routeSignal = createSignalRouter({
		storage,
		registry,
		logger,
		metrics,
		maxSignalPayloadBytes: limits.maxSignalPayloadBytes
	});
	const listenLoop = createListenLoop({
		pool: opt.pool,
		channels: ["flow_terminal", "flow_progress"],
		onNotify: (channel, payload) => {
			if (channel === "flow_terminal") {
				terminalWaiters.notify(payload);
				return;
			}
			if (channel === "flow_progress") {
				const parsed = parseProgressPayload(payload);
				if (parsed) progressWaiters.notify(parsed.runId, parsed.kind, parsed.cursorKey);
			}
		},
		logger
	});
	const buildHandle = createHandleFactory({
		storage,
		metrics,
		schemaCheck,
		terminalWaiters,
		progressWaiters,
		ensureListen: opt.results === "poll" ? () => {
			throw new Error("result()/wait() need the resident LISTEN dispatcher; with results: 'poll', poll engine.status(runId) or use a terminal webhook instead");
		} : () => listenLoop.start(),
		maxInputBytes: limits.maxInputBytes
	});
	const runLifecycle = createRunLifecycle({
		registry,
		storage,
		logger,
		metrics,
		terminalWaiters,
		runControllers,
		maxRunAttempts: limits.maxRunAttempts ?? DEFAULT_MAX_RUN_ATTEMPTS,
		defaultStepTimeoutMs: limits.defaultStepTimeoutMs,
		maxStepResultBytes: limits.maxStepResultBytes,
		maxInvokeDepth: limits.maxInvokeDepth ?? DEFAULT_MAX_INVOKE_DEPTH,
		maxChildrenPerRun: limits.maxChildrenPerRun ?? DEFAULT_MAX_CHILDREN_PER_RUN,
		startChild
	});
	const dispatcher = opt.dispatcher ?? createGraphileDispatcher({
		pool: opt.pool,
		db: opt.db,
		logger,
		schema: workerCfg.schema,
		concurrency: workerCfg.concurrency,
		pollInterval: workerCfg.pollInterval
	});
	const handleRun = (runId) => runLifecycle.execute(runId);
	let startPromise = null;
	let stopPromise = null;
	let startedAt;
	const registerDef = (name, version, body, inputSchema, nodes, signalSchemas) => {
		if (startPromise !== null) throw new Error(`register("${name}") called after engine.listen(); the worker's task list is fixed at listen() — register all flows before listen()`);
		registry.register({
			name,
			version,
			run: body,
			inputSchema,
			nodes,
			signalSchemas
		});
		return buildHandle(name, version, inputSchema);
	};
	const engine = {
		register(def) {
			if ("body" in def && typeof def.body === "function" && !("nodes" in def)) return registerDef(def.name, def.version ?? 1, def.body, def.input);
			const built = def;
			return registerDef(built.name, built.version, built.body, built.input, built.nodes, built.signalSchemas);
		},
		enqueueHandle(contract) {
			return buildHandle(contract.name, contract.version, contract.input);
		},
		enqueue(name, version, input, opts) {
			return buildHandle(name, version, void 0).start(input, opts);
		},
		defineCron(spec) {
			if (startPromise !== null) throw new Error(`defineCron("${spec.name}") called after engine.listen(); register crons before listen()`);
			if (spec.name === RECONCILE_CRON_NAME || spec.name === RETENTION_CRON_NAME) throw new Error(`cron name "${spec.name}" is reserved by the engine`);
			validateCron(spec.schedule);
			cronSpecs.push(spec);
		},
		handleRun,
		async listen() {
			if (startPromise !== null) return startPromise;
			startPromise = (async () => {
				await schemaCheck.ensure();
				const allCrons = [...cronSpecs];
				if (reconciler.enabled && enqueue !== noopEnqueue) allCrons.push(buildReconcilerCron({
					storage,
					metrics,
					schedule: reconciler.schedule,
					graceMs: reconciler.graceMs,
					stuckMs: reconciler.stuckMs
				}));
				if (retention) allCrons.push(buildRetentionCron({
					storage,
					retention
				}));
				await dispatcher.start({
					handleRun,
					crons: allCrons,
					flows: registry.list(),
					runCron: (name, fn) => withTaskSpan("cron", name, fn)
				});
				startedAt = /* @__PURE__ */ new Date();
				listenLoop.start();
			})();
			try {
				await startPromise;
			} catch (err) {
				startPromise = null;
				throw err;
			}
		},
		async stop() {
			if (stopPromise !== null) return stopPromise;
			stopPromise = (async () => {
				await dispatcher.stop();
				await listenLoop.stop();
				startedAt = void 0;
			})();
			try {
				await stopPromise;
			} finally {
				startPromise = null;
				stopPromise = null;
			}
		},
		attachShutdownSignals(signals = ["SIGTERM", "SIGINT"]) {
			const handler = () => {
				engine.stop().catch((err) => {
					logger.error(err instanceof Error ? err : new Error(String(err)), { event: "flow.shutdown_failed" });
				});
			};
			for (const sig of signals) process.on(sig, handler);
			return () => {
				for (const sig of signals) process.off(sig, handler);
			};
		},
		signal: (runId, signalName, payload) => routeSignal(runId, signalName, payload),
		status: (runId) => storage.loadRunDetail(runId),
		listRuns: (o = {}) => storage.listRuns(o),
		cancel: (runId, reason) => cancelCascade(runId, reason),
		retry: (runId) => storage.retryRun(runId),
		async reconcile() {
			const reEnqueued = await storage.reenqueueOrphans({
				olderThan: new Date(Date.now() - reconciler.graceMs),
				runningStuckOlderThan: new Date(Date.now() - reconciler.stuckMs)
			});
			metrics.reconcilerSweep?.({
				scanned: reEnqueued,
				reEnqueued
			});
			return { reEnqueued };
		},
		async health() {
			let db = false;
			try {
				await opt.pool.query("SELECT 1");
				db = true;
			} catch (err) {
				logger.warn("flow.health.db_failed", { message: err instanceof Error ? err.message : String(err) });
			}
			const workerOk = dispatcher.running();
			const listen = listenLoop.state() === "listening";
			return {
				ok: db && workerOk,
				db,
				worker: workerOk,
				listen,
				startedAt
			};
		},
		pruneEvents: (o) => storage.pruneEvents(o),
		pruneRuns: (o) => storage.pruneRuns(o)
	};
	return engine;
};
/** Hand-written flow factory — same as `flow().build()` for the simple `(ctx, input) => out` case. */
const defineFlow = (opts) => opts;

//#endregion
//#region src/builder/flow.ts
const collectSignalSchemas = (nodes, out) => {
	for (const node of nodes) if (node.kind === "signal" && node.opts?.schema) {
		const existing = out.get(node.name);
		const schema = node.opts.schema;
		if (existing && existing !== schema) throw new Error(`flow signal "${node.name}" declared with two different schemas; collapse to one declaration`);
		out.set(node.name, schema);
	} else if (node.kind === "loop") collectSignalSchemas(node.nodes, out);
};
const finalize = (state) => {
	const nodes = state.nodes.slice();
	const outputFn = state.outputFn;
	const schemas = /* @__PURE__ */ new Map();
	collectSignalSchemas(nodes, schemas);
	const body = async (ctx, input) => {
		let channel = input;
		const exec = async (xs) => {
			for (const node of xs) if (node.kind === "step") {
				const current = channel;
				channel = await ctx.step(node.name, (arg) => node.fn({
					...arg,
					input: current
				}), node.opts);
			} else if (node.kind === "sleep") await ctx.sleep(node.duration);
			else if (node.kind === "signal") {
				const payload = await ctx.signal(node.name, node.opts);
				channel = node.merge ? node.merge(channel, payload) : payload;
			} else while (!node.until(channel)) await exec(node.nodes);
		};
		await exec(nodes);
		return outputFn ? outputFn({ input: channel }) : channel;
	};
	return {
		name: state.name,
		version: state.version,
		input: state.input,
		nodes,
		body,
		signalSchemas: schemas.size > 0 ? schemas : void 0
	};
};
/**
* Returned by `.output(...)` — the only continuation it supports is `build()`,
* which finalizes a flow whose output type is the value returned by `output`.
*/
var TerminalFlowBuilder = class {
	/** @internal */ constructor(state) {
		this.state = state;
	}
	/** Finalize and return a {@link FlowDefinition} for `engine.register(...)`. */
	build() {
		return finalize(this.state);
	}
};
/**
* Fluent flow builder. Every method returns a NEW instance so chains never
* mutate one another. `Channel` tracks the value threaded between steps; `Out`
* is the contract-imposed upper bound on `.output(...)` (`unknown` — no bound —
* for `flow(name)`; the contract's output type for `flow(contract)`).
*/
var FlowBuilder = class FlowBuilder {
	/** @internal */ constructor(state) {
		this.state = state;
	}
	withState(state) {
		return new FlowBuilder(state);
	}
	append(node) {
		return this.withState({
			...this.state,
			nodes: [...this.state.nodes, node]
		});
	}
	/** Set the schema version. Bump when you reshape the body; must not regress. */
	version(version) {
		if (!Number.isInteger(version) || version < 1) throw new Error(`flow("${this.state.name}").version: must be a positive integer, got ${version}`);
		if (version < this.state.version) throw new Error(`flow("${this.state.name}").version: must not regress (${this.state.version} → ${version})`);
		return this.withState({
			...this.state,
			version
		});
	}
	/** Attach a Standard Schema validator for the run input. Resets the channel type to the input. */
	input(schema) {
		return this.withState({
			...this.state,
			input: schema
		});
	}
	/** Append a memoized step. Its return value becomes the next channel value. */
	step(name, fn, opts) {
		return this.append({
			kind: "step",
			name,
			fn,
			opts
		});
	}
	/** Append a sleep — pauses the run until `duration` elapses. Channel is unchanged. */
	sleep(duration) {
		return this.append({
			kind: "sleep",
			duration
		});
	}
	/** Append a loop. The sub-builder's chain is executed until `opts.until(channel)` is `true`. */
	loop(opts, body) {
		const sub = body(new FlowBuilder({
			name: this.state.name,
			version: this.state.version,
			nodes: []
		}));
		return this.append({
			kind: "loop",
			until: opts.until,
			nodes: sub.state.nodes
		});
	}
	signal(name, opts, merge) {
		return this.append({
			kind: "signal",
			name,
			opts,
			merge
		});
	}
	/**
	* Set a final transform run on the channel value before the run completes.
	* For a contract-seeded flow the returned value is constrained to the
	* contract's output type (`O2 extends Out`); for `flow(name)` it is inferred.
	*/
	output(fn) {
		return new TerminalFlowBuilder({
			...this.state,
			outputFn: fn
		});
	}
	/** Finalize and return a {@link FlowDefinition} for `engine.register(...)`. */
	build() {
		return finalize(this.state);
	}
};
function flow(arg) {
	if (typeof arg === "string") return new FlowBuilder({
		name: arg,
		version: 1,
		nodes: []
	});
	return new FlowBuilder({
		name: arg.name,
		version: arg.version,
		input: arg.input,
		nodes: []
	});
}

//#endregion
//#region src/builder/contract.ts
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
const defineContract = (contract) => contract;

//#endregion
//#region src/storage/setup.ts
const here = dirname(fileURLToPath(import.meta.url));
const splitStatements = (source) => source.split("--> statement-breakpoint").map((s) => s.trim()).filter((s) => s.length > 0);
/**
* Apply the `workflow.*` schema by executing the bundled migration.
* Idempotent: the SQL uses `IF NOT EXISTS` everywhere.
*/
const applyFlowSchema = async (db) => {
	const source = readFileSync(locateShippedAsset(here, "../migrations/0000_init.sql", "../../migrations/0000_init.sql"), "utf8");
	for (const stmt of splitStatements(source)) await db.execute(sql.raw(stmt));
};
/** Drop the entire `workflow` schema. Destructive — meant for test teardown. */
const dropFlowSchema = async (db) => {
	await db.execute(sql`DROP SCHEMA IF EXISTS "workflow" CASCADE`);
};

//#endregion
export { EVENT_TYPES, FLOW_ERROR_CODES, FlowRuntimeError, FlowSuspend, RUN_STATUSES, STEP_STATUSES, applyFlowSchema, consoleLogger, createEngine, defineContract, defineFlow, dropFlowSchema, flow, flowError, isSuspend, toFlowError };
//# sourceMappingURL=index.js.map