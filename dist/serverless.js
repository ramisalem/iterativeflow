import { t as ts } from "./sql-params-Brd29uY_.js";
import { i as rowsOf } from "./types-BVAd7zM6.js";
import { sql } from "drizzle-orm";

//#region src/adapters/serverless/dispatcher.ts
/**
* A {@link Dispatcher} with no resident poll loop. Serverless hosts drive runs
* by calling `engine.handleRun(runId)` from an HTTP route and `drainDueWakes`
* from a scheduled trigger, so `listen()` starts nothing. Provided so a
* serverless engine can still call `listen()`/`stop()` uniformly.
*/
const createServerlessDispatcher = () => {
	let started = false;
	return {
		async start() {
			started = true;
		},
		async stop() {
			started = false;
		},
		running: () => started
	};
};

//#endregion
//#region src/adapters/serverless/outbox.ts
const DEFAULT_TABLE = "iterativeflow_wake_outbox";
/**
* Create the wake-outbox table if it does not exist. Run once at deploy time
* (or from a migration). The table is the serverless queue: rows are inserted
* transactionally with a run's suspend/start and drained by an external trigger.
*/
const createWakeOutboxTable = async (db, opts) => {
	const name = opts?.table ?? DEFAULT_TABLE;
	const table = sql.identifier(name);
	await db.execute(sql`
    CREATE TABLE IF NOT EXISTS ${table} (
      run_id text PRIMARY KEY,
      run_at timestamptz NOT NULL DEFAULT now(),
      priority integer,
      enqueued_at timestamptz NOT NULL DEFAULT now()
    )
  `);
	await db.execute(sql`
    CREATE INDEX IF NOT EXISTS ${sql.identifier(`${name}_due_idx`)}
    ON ${table} (run_at)
  `);
};
/**
* A {@link TxEnqueue} that records a wake in the outbox instead of a graphile
* job. Runs inside the run's suspend/start transaction, so the wake commits
* atomically with the run state — no dual write. One row per run (`run_id` is
* the key); re-enqueueing a run replaces its `run_at`, mirroring graphile's
* `job_key` replace semantics.
*/
const createOutboxEnqueue = (opts) => {
	const table = sql.identifier(opts?.table ?? DEFAULT_TABLE);
	return async (tx, job, enqueueOpts) => {
		const runAt = enqueueOpts?.runAt ? ts(enqueueOpts.runAt) : sql`now()`;
		await tx.execute(sql`
      INSERT INTO ${table} (run_id, run_at, priority)
      VALUES (${job.runId}, ${runAt}, ${enqueueOpts?.priority ?? null})
      ON CONFLICT (run_id) DO UPDATE
        SET run_at = EXCLUDED.run_at, priority = EXCLUDED.priority, enqueued_at = now()
    `);
	};
};
/**
* Claim every run whose wake is due (`run_at <= now`) and remove it from the
* outbox, returning the run ids for the host to pass to `engine.handleRun`.
*
* Claim-by-delete: a crash between drain and `handleRun` leaves the run in a
* non-terminal `workflow.*` state, which the reconciler cron re-enqueues — that
* is the at-least-once recovery path, so the outbox itself stays simple.
* `handleRun`'s claim makes a double-drain harmless (the second attempt is lost).
*/
const drainDueWakes = async (db, opts) => {
	const table = sql.identifier(opts.table ?? DEFAULT_TABLE);
	return rowsOf(await db.execute(sql`
    DELETE FROM ${table}
    WHERE run_id IN (
      SELECT run_id FROM ${table}
      WHERE run_at <= ${ts(opts.now)}
      ORDER BY priority NULLS LAST, run_at
      LIMIT ${opts.limit ?? 100}
      FOR UPDATE SKIP LOCKED
    )
    RETURNING run_id
  `)).map((r) => r.run_id);
};

//#endregion
//#region src/adapters/serverless/runner.ts
/**
* One serverless tick: drain every due wake and advance each run once. Wire to a
* scheduled trigger (cron, queue consumer) that POSTs a `/drain` route. Runs
* sequentially; a host wanting parallelism can call `engine.handleRun` per id
* from {@link drainDueWakes} directly.
*/
const drainAndRun = async (engine, db, opts) => {
	const ids = await drainDueWakes(db, {
		...opts,
		now: opts?.now ?? /* @__PURE__ */ new Date()
	});
	for (const id of ids) await engine.handleRun(id);
	return { ran: ids };
};

//#endregion
export { createOutboxEnqueue, createServerlessDispatcher, createWakeOutboxTable, drainAndRun, drainDueWakes };
//# sourceMappingURL=serverless.js.map