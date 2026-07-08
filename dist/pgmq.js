import { i as rowsOf } from "./types-BVAd7zM6.js";
import { sql } from "drizzle-orm";

//#region src/adapters/pgmq/pgmq.ts
const DEFAULT_QUEUE = "iterativeflow_wakes";
const DEFAULT_VT_SECONDS = 60;
const DEFAULT_QTY = 100;
/**
* Create the pgmq queue (run once at deploy). Requires the `pgmq` extension:
* `CREATE EXTENSION pgmq;`. Safe to call repeatedly — `pgmq.create` is a no-op
* when the queue already exists.
*/
const createPgmqQueue = async (db, opts) => {
	await db.execute(sql`SELECT pgmq.create((${opts?.queue ?? DEFAULT_QUEUE})::text)`);
};
const delaySeconds = (runAt) => runAt ? Math.max(0, Math.ceil((runAt.getTime() - Date.now()) / 1e3)) : 0;
/**
* A {@link TxEnqueue} that records a wake as a pgmq message instead of a graphile
* job. Runs inside the run's suspend/start transaction, so the wake commits
* atomically with the run state. A `run_at` in the future becomes a pgmq
* `delay`, so the message stays invisible until the wake is due.
*/
const createPgmqEnqueue = (opts) => {
	const queue = opts?.queue ?? DEFAULT_QUEUE;
	return async (tx, job, enqueueOpts) => {
		await tx.execute(sql`
      SELECT pgmq.send(
        (${queue})::text,
        ${sql`json_build_object('runId', ${job.runId}::text)::jsonb`},
        (${delaySeconds(enqueueOpts?.runAt)})::integer
      )
    `);
	};
};
/**
* One serverless tick over pgmq: read every visible wake, advance each run with
* `engine.handleRun`, and delete the message on success. A message whose
* `handleRun` throws is left to reappear after the visibility timeout —
* `handleRun`'s claim makes the redelivery idempotent.
*/
const drainAndRunPgmq = async (engine, db, opts) => {
	const queue = opts?.queue ?? DEFAULT_QUEUE;
	const messages = rowsOf(await db.execute(sql`
    SELECT msg_id, message FROM pgmq.read(
      (${queue})::text,
      (${opts?.vt ?? DEFAULT_VT_SECONDS})::integer,
      (${opts?.qty ?? DEFAULT_QTY})::integer
    )
  `));
	const ran = [];
	for (const m of messages) {
		try {
			await engine.handleRun(m.message.runId);
		} catch {
			continue;
		}
		await db.execute(sql`SELECT pgmq.delete((${queue})::text, (${m.msg_id})::bigint)`);
		ran.push(m.message.runId);
	}
	return { ran };
};

//#endregion
export { createPgmqEnqueue, createPgmqQueue, drainAndRunPgmq };
//# sourceMappingURL=pgmq.js.map