import { t as locateShippedAsset } from "./asset-locate-DnP8lLaE.js";
import { r as RUN_STATUSES } from "./schema-CmMfRtHP.js";
import { readFileSync } from "node:fs";
import { dirname } from "node:path";
import { fileURLToPath } from "node:url";

//#region src/dashboard/handler.ts
const here = dirname(fileURLToPath(import.meta.url));
const JSON_HEADERS = {
	"content-type": "application/json; charset=utf-8",
	"cache-control": "no-store"
};
const json = (status, body) => new Response(JSON.stringify(body), {
	status,
	headers: JSON_HEADERS
});
const capJson = (value, cap) => {
	if (value === null || value === void 0) return null;
	let str;
	try {
		str = JSON.stringify(value, null, 2) ?? String(value);
	} catch {
		str = String(value);
	}
	return {
		preview: str.length > cap ? str.slice(0, cap) : str,
		truncated: str.length > cap,
		size: str.length
	};
};
const errorSummary = (error) => error ? {
	code: error.code,
	message: error.message
} : null;
/** List rows drop `input`/`output` (arbitrarily large jsonb) and error stacks. */
const toListItem = (row) => ({
	id: row.id,
	name: row.name,
	version: row.version,
	status: row.status,
	attempts: row.attempts,
	tags: row.tags,
	parentRunId: row.parentRunId,
	error: errorSummary(row.error),
	createdAt: row.createdAt,
	startedAt: row.startedAt,
	completedAt: row.completedAt,
	updatedAt: row.updatedAt
});
const toDetail = (run, steps, timers, signals, cap) => ({
	run: {
		...toListItem(run),
		parentCursorKey: run.parentCursorKey,
		idempotencyKey: run.idempotencyKey,
		input: capJson(run.input, cap),
		output: capJson(run.output, cap),
		error: run.error ?? null
	},
	steps: steps.map((s) => ({
		cursorKey: s.cursorKey,
		status: s.status,
		attempts: s.attempts,
		startedAt: s.startedAt,
		completedAt: s.completedAt,
		result: capJson(s.result, cap),
		error: errorSummary(s.error)
	})),
	timers: timers.map((t) => ({
		cursorKey: t.cursorKey,
		fireAt: t.fireAt,
		firedAt: t.firedAt
	})),
	signals: signals.map((s) => ({
		cursorKey: s.cursorKey,
		delivered: s.delivered,
		createdAt: s.createdAt,
		deliveredAt: s.deliveredAt,
		expiresAt: s.expiresAt,
		payload: capJson(s.payload, cap)
	}))
});
const MAX_LIST_LIMIT = 500;
const parseListQuery = (params) => {
	const opts = {};
	const name = params.get("name");
	if (name) opts.name = name;
	const tag = params.get("tag");
	if (tag) opts.tag = tag;
	const status = params.get("status");
	if (status) {
		const statuses = [];
		for (const raw of status.split(",")) {
			const candidate = raw.trim();
			if (!candidate) continue;
			if (!RUN_STATUSES.includes(candidate)) return { error: `invalid status: ${candidate}` };
			statuses.push(candidate);
		}
		if (statuses.length > 0) opts.status = statuses;
	}
	for (const key of ["since", "until"]) {
		const raw = params.get(key);
		if (!raw) continue;
		const date = new Date(raw);
		if (Number.isNaN(date.getTime())) return { error: `invalid ${key}: ${raw}` };
		opts[key] = date;
	}
	const limit = params.get("limit");
	if (limit) {
		const parsed = Number(limit);
		if (!Number.isInteger(parsed) || parsed < 1 || parsed > MAX_LIST_LIMIT) return { error: `invalid limit: ${limit} (1..${MAX_LIST_LIMIT})` };
		opts.limit = parsed;
	}
	const cursorCreatedAt = params.get("cursorCreatedAt");
	const cursorId = params.get("cursorId");
	if (cursorCreatedAt === null !== (cursorId === null)) return { error: "cursorCreatedAt and cursorId must be provided together" };
	if (cursorCreatedAt !== null && cursorId !== null) {
		const createdAt = new Date(cursorCreatedAt);
		if (Number.isNaN(createdAt.getTime())) return { error: `invalid cursorCreatedAt: ${cursorCreatedAt}` };
		opts.cursor = {
			createdAt,
			id: cursorId
		};
	}
	return { opts };
};
const isJsonRequest = (req) => (req.headers.get("content-type") ?? "").toLowerCase().startsWith("application/json");
/**
* Create a mountable flows dashboard for an engine. Consumes only the public
* Engine API (`listRuns`, `status`, `health`, `cancel`, `retry`) — no direct
* table access — so it works against any deployment the engine works against.
* If the host also passes `crons`, the dashboard lists them and can trigger
* one on demand; those specs are host-supplied, not read from `engine`.
*/
const createFlowsDashboard = (opts) => {
	const { engine } = opts;
	const cap = opts.jsonCap ?? 2e4;
	const crons = opts.crons ?? [];
	let htmlSource;
	const loadHtml = () => {
		htmlSource ??= readFileSync(locateShippedAsset(here, "dashboard.html", "index.html"), "utf8");
		return htmlSource;
	};
	const htmlResponse = (pathname) => {
		const basePath = pathname.endsWith("/") ? pathname : `${pathname}/`;
		const body = loadHtml().replace("<base href=\"./\">", `<base href="${basePath}">`);
		return new Response(body, {
			status: 200,
			headers: {
				"content-type": "text/html; charset=utf-8",
				"cache-control": "no-store"
			}
		});
	};
	const getRuns = async (params) => {
		const { opts: listOpts, error } = parseListQuery(params);
		if (error) return json(400, { error });
		const page = await engine.listRuns(listOpts);
		return json(200, {
			runs: page.runs.map(toListItem),
			next: page.next ?? null
		});
	};
	const getRun = async (runId) => {
		const detail = await engine.status(runId);
		if (!detail) return json(404, { error: "run not found" });
		return json(200, toDetail(detail.run, detail.steps, detail.timers, detail.signals, cap));
	};
	const postCancel = async (req, runId) => {
		let reason;
		try {
			const body = await req.json();
			if (typeof body?.reason === "string" && body.reason.length > 0) reason = body.reason;
		} catch {}
		await engine.cancel(runId, reason);
		return json(200, { ok: true });
	};
	const postRetry = async (runId) => {
		const result = await engine.retry(runId);
		switch (result.kind) {
			case "queued": return json(200, result);
			case "missing": return json(404, {
				...result,
				error: "run not found"
			});
			case "not_failed": return json(409, {
				...result,
				error: `run is ${result.status}, only failed runs retry`
			});
		}
	};
	const getCrons = () => json(200, { crons: crons.map((c) => ({
		name: c.name,
		schedule: c.schedule,
		timezone: c.timezone ?? "UTC",
		overlap: c.overlap ?? "skip",
		jitterMs: c.jitterMs ?? 0,
		backfillPeriod: c.backfillPeriod ?? 0
	})) });
	const postCronRun = async (name) => {
		const spec = crons.find((c) => c.name === name);
		if (!spec) return json(404, { error: "cron not found" });
		return json(200, {
			ok: true,
			result: capJson(await spec.run(), cap)
		});
	};
	const handleApi = async (req, segments) => {
		const method = req.method.toUpperCase();
		if (segments.length === 1 && segments[0] === "health") {
			if (method !== "GET") return json(405, { error: "method not allowed" });
			return json(200, await engine.health());
		}
		if (segments[0] === "runs") {
			if (segments.length === 1) {
				if (method !== "GET") return json(405, { error: "method not allowed" });
				return getRuns(new URL(req.url).searchParams);
			}
			const runId = segments[1];
			if (segments.length === 2) {
				if (method !== "GET") return json(405, { error: "method not allowed" });
				return getRun(runId);
			}
			if (segments.length === 3 && (segments[2] === "cancel" || segments[2] === "retry")) {
				if (method !== "POST") return json(405, { error: "method not allowed" });
				if (!isJsonRequest(req)) return json(415, { error: "content-type must be application/json" });
				return segments[2] === "cancel" ? postCancel(req, runId) : postRetry(runId);
			}
		}
		if (segments[0] === "crons") {
			if (segments.length === 1) {
				if (method !== "GET") return json(405, { error: "method not allowed" });
				return getCrons();
			}
			if (segments.length === 3 && segments[2] === "run") {
				if (method !== "POST") return json(405, { error: "method not allowed" });
				if (!isJsonRequest(req)) return json(415, { error: "content-type must be application/json" });
				return postCronRun(segments[1]);
			}
		}
		return json(404, { error: "not found" });
	};
	const fetchHandler = async (req) => {
		const url = new URL(req.url);
		const apiIdx = url.pathname.lastIndexOf("/api/");
		if (apiIdx !== -1) {
			const segments = url.pathname.slice(apiIdx + 5).split("/").filter((s) => s.length > 0).map(decodeURIComponent);
			if (segments.length > 0) try {
				return await handleApi(req, segments);
			} catch (err) {
				return json(500, { error: err instanceof Error ? err.message : String(err) });
			}
		}
		if (req.method.toUpperCase() !== "GET") return json(405, { error: "method not allowed" });
		return htmlResponse(url.pathname);
	};
	return { fetch: fetchHandler };
};

//#endregion
export { createFlowsDashboard };
//# sourceMappingURL=dashboard.js.map