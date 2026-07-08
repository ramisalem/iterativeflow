//#region src/storage/drizzle/types.ts
/**
* Normalize `db.execute()` result. `node-postgres` returns `{ rows }`;
* `postgres-js` and some drizzle 1.x drivers return an array directly.
*
* @internal
*/
const rowsOf = (result) => {
	const r = result;
	return Array.isArray(r) ? r : r.rows ?? [];
};
/** @internal */
const noopEnqueue = async () => {};
/** @internal */
const RESUMABLE = [
	"pending",
	"sleeping",
	"awaiting_signal",
	"retrying",
	"running"
];
/** @internal */
const TERMINAL = [
	"done",
	"failed",
	"canceled"
];

//#endregion
export { rowsOf as i, TERMINAL as n, noopEnqueue as r, RESUMABLE as t };
//# sourceMappingURL=types-BVAd7zM6.js.map