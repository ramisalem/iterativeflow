import { d as FlowTables, s as DefaultFlowTables } from "./index-B6x2P-pR.js";
import { t as Engine } from "./engine-DFYSaQ93.js";

//#region src/dashboard/handler.d.ts
/** Options for {@link createFlowsDashboard}. */
interface FlowsDashboardOpts<T extends FlowTables = DefaultFlowTables> {
  /**
   * The engine whose runs the dashboard shows. A `createEngine(...)` instance
   * is inert until `listen()` — passing one here never starts a worker, so an
   * API/web process can host the dashboard without consuming the queue.
   */
  engine: Engine<T>;
  /**
   * Max serialized characters for any JSON payload (run input/output, step
   * results, signal payloads) sent to the browser. Larger values are cut to a
   * preview and flagged `truncated`. Default 20 000.
   */
  jsonCap?: number;
}
/**
 * A mounted dashboard. `fetch` is a WHATWG `Request => Response` handler:
 * wire it to a Next.js route handler, `app.mount(...)` in Hono, or any
 * framework that speaks fetch. The handler serves both the JSON API (paths
 * containing `/api/`) and the single-page UI (any other GET).
 *
 * The dashboard performs NO authentication — mount it behind your own.
 */
interface FlowsDashboard {
  fetch: (req: Request) => Promise<Response>;
}
/**
 * A JSON value serialized for display. `preview` is pretty-printed JSON,
 * cut at the configured cap; `truncated` says whether anything was cut;
 * `size` is the full serialized length.
 */
interface CappedJson {
  preview: string;
  truncated: boolean;
  size: number;
}
/**
 * Create a mountable flows dashboard for an engine. Consumes only the public
 * Engine API (`listRuns`, `status`, `health`, `cancel`, `retry`) — no direct
 * table access — so it works against any deployment the engine works against.
 */
declare const createFlowsDashboard: <T extends FlowTables = DefaultFlowTables>(opts: FlowsDashboardOpts<T>) => FlowsDashboard;
//#endregion
export { CappedJson, FlowsDashboard, FlowsDashboardOpts, createFlowsDashboard };
//# sourceMappingURL=dashboard.d.ts.map