import { existsSync } from "node:fs";
import { resolve } from "node:path";

//#region src/util/asset-locate.ts
/**
* Find a build-time asset on disk. Looks first at the shipped path next to
* the calling module (production), then at the repo-source path (dev/tests).
* Throws if neither exists.
*
* @internal
*/
const locateShippedAsset = (here, distName, srcRelPath) => {
	const candidates = [resolve(here, distName), resolve(here, srcRelPath)];
	for (const candidate of candidates) if (existsSync(candidate)) return candidate;
	throw new Error(`iterativeflow: asset not found. Looked in:\n  ${candidates.join("\n  ")}`);
};

//#endregion
export { locateShippedAsset as t };
//# sourceMappingURL=asset-locate-DnP8lLaE.js.map