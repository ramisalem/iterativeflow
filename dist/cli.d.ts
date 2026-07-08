#!/usr/bin/env node
//#region src/cli.d.ts
interface GenArgs {
  out: string;
  force: boolean;
  help: boolean;
}
/** @internal */
declare const parseGenArgs: (argv: ReadonlyArray<string>) => GenArgs;
interface RunOpts {
  cwd?: string;
  stdout?: {
    write(s: string): void;
  };
  stderr?: {
    write(s: string): void;
  };
  here?: string;
}
/** @internal */
declare const runGenerateSchema: (argv: ReadonlyArray<string>, {
  cwd,
  stdout,
  stderr,
  here
}?: RunOpts) => number;
//#endregion
export { parseGenArgs, runGenerateSchema };
//# sourceMappingURL=cli.d.ts.map