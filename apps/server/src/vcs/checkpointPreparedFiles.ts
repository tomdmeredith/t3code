// oxlint-disable effecttsgo/node-builtin-import -- Git index stat data needs bigint lstat, which FileSystem lacks.
import * as NodeCrypto from "node:crypto";
import * as NodeFSP from "node:fs/promises";

import * as Clock from "effect/Clock";
import * as Effect from "effect/Effect";
import type * as FileSystem from "effect/FileSystem";
import * as Option from "effect/Option";
import type * as Path from "effect/Path";
import * as Schema from "effect/Schema";

import type { VcsError } from "@t3tools/contracts/vcs";
import { quoteGitPatchPath } from "@t3tools/shared/gitPatchPath";

import {
  gitBool,
  lastConfigValue,
  type make as makeCaptureIndexes,
} from "./checkpointCaptureIndex.ts";
import {
  forgetEntryStat,
  IN_PROCESS_INDEX_MAX_BYTES,
  indexEntryMatches,
  indexEntryStat,
  indexEntryTimes,
  readIndexEntries,
  writeIndexEntries,
  type IndexEntry,
} from "./gitIndexStat.ts";
import type * as VcsDriver from "./VcsDriver.ts";
import * as VcsProcess from "./VcsProcess.ts";

/**
 * Untracked files a background job stored after `git add` ran out of time, one list per folder.
 * Every capture starts from the index it always did; a file on the list only spares `git add` the
 * reading, and only while a first `git add` would store it the same way. Anything else is left out.
 */
const DIRECTORY = "t3-checkpoint-prepared-files";
const IDLE_MS = 14 * 24 * 60 * 60 * 1000;
const MAX_FOLDERS = 32;
const LIST_MAX_OUTPUT_BYTES = 16 * 1024 * 1024;
const STAT_BATCH = 512;
const HASH_MAX_SKIPPED = 64;
const REGULAR = 0o100644;
const EXECUTABLE = 0o100755;

const operation = VcsProcess.CHECKPOINT_CAPTURE_OPERATION;

const HeaderJson = Schema.fromJsonString(
  Schema.Struct({
    /** Epoch seconds when the job read its first file, rounded down. */
    startedAt: Schema.Number,
    rules: Schema.String,
  }),
);
const decodeHeader = Schema.decodeEffect(HeaderJson);
const encodeHeader = Schema.encodeEffect(HeaderJson);

class PreparedFilesError extends Schema.TaggedError<PreparedFilesError>()("PreparedFilesError", {
  cause: Schema.Defect(),
}) {}

const readFiles = <A>(read: () => Promise<A>) =>
  Effect.tryPromise({ try: read, catch: (cause) => new PreparedFilesError({ cause }) });

/** A folder's capture, on the scratch index its `git add` will use. */
export interface Capture {
  readonly cwd: string;
  readonly gitCommonDir: string;
  readonly topLevel: string;
  readonly prefix: string;
  readonly excludePaths: ReadonlyArray<string>;
  readonly head: string;
  readonly indexFile: string;
  readonly env: NodeJS.ProcessEnv;
  readonly indexConfig: ReadonlyArray<string>;
  readonly hostEnv: NodeJS.ProcessEnv;
  /** Git's conversion config as it is now. */
  readonly readConfig: Effect.Effect<string, VcsError>;
}

const parentsOf = (entryPath: string) => {
  const parents: string[] = [];
  for (let end = entryPath.indexOf("/"); end !== -1; end = entryPath.indexOf("/", end + 1)) {
    parents.push(entryPath.slice(0, end));
  }
  return parents;
};

const foldersOf = (entries: ReadonlyArray<IndexEntry>) =>
  new Set(["", ...entries.flatMap((entry) => parentsOf(entry.path))]);

// Git's core.ignorecase folds ASCII letters only.
const foldCase = (value: string) => value.replace(/[A-Z]/g, (letter) => letter.toLowerCase());

const isMissing = (error: unknown) =>
  error instanceof Error &&
  "code" in error &&
  (error.code === "ENOENT" || error.code === "ENOTDIR");

const lstat = (file: string) =>
  NodeFSP.lstat(file, { bigint: true }).catch((error: unknown) => {
    if (isMissing(error)) return undefined;
    throw error;
  });

const sameBytes = (left: Uint8Array | undefined, right: Uint8Array) =>
  left !== undefined && Buffer.compare(left, right) === 0;

export const make = (
  execute: VcsDriver.VcsDriver["Service"]["execute"],
  fileSystem: FileSystem.FileSystem,
  path: Path.Path,
  captureIndexes: ReturnType<typeof makeCaptureIndexes>,
) => {
  const listFile = (capture: Pick<Capture, "gitCommonDir" | "cwd">) =>
    path.join(
      capture.gitCommonDir,
      DIRECTORY,
      NodeCrypto.createHash("sha1").update(capture.cwd).digest("hex"),
    );

  const git = (
    capture: Capture,
    args: ReadonlyArray<string>,
    options: { readonly stdin?: string; readonly allowNonZeroExit?: true } = {},
  ) =>
    execute({
      operation,
      cwd: capture.topLevel,
      args: [...capture.indexConfig, ...args],
      env: capture.env,
      maxOutputBytes: LIST_MAX_OUTPUT_BYTES,
      outputMode: "error",
      ...options,
    }).pipe(Effect.map((result) => result.stdout));

  /** What Git says of each object name, in order. Names hold no newline. */
  const describeObjects = (capture: Capture, format: string, names: ReadonlyArray<string>) =>
    names.length === 0
      ? Effect.succeed([])
      : git(capture, ["cat-file", `--batch-check=${format}`], {
          stdin: `${names.join("\n")}\n`,
        }).pipe(Effect.map((stdout) => stdout.split("\n").slice(0, names.length)));

  /** The paths in the scratch index that HEAD does not track. */
  const untrackedPaths = (capture: Capture) =>
    git(capture, [
      "diff-index",
      "--cached",
      "--name-only",
      "-z",
      "--no-renames",
      "--diff-filter=A",
      capture.head,
    ]).pipe(Effect.map((stdout) => new Set(stdout.split("\0"))));

  /** The entries of the scratch index, which keeps its time. Null when only Git can read it. */
  const readScratchIndex = Effect.fnUntraced(function* (capture: Capture) {
    const { indexFile } = capture;
    const { mtime } = yield* fileSystem.stat(indexFile);
    const time = Option.isSome(mtime) ? Math.floor(mtime.value.getTime() / 1000) : 0;
    if (time <= 0) return null;
    const read = Effect.gen(function* () {
      if ((yield* fileSystem.stat(indexFile)).size > IN_PROCESS_INDEX_MAX_BYTES) return null;
      return readIndexEntries(yield* fileSystem.readFile(indexFile));
    });
    const entries = yield* read;
    if (entries !== null) return { entries, time };
    // Git's racy check reads the index's time, which writing it again advances.
    yield* git(capture, [
      "-c",
      "index.skipHash=false",
      "update-index",
      "--index-version",
      "2",
      "--force-write-index",
    ]).pipe(Effect.ensuring(fileSystem.utimes(indexFile, time, time).pipe(Effect.ignore)));
    const rewritten = yield* read;
    return rewritten === null ? null : { entries: rewritten, time };
  });

  /**
   * Everything outside a file that decides what a first `git add` stores for it: conversion config,
   * and the contents of each attribute file Git reads for the folders above it, ignored ones too.
   */
  const readRules = Effect.fn("GitVcsDriver.checkpoints.readConversionRules")(function* (
    capture: Capture,
    folders: ReadonlySet<string>,
  ) {
    const config = yield* capture.readConfig;
    if (lastConfigValue(config, "attr.tree") !== undefined || capture.hostEnv.GIT_ATTR_SOURCE) {
      return yield* new PreparedFilesError({ cause: "Git reads attributes from a commit" });
    }
    const digest = (file: string) =>
      NodeFSP.readFile(file).then(
        (bytes) => NodeCrypto.createHash("sha1").update(bytes).digest("hex"),
        (error: unknown) => {
          if (isMissing(error)) return undefined;
          throw error;
        },
      );
    // Fails before Git 2.41, which reads a system file without saying where.
    const system = (yield* git(capture, ["var", "GIT_ATTR_SYSTEM"])).trim();
    const outside = yield* Effect.forEach(
      [...(yield* captureIndexes.outsideAttributeFiles({ ...capture, config })), system].filter(
        (file) => file !== "",
      ),
      (file) => readFiles(async () => `${file}\0${(await digest(file)) ?? ""}`),
    );
    const inside = yield* Effect.forEach(
      folders,
      (folder) =>
        readFiles(async () => {
          const name = folder === "" ? ".gitattributes" : `${folder}/.gitattributes`;
          const file = `${capture.topLevel}/${name}`;
          const info = await lstat(file);
          return {
            folder,
            name,
            // Git does not follow a link here, but once staged it reads the link's text as rules.
            digest: info?.isSymbolicLink()
              ? `link ${await NodeFSP.readlink(file)}`
              : info?.isFile()
                ? await digest(file)
                : undefined,
          };
        }),
      { concurrency: 64 },
    );
    // Git falls back to the tracked version of an attribute file that is gone from disk.
    const gone = inside.filter((rule) => rule.digest === undefined);
    const tracked = yield* describeObjects(
      capture,
      "%(objectname)",
      gone.map((rule) => `${capture.head}:${rule.name}`),
    );
    const deleted = new Map(
      gone.flatMap(({ folder }, index) =>
        /^[0-9a-f]+$/.test(tracked[index] ?? "") ? [[folder, `deleted ${tracked[index]}`]] : [],
      ),
    );
    const rules = inside.flatMap(({ folder, digest }) => {
      const rule = digest ?? deleted.get(folder);
      return rule === undefined ? [] : [{ folder, rule }];
    });
    return (relevant: ReadonlySet<string>) =>
      JSON.stringify([config, outside, rules.filter(({ folder }) => relevant.has(folder))]);
  });

  /** The blob a first `git add` would store for each path, undefined where it cannot be read. */
  const hashAsNew = Effect.fn("GitVcsDriver.checkpoints.hashPreparedFiles")(function* (
    capture: Capture,
    paths: ReadonlyArray<string>,
    timeoutMs: number,
  ) {
    const hashes: Array<string | undefined> = [];
    for (let skipped = 0; hashes.length < paths.length; skipped++) {
      if (skipped > HASH_MAX_SKIPPED) break;
      const rest = paths.slice(hashes.length);
      const { stdout } = yield* execute({
        operation,
        cwd: capture.topLevel,
        args: ["hash-object", "--stdin-paths"],
        // Git keeps the line endings of the version in an index, and a first add finds none.
        env: { ...capture.env, GIT_INDEX_FILE: `${capture.indexFile}.none` },
        stdin: `${rest.map(quoteGitPatchPath).join("\n")}\n`,
        // It stops at a file that was deleted meanwhile or cannot be read.
        allowNonZeroExit: true,
        timeoutMs,
        maxOutputBytes: LIST_MAX_OUTPUT_BYTES,
        outputMode: "error",
      });
      hashes.push(...stdout.split("\n").filter((hash) => hash !== ""));
      if (hashes.length < paths.length) hashes.push(undefined);
    }
    return hashes;
  });

  /**
   * The time on the disk a capture reads, for `save`. Undefined when that disk does not date a
   * change to a file's stat data, or shares no clock with the folder.
   */
  const startClock = (cwd: string, scratch: string) =>
    readFiles(async () => {
      const probe = path.join(scratch, "t3-clock");
      await NodeFSP.writeFile(probe, "");
      await NodeFSP.link(probe, `${probe}-link`);
      await NodeFSP.utimes(probe, 1, 1);
      const stat = indexEntryStat(await NodeFSP.lstat(probe, { bigint: true }));
      const folder = indexEntryStat(await NodeFSP.lstat(cwd, { bigint: true }));
      if (stat.dev !== folder.dev || stat.ctimeSeconds <= stat.mtimeSeconds) return undefined;
      return { dev: stat.dev, seconds: stat.ctimeSeconds, nanoseconds: stat.ctimeNanoseconds };
    }).pipe(Effect.orElseSucceed(() => undefined));

  /** Lists the untracked files in a job's index whose entry a first `git add` would write too. */
  const save = Effect.fn("GitVcsDriver.checkpoints.savePreparedFiles")(
    function* (
      capture: Capture,
      clock: { readonly dev: number; readonly seconds: number; readonly nanoseconds: number },
      timeoutMs: number,
    ) {
      const index = yield* readScratchIndex(capture);
      if (index === null) return;
      const untracked = yield* untrackedPaths(capture);
      const stored = index.entries.filter((entry) => {
        const times = indexEntryTimes(entry);
        return (
          untracked.has(entry.path) &&
          (entry.mode === REGULAR || entry.mode === EXECUTABLE) &&
          // Neither fits in what Git is asked below.
          !/[\n\uFFFD]/.test(entry.path) &&
          times.dev === clock.dev &&
          // Changed before the job began, so any change since then left another time.
          (times.changed.seconds < clock.seconds ||
            (times.changed.seconds === clock.seconds &&
              times.changed.nanoseconds < clock.nanoseconds))
        );
      });
      if (stored.length === 0) return;
      // Git reports no filter as one of these names.
      if (/\0filter\.(unspecified|unset)\./.test(yield* capture.readConfig)) return;
      const folders = foldersOf(stored);
      const before = yield* readRules(capture, folders);
      // A clean filter may store the same file differently next time.
      const filters = (yield* git(capture, ["check-attr", "--stdin", "-z", "filter"], {
        stdin: `${stored.map((entry) => entry.path).join("\0")}\0`,
      })).split("\0");
      const unfiltered = stored.filter((_, file) =>
        ["unspecified", "unset"].includes(filters[file * 3 + 2] ?? ""),
      );
      const hashes = yield* hashAsNew(
        capture,
        unfiltered.map((entry) => entry.path),
        timeoutMs,
      );
      const after = yield* readRules(capture, folders);
      if (before(folders) !== after(folders)) return;
      const proven = unfiltered.filter((entry, file) => entry.oid === hashes[file]);
      if (proven.length === 0) return;

      const file = listFile(capture);
      const root = path.dirname(file);
      yield* fileSystem.makeDirectory(root, { recursive: true });
      const header = yield* encodeHeader({
        startedAt: clock.seconds,
        rules: after(foldersOf(proven)),
      });
      // Named so that a crash leaves it to the sweep of old scratch indexes.
      const temporary = `${capture.indexFile}.list`;
      yield* fileSystem
        .writeFile(
          temporary,
          Buffer.concat([Buffer.from(`${header}\n`), writeIndexEntries(proven)]),
        )
        .pipe(
          Effect.andThen(fileSystem.rename(temporary, file)),
          Effect.onError(() => fileSystem.remove(temporary, { force: true }).pipe(Effect.ignore)),
        );
      yield* removeIdle(root, path.basename(file));
    },
    (effect) => Effect.ignore(effect),
  );

  const removeIdle = Effect.fnUntraced(function* (root: string, keep: string) {
    const now = yield* Clock.currentTimeMillis;
    const others = yield* Effect.forEach(
      (yield* fileSystem.readDirectory(root)).filter((entry) => entry !== keep),
      (entry) =>
        fileSystem.stat(path.join(root, entry)).pipe(
          Effect.map(({ mtime }) => ({
            entry,
            at: Option.match(mtime, { onNone: () => 0, onSome: (at) => at.getTime() }),
          })),
          Effect.orElseSucceed(() => ({ entry, at: 0 })),
        ),
    );
    yield* Effect.forEach(
      others
        .toSorted((left, right) => right.at - left.at)
        .filter(({ at }, index) => index >= MAX_FOLDERS - 1 || now - at > IDLE_MS),
      ({ entry }) => fileSystem.remove(path.join(root, entry), { force: true }),
      { discard: true },
    );
  });

  /**
   * Adds the folder's listed files to a scratch index, where a first `git add` would add them now.
   * Returns a check to run after staging, undefined when it changed nothing.
   */
  const lend = Effect.fn("GitVcsDriver.checkpoints.lendPreparedFiles")(
    function* (capture: Capture) {
      const file = listFile(capture);
      const saved = yield* fileSystem.readFile(file);
      const end = saved.indexOf(10);
      const header = yield* decodeHeader(Buffer.from(saved.subarray(0, end)).toString());
      const listed = readIndexEntries(saved.subarray(end + 1));
      if (listed === null) return undefined;
      const index = yield* readScratchIndex(capture);
      if (index === null) return undefined;
      const held = new Map(index.entries.map((entry) => [entry.path, entry]));
      const missing = listed.filter(
        (entry) => !sameBytes(held.get(entry.path)?.bytes, entry.bytes),
      );
      const config = yield* capture.readConfig;
      const configured = (key: string, otherwise: boolean) => {
        const value = lastConfigValue(config, key);
        return value === undefined ? otherwise : gitBool(value);
      };
      const trustsMode = configured("core.filemode", true);
      const unchanged = yield* readFiles(async () => {
        const entries: Array<IndexEntry> = [];
        for (let start = 0; start < missing.length; start += STAT_BATCH) {
          const batch = missing.slice(start, start + STAT_BATCH);
          const infos = await Promise.all(
            batch.map((entry) => lstat(`${capture.topLevel}/${entry.path}`)),
          );
          for (const [position, entry] of batch.entries()) {
            const info = infos[position];
            if (info === undefined || !info.isFile()) continue;
            const mode = trustsMode && (info.mode & 0o100n) !== 0n ? EXECUTABLE : REGULAR;
            if (entry.mode === mode && indexEntryMatches(entry, indexEntryStat(info)))
              entries.push(entry);
          }
        }
        // A folder can move with its files untouched and leave a link, behind which Git stages none.
        const links = new Set<string>();
        for (const folder of foldersOf(entries)) {
          if (!(await lstat(`${capture.topLevel}/${folder}`))?.isDirectory()) links.add(folder);
        }
        return entries.filter(
          (entry) => !parentsOf(entry.path).some((parent) => links.has(parent)),
        );
      });
      const staged = captureIndexes.stagedPaths(capture);
      if (unchanged.length === 0 || staged === undefined) return undefined;

      const folders = foldersOf(listed);
      const rulesHold = readRules(capture, folders).pipe(
        Effect.map((rules) => rules(folders) === header.rules),
        Effect.orElseSucceed(() => false),
      );
      if (!(yield* rulesHold)) return undefined;
      // A kept index holds untracked files too, some older than the list.
      const untracked = yield* untrackedPaths(capture);
      // Git converts by the entry it finds and spells a new file's folders by the entries around
      // it, so the index's own files come first wherever one of them has a say.
      const ignoreCase = configured("core.ignorecase", false);
      const spellings = new Map<string, string | null>();
      const heldFolders = new Set<string>();
      for (const entryPath of held.keys()) {
        const parents = parentsOf(entryPath);
        for (const parent of parents) heldFolders.add(parent);
        if (!ignoreCase) continue;
        for (const part of [entryPath, ...parents]) {
          const folded = foldCase(part);
          spellings.set(folded, (spellings.get(folded) ?? part) === part ? part : null);
        }
      }
      const isFree = ({ path: entryPath }: IndexEntry) => {
        const parents = parentsOf(entryPath);
        return (
          (!held.has(entryPath) || untracked.has(entryPath)) &&
          !heldFolders.has(entryPath) &&
          !parents.some((parent) => held.has(parent)) &&
          [entryPath, ...parents].every((part) => {
            const spelling = spellings.get(foldCase(part));
            return spelling === undefined || spelling === part;
          })
        );
      };
      const free = unchanged.filter((entry) => staged(entry.path) && isFree(entry));
      const paths = free.map((entry) => entry.path);
      const unstaged = yield* captureIndexes.noLongerStaged(capture.topLevel, paths, true);
      if (unstaged === undefined) return undefined;
      const respelled = yield* captureIndexes.respelled(capture.topLevel, paths, config, undefined);
      // Only refs keep objects from gc.
      const objects = yield* describeObjects(
        capture,
        "%(objecttype)",
        free.map((entry) => entry.oid),
      );
      const lent = new Map(
        free
          .filter(
            (entry, position) =>
              !unstaged.has(entry.path) &&
              !respelled.has(entry.path) &&
              objects[position] === "blob",
          )
          .map((entry) => [entry.path, entry]),
      );
      if (lent.size === 0) return undefined;

      // Git reads a file again when it is no older than the index. Dated after the listed files,
      // the index no longer says that of its own, so those lose their stat data instead.
      const time = Math.max(index.time, header.startedAt);
      const entries = index.entries
        .filter((entry) => !lent.has(entry.path))
        .map((entry) =>
          time > index.time && indexEntryTimes(entry).mtimeSeconds >= index.time
            ? forgetEntryStat(entry)
            : entry,
        );
      // Replaced, never written into: a kept index is a hard link to the saved one.
      const temporary = `${capture.indexFile}.lock`;
      yield* fileSystem
        .writeFile(temporary, writeIndexEntries([...entries, ...lent.values()]))
        .pipe(
          Effect.andThen(fileSystem.utimes(temporary, time, time)),
          Effect.andThen(fileSystem.rename(temporary, capture.indexFile)),
          Effect.onError(() => fileSystem.remove(temporary, { force: true }).pipe(Effect.ignore)),
        );
      const now = (yield* Clock.currentTimeMillis) / 1000;
      yield* fileSystem.utimes(file, now, now).pipe(Effect.ignore);
      return { rulesHold };
    },
    // Without the list, `git add` reads every file, as it does in any other folder.
    (effect) => Effect.orElseSucceed(effect, () => undefined),
  );

  return { startClock, save, lend };
};
