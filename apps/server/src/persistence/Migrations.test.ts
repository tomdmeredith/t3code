import * as NodeWorkerThreads from "node:worker_threads";

import { assert, describe, it, vi } from "@effect/vitest";
import * as HostProcess from "@t3tools/shared/HostProcess";
import * as NodeSqliteClient from "@t3tools/shared/nodeSqliteClient";
import * as NodeServices from "@effect/platform-node/NodeServices";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Queue from "effect/Queue";
import * as TestClock from "effect/testing/TestClock";
import * as Exit from "effect/Exit";
import * as FileSystem from "effect/FileSystem";
import * as Path from "effect/Path";
import * as SqlClient from "effect/sql/SqlClient";
import * as Ref from "effect/Ref";
import * as Logger from "effect/Logger";
import * as Console from "effect/Console";
import * as Statement from "effect/sql/Statement";
import type * as Tracer from "effect/Tracer";
import * as NodeUtil from "node:util";
import * as SqlitePersistence from "./Sqlite.ts";
import type { DatabaseMigrationProgress as Progress } from "@t3tools/contracts/server";
import {
  databaseMigrationProgress,
  DATABASE_MIGRATION_PROGRESS_MESSAGE,
} from "@t3tools/shared/databaseMigrationLog";
import * as DatabaseMigrationProgress from "./DatabaseMigrationProgress.ts";

import { BUILD_MIGRATION_HEAD, migrationManifest, runMigrations } from "./Migrations.ts";

const v2Migrations = migrationManifest.filter(([id]) => id >= 55);
const newerMigrationId = BUILD_MIGRATION_HEAD + 1;

const history = Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;
  const rows = yield* sql<{ readonly migration_id: number; readonly name: string }>`
    SELECT migration_id, name FROM effect_sql_migrations ORDER BY migration_id
  `;
  return rows.map((row) => [row.migration_id, row.name] as const);
});

const v2TableCount = Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;
  const rows = yield* sql`
    SELECT name FROM sqlite_master WHERE type = 'table' AND name LIKE 'orchestration_v2_%'
  `;
  return rows.length;
});

describe("runMigrations", () => {
  it.effect("refuses to start when another migration took a V2 id", () =>
    Effect.gen(function* () {
      const sql = yield* SqlClient.SqlClient;
      yield* runMigrations({ toMigrationInclusive: 54 });
      yield* sql`
        INSERT INTO effect_sql_migrations (migration_id, name) VALUES (55, 'FutureMainMigration')
      `;
      const before = yield* history;

      assert.deepStrictEqual(yield* runMigrations({ toMigrationInclusive: 54 }), []);
      const exit = yield* Effect.exit(runMigrations());

      assert.isTrue(Exit.isFailure(exit));
      assert.include(String(exit), "55_OrchestrationV2 (recorded: FutureMainMigration)");
      assert.deepStrictEqual(yield* history, before);
      assert.strictEqual(yield* v2TableCount, 0);
    }).pipe(Effect.provide(NodeSqliteClient.layer({ filename: ":memory:" }))),
  );

  it.effect("upgrades a database at exactly 54, then rechecks it without a write lock", () =>
    Effect.gen(function* () {
      const sql = yield* SqlClient.SqlClient;
      yield* runMigrations({ toMigrationInclusive: 54 });
      const current = yield* Ref.make<Progress | null>(null);
      const steps: Array<Progress | null> = [];
      const loggedSteps: Array<Progress | null> = [];
      let output = "";
      const pretty = Logger.consolePretty({ mode: "tty", colors: false });
      const logger = Logger.make((options) => {
        pretty.log(options);
        if (String(options.message).startsWith(DATABASE_MIGRATION_PROGRESS_MESSAGE)) {
          steps.push(Ref.getUnsafe(current));
          loggedSteps.push(databaseMigrationProgress(output.slice(-4_000)));
        }
      });
      assert.deepStrictEqual(
        yield* runMigrations().pipe(
          Effect.provideService(DatabaseMigrationProgress.DatabaseMigrationProgress, { current }),
          Effect.provide(Logger.layer([logger], { mergeWithExisting: false })),
          Effect.provideService(Console.Console, {
            ...globalThis.console,
            log: (...args) => {
              output += `${NodeUtil.format(...args)}\n`;
            },
          }),
        ),
        v2Migrations,
      );
      assert.deepStrictEqual(
        steps.map((step) => step && { current: step.current, total: step.total }),
        v2Migrations.map((_, index) => ({ current: index + 1, total: v2Migrations.length })),
      );
      assert.isTrue(steps.some((step) => step?.long));
      assert.deepStrictEqual(loggedSteps, steps);
      assert.isNull(yield* Ref.get(current));
      assert.deepStrictEqual(
        yield* runMigrations().pipe(
          Effect.provideService(DatabaseMigrationProgress.DatabaseMigrationProgress, { current }),
        ),
        [],
      );
      assert.isNull(yield* Ref.get(current));
      assert.deepStrictEqual(yield* history, migrationManifest);
      assert.isAbove(yield* v2TableCount, 0);

      // query_only rejects BEGIN IMMEDIATE, which CLI startup would otherwise take on the live database.
      yield* sql`PRAGMA query_only = ON`;
      assert.deepStrictEqual(yield* runMigrations(), []);
      assert.deepStrictEqual(yield* history, migrationManifest);
    }).pipe(Effect.provide(NodeSqliteClient.layer({ filename: ":memory:" }))),
  );

  it.effect("keeps the migrations that finished before a later one failed", () =>
    Effect.gen(function* () {
      const sql = yield* SqlClient.SqlClient;
      yield* runMigrations({ toMigrationInclusive: 81 });
      yield* sql`CREATE TABLE orchestration_v2_projection_turn_item_counts (thread_id TEXT)`;

      const current = yield* Ref.make<Progress | null>(null);
      const exit = yield* Effect.exit(
        runMigrations().pipe(
          Effect.provideService(DatabaseMigrationProgress.DatabaseMigrationProgress, { current }),
        ),
      );

      assert.isTrue(Exit.isFailure(exit));
      assert.isNull(yield* Ref.get(current));
      assert.deepStrictEqual(
        yield* history,
        migrationManifest.filter(([id]) => id <= 84),
      );
    }).pipe(Effect.provide(NodeSqliteClient.layer({ filename: ":memory:" }))),
  );

  it.effect("rejects unknown migrations but permits a lower partial target", () =>
    Effect.gen(function* () {
      const sql = yield* SqlClient.SqlClient;
      yield* runMigrations();
      assert.deepStrictEqual(yield* runMigrations({ toMigrationInclusive: 55 }), []);
      yield* sql`
        INSERT INTO effect_sql_migrations (migration_id, name)
        VALUES (${newerMigrationId}, 'NewerV2Migration')
      `;

      const failure = yield* Effect.flip(runMigrations());
      assert.equal(failure._tag, "MigrationError");
      assert.include(failure.message, `${newerMigrationId}_NewerV2Migration`);
    }).pipe(Effect.provide(NodeSqliteClient.layer({ filename: ":memory:" }))),
  );

  it.effect("seeks one webhook task's claimed deliveries in delivery order", () =>
    Effect.gen(function* () {
      const sql = yield* SqlClient.SqlClient;
      yield* runMigrations();
      const rows = yield* sql<{ readonly detail: string }>`
        EXPLAIN QUERY PLAN
        SELECT delivery_id, task_json, request_json, state FROM scheduled_task_webhook_pending
        WHERE task_id = 'task' AND state IN ('dispatching', 'running', 'completed', 'failed')
        ORDER BY due_at, rowid LIMIT 1
      `;
      const details = rows.map((row) => row.detail);
      assert.isTrue(
        details.some(
          (detail) =>
            detail.includes("idx_webhook_pending_task_due") && detail.includes("task_id=?"),
        ),
        details.join("\n"),
      );
      assert.isFalse(
        details.some((detail) => detail.includes("TEMP B-TREE")),
        details.join("\n"),
      );
    }).pipe(Effect.provide(NodeSqliteClient.layer({ filename: ":memory:" }))),
  );

  it.effect("seeks the provider thread that owns a native id, past malformed payloads", () =>
    Effect.gen(function* () {
      const sql = yield* SqlClient.SqlClient;
      yield* runMigrations({ toMigrationInclusive: 163 });
      yield* sql`
        INSERT INTO orchestration_v2_projection_provider_threads
          (provider_thread_id, thread_id, provider, status, updated_at, payload_json, driver, provider_instance_id)
        VALUES
          ('owned', 'thread-a', 'codex', 'idle', '2026-01-01', '{"nativeThreadRef":{"nativeId":"n1"}}', 'codex', 'codex'),
          ('broken', 'thread-b', 'codex', 'idle', '2026-01-01', 'not json', 'codex', 'codex')
      `;
      yield* runMigrations();
      const rows = yield* sql<{ readonly detail: string }>`
        EXPLAIN QUERY PLAN
        SELECT 1 FROM orchestration_v2_projection_provider_threads
        WHERE driver = 'codex'
          AND provider_instance_id = 'codex'
          AND thread_id IS NOT 'thread-c'
          AND (
            CASE
              WHEN json_valid(payload_json) THEN json_extract(payload_json, '$.nativeThreadRef.nativeId')
            END
          ) = 'n1'
        LIMIT 1
      `;
      const details = rows.map((row) => row.detail).join("\n");
      assert.include(details, "orchestration_v2_projection_provider_threads_native_id_idx");
      assert.include(details, "<expr>=?");
    }).pipe(Effect.provide(NodeSqliteClient.layer({ filename: ":memory:" }))),
  );

  it.effect("strips image bytes stored before #49136 from tool rows with a viewedImagePath", () =>
    Effect.gen(function* () {
      const sql = yield* SqlClient.SqlClient;
      yield* runMigrations({ toMigrationInclusive: 131 });
      const data = "iVBORw0KGgo".padEnd(4096, "A");
      const payload = {
        id: "item-read",
        threadId: "thread-1",
        type: "dynamic_tool",
        status: "completed",
        toolName: "Read",
        viewedImagePath: "/repo/shot.png",
        input: { file_path: "/repo/shot.png" },
        output: {
          content: [{ type: "image", source: { type: "base64", data, media_type: "image/png" } }],
          structuredContent: { type: "image", file: { type: "image/png", sizeBytes: 3072 } },
        },
      };
      yield* sql`
        INSERT INTO orchestration_v2_projection_turn_items (
          turn_item_id, thread_id, ordinal, type, status, updated_at, payload_json
        )
        VALUES (
          'item-read', 'thread-1', 1, 'dynamic_tool', 'completed',
          '2026-12-01T00:00:00.000Z', ${JSON.stringify(payload)}
        )
      `;
      yield* sql`
        INSERT INTO orchestration_events (
          event_id, aggregate_kind, stream_id, stream_version, event_type, occurred_at,
          command_id, causation_event_id, correlation_id, actor_kind, payload_json, metadata_json,
          application_event_version
        )
        VALUES (
          'event-read', 'thread', 'thread-1', 0, 'turn-item.updated', '2026-12-01T00:00:00.000Z',
          NULL, NULL, NULL, 'provider', ${JSON.stringify(payload)}, '{}', 2
        )
      `;

      yield* runMigrations();

      const [row] = yield* sql<{ readonly payload_json: string }>`
        SELECT payload_json FROM orchestration_v2_projection_turn_items
        WHERE turn_item_id = 'item-read'
      `;
      const source = JSON.parse(row!.payload_json).output.content[0].source;
      assert.isUndefined(source.data);
      assert.strictEqual(source.sizeBytes, 3072);
      const [event] = yield* sql<{ readonly payload_json: string }>`
        SELECT payload_json FROM orchestration_events WHERE event_id = 'event-read'
      `;
      assert.deepStrictEqual(JSON.parse(event!.payload_json), JSON.parse(row!.payload_json));
    }).pipe(Effect.provide(NodeSqliteClient.layer({ filename: ":memory:" }))),
  );
});

// Upgrades a database from 164 the way the server opens it. Returns the tables whose rowid range a
// reader worker read, and the tables it then read payloads from.
const upgradeWithReadAhead = Effect.fn("upgradeWithReadAhead")(function* ({
  paddingMb = 128,
  memoryBytes = 2 ** 34,
  providerTurnRowid,
}: {
  readonly paddingMb?: number;
  readonly memoryBytes?: number;
  readonly providerTurnRowid?: string;
}) {
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const filename = path.join(yield* fs.makeTempDirectoryScoped(), "state.sqlite");
  yield* Effect.gen(function* () {
    const sql = yield* SqlClient.SqlClient;
    yield* sql`PRAGMA journal_mode = WAL`;
    yield* runMigrations({ toMigrationInclusive: 164 });
    const padding = paddingMb * 1024 * 1024;
    yield* sql`CREATE TABLE padding AS SELECT zeroblob(${padding}) AS bytes`;
    yield* sql`
      INSERT INTO orchestration_v2_projection_messages
        (message_id, thread_id, role, streaming, created_at, updated_at, payload_json)
      VALUES ('message', 'thread', 'user', 0, '', '', '{"text":"text"}')
    `;
    if (providerTurnRowid) {
      yield* sql.unsafe(`
        INSERT INTO orchestration_v2_projection_provider_turns
          (rowid, provider_turn_id, thread_id, provider_thread_id, node_id, ordinal, status, payload_json)
        VALUES (${providerTurnRowid}, 'turn', 'thread', 'provider', 'node', 1, 'completed', '{}')
      `);
    }
  }).pipe(Effect.provide(NodeSqliteClient.layer({ filename })));

  const statements: Array<{ readonly text: string; readonly span: Tracer.Span }> = [];
  const observe: Statement.Transformer = (statement, _sql, _fiber, span) =>
    Effect.sync(() => {
      statements.push({ text: statement.compile()[0], span });
      return statement;
    });
  const upgraded = yield* NodeSqliteClient.readOnly(history).pipe(
    Effect.provide(SqlitePersistence.layerFromPath(filename)),
    Effect.provideService(Statement.CurrentTransformer, observe),
    Effect.provideService(Statement.SpanPropagationEnabled, true),
    Effect.provideService(HostProcess.Platform, "darwin"),
    Effect.provideService(HostProcess.TotalMemoryBytes, () => memoryBytes),
  );
  assert.strictEqual(upgraded.at(-1)?.[0], BUILD_MIGRATION_HEAD);
  const tables = (pattern: RegExp) =>
    statements
      .filter(({ span }) => span.attributes.get("db.connection") === "reader")
      .flatMap(({ text }) => pattern.exec(text)?.[1] ?? []);
  return {
    ranges: tables(/MAX\(rowid\) FROM "orchestration_v2_projection_(\w+)"/),
    payloads: tables(/FROM "orchestration_v2_projection_(\w+)" NOT INDEXED/),
  };
}, Effect.scoped);

const SCANNED_TABLES = [
  "provider_turns",
  "context_transfers",
  "subagents",
  "runs",
  "run_attempts",
  "checkpoints",
  "threads",
  "context_handoffs",
  "messages",
];

describe("read-ahead", () => {
  it.effect("reads each scanned table once on the reader workers", () =>
    Effect.gen(function* () {
      const read = yield* upgradeWithReadAhead({});
      assert.deepStrictEqual(read, { ranges: SCANNED_TABLES, payloads: ["messages"] });
    }).pipe(Effect.provide(NodeServices.layer)),
  );

  it.effect("skips a small database", () =>
    Effect.gen(function* () {
      const read = yield* upgradeWithReadAhead({ paddingMb: 100 });
      assert.deepStrictEqual(read, { ranges: [], payloads: [] });
    }).pipe(Effect.provide(NodeServices.layer)),
  );

  it.effect("upgrades without reading payloads when memory is short", () =>
    Effect.gen(function* () {
      const read = yield* upgradeWithReadAhead({ memoryBytes: 0 });
      assert.deepStrictEqual(read, { ranges: SCANNED_TABLES, payloads: [] });
    }).pipe(Effect.provide(NodeServices.layer)),
  );

  it.effect("upgrades without further read-ahead once a table cannot be read", () =>
    Effect.gen(function* () {
      // node:sqlite rejects integers past 2^53, so reading this table's rowid range fails.
      const read = yield* upgradeWithReadAhead({ providerTurnRowid: "9223372036854775807" });
      assert.deepStrictEqual(read, { ranges: ["provider_turns"], payloads: [] });
    }).pipe(Effect.provide(NodeServices.layer)),
  );

  it.effect("replaces a reader worker that stops answering, after 30 seconds in all", () =>
    Effect.gen(function* () {
      const held = yield* Queue.unbounded<() => void>();
      const silent = new Set<NodeWorkerThreads.Worker>();
      const sentToSilent: Array<string> = [];
      const postMessage = NodeWorkerThreads.Worker.prototype.postMessage;
      using _spy = vi
        .spyOn(NodeWorkerThreads.Worker.prototype, "postMessage")
        .mockImplementation(function (this: NodeWorkerThreads.Worker, ...args) {
          const send = () => postMessage.apply(this, args);
          const [message] = args as [{ readonly sql?: string } | undefined];
          if (message?.sql?.includes("MAX(rowid)")) {
            silent.add(this);
            Queue.offerUnsafe(held, () => {
              silent.delete(this);
              send();
            });
            return;
          }
          if (message?.sql && silent.has(this)) sentToSilent.push(message.sql);
          send();
        });
      const upgrade = yield* Effect.forkChild(upgradeWithReadAhead({}));
      const answerLate = yield* Queue.take(held);
      yield* TestClock.adjust("20 seconds");
      answerLate();
      // From the second table on, that worker never answers again.
      yield* Queue.take(held);
      yield* TestClock.adjust("10 seconds");
      assert.deepStrictEqual(yield* Fiber.join(upgrade), {
        ranges: ["provider_turns", "context_transfers"],
        payloads: [],
      });
      // The reads that follow, which the app needs to open, go to a new worker.
      assert.deepStrictEqual(sentToSilent, []);
    }).pipe(Effect.provide(NodeServices.layer)),
  );
});

// The npm launcher reads the highest migration id from these file names.
it.effect("registers every migration file", () =>
  Effect.gen(function* () {
    const fs = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const dir = path.join(import.meta.dirname, "Migrations");
    const files = (yield* fs.readDirectory(dir)).flatMap((name) => {
      const match = /^(\d+)_(\w+)\.ts$/.exec(name);
      return match ? [[Number(match[1]), match[2]] as const] : [];
    });
    assert.deepStrictEqual(
      files.toSorted(([a], [b]) => a - b),
      migrationManifest,
    );
  }).pipe(Effect.provide(NodeServices.layer)),
);
