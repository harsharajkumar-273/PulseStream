/**
 * Gap checker tests against a real PostgreSQL (DATABASE_URL, default local).
 * Each test uses its own source name, so they don't interfere with each other.
 * Run: DATABASE_URL=postgresql://... npm run test:gapcheck
 */
import { describe, it, before, after } from "node:test";
import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import pg from "pg";
import { runPass, summarize } from "../../src/gapcheck.ts";

const pool = new pg.Pool({
  connectionString: process.env.DATABASE_URL ?? "postgresql://postgres:postgres@localhost:5432/pulsestream",
});
const OPTS = { graceSeconds: 5, lostAfterSeconds: 600, batchSize: 50_000 };

const dev = randomUUID();
const run = randomUUID().slice(0, 8); // unique sources per run, so the suite can be re-run on one database
const S = (name) => `${name}/${run}`;
// ageSec: how long ago the row became durable
async function put(source, seq, ageSec = 60, id = randomUUID()) {
  await pool.query(
    `INSERT INTO events (id, device_id, event_type, value, timestamp, source, seq, created_at)
     VALUES ($1, $2, 'wiki_edit', 1, $3, $4, $5, now() - make_interval(secs => $6))`,
    [id, dev, Date.now(), source, seq, ageSec]
  );
}
const putRange = async (source, from, to, age) => { for (let s = from; s <= to; s++) await put(source, s, age); };
const gaps = async (source) =>
  (await pool.query("SELECT from_seq::int, to_seq::int, resolved_at, lost_at FROM gapcheck_gaps WHERE source=$1 ORDER BY from_seq", [source])).rows;
const viol = async (source, kind) =>
  (await pool.query("SELECT seq::int FROM gapcheck_violations WHERE source=$1 AND kind=$2 ORDER BY seq", [source, kind])).rows.map((r) => r.seq);
const floor = async (source) =>
  Number((await pool.query("SELECT settled_through FROM gapcheck_sources WHERE source=$1", [source])).rows[0].settled_through);

after(() => pool.end());
before(async () => {
  // Rows younger than the grace period stall the order/duplicate check by design;
  // wait out any left behind by a run seconds ago.
  for (let i = 0; i < 20; i++) {
    const { rowCount } = await pool.query("SELECT 1 FROM events WHERE created_at > now() - make_interval(secs => $1) LIMIT 1", [OPTS.graceSeconds + 1]);
    if (!rowCount) return;
    await new Promise((r) => setTimeout(r, 500));
  }
});

describe("gap checker", () => {
  it("passes a complete, ordered source and advances its floor", async () => {
    await putRange(S("t-clean"), 1, 100);
    await runPass(pool, OPTS);
    assert.deepEqual(await gaps(S("t-clean")), []);
    assert.equal(await floor(S("t-clean")), 100);
  });

  it("reports a missing event, then resolves it when it arrives late", async () => {
    await putRange(S("t-late"), 1, 49);
    await putRange(S("t-late"), 51, 60);
    await runPass(pool, OPTS);
    let g = await gaps(S("t-late"));
    assert.equal(g.length, 1);
    assert.deepEqual([g[0].from_seq, g[0].to_seq], [50, 50]);
    assert.equal(g[0].resolved_at, null);
    assert.equal(await floor(S("t-late")), 49, "floor must not pass an open hole");

    await put(S("t-late"), 50, 10);
    await runPass(pool, { ...OPTS, graceSeconds: 5 });
    g = await gaps(S("t-late"));
    assert.ok(g[0].resolved_at, "gap should be marked resolved");
    // the late row is out of order too: written after seq 60
    assert.deepEqual(await viol(S("t-late"), "out_of_order"), [50]);
  });

  it("declares a gap lost after the deadline and keeps checking beyond it", async () => {
    await putRange(S("t-lost"), 1, 9);
    await putRange(S("t-lost"), 11, 20);
    await runPass(pool, OPTS);
    await runPass(pool, { ...OPTS, lostAfterSeconds: 0 });
    const g = await gaps(S("t-lost"));
    assert.ok(g[0].lost_at);
    const s = await summarize(pool);
    assert.ok(s.lost_gaps >= 1 && s.lost_events >= 1);
    await runPass(pool, OPTS);
    assert.equal(await floor(S("t-lost")), 20, "floor moves past a lost gap");
    await putRange(S("t-lost"), 21, 25);
    await put(S("t-lost"), 28);
    await runPass(pool, OPTS);
    const g2 = await gaps(S("t-lost"));
    assert.deepEqual(g2.map((x) => [x.from_seq, x.to_seq]), [[10, 10], [26, 27]]);
  });

  it("flags the same (source, seq) stored under two ids", async () => {
    // schema.sql now forbids this state (unique index uq_events_source_seq), so build it on
    // purpose: the checker must still catch it on a database that has not applied the index
    // yet. This temporarily drops the index, so do not run it alongside tests/dedup against
    // the same database (the two npm scripts use separate CI jobs).
    await pool.query("DROP INDEX IF EXISTS uq_events_source_seq");
    try {
      await putRange(S("t-dup"), 1, 10);
      await put(S("t-dup"), 4);
      await runPass(pool, OPTS);
      assert.deepEqual(await viol(S("t-dup"), "duplicate"), [4]);
      await runPass(pool, OPTS);
      assert.deepEqual(await viol(S("t-dup"), "duplicate"), [4], "reported once, not every pass");
    } finally {
      await pool.query("DELETE FROM events WHERE source = $1", [S("t-dup")]);
      await pool.query(
        "CREATE UNIQUE INDEX IF NOT EXISTS uq_events_source_seq ON events (source, seq) WHERE source IS NOT NULL"
      );
    }
  });

  it("flags out-of-order writes within a source but not across sources", async () => {
    await put(S("t-ord-a"), 1); await put(S("t-ord-a"), 2); await put(S("t-ord-a"), 4); await put(S("t-ord-a"), 3);
    await put(S("t-ord-b"), 1); // interleaving with another source is fine
    await put(S("t-ord-a"), 5);
    await runPass(pool, OPTS);
    assert.deepEqual(await viol(S("t-ord-a"), "out_of_order"), [3]);
    assert.deepEqual(await viol(S("t-ord-b"), "out_of_order"), []);
  });

  it("does not report a hole next to events that are still within the grace period", async () => {
    await putRange(S("t-young"), 1, 5);
    await put(S("t-young"), 7, 0); // just arrived: seq 6 may simply be in flight
    await runPass(pool, OPTS);
    assert.deepEqual(await gaps(S("t-young")), []);
    assert.equal(await floor(S("t-young")), 5);
  });

  it("is idempotent when nothing changes", async () => {
    const before = JSON.stringify(await summarize(pool));
    await runPass(pool, OPTS);
    await runPass(pool, OPTS);
    assert.equal(JSON.stringify(await summarize(pool)), before);
  });
});
