// Postgres-side deduplication: what the consumer's write path stores, ignores, or rejects.
// Needs a Postgres with schema.sql applied (DATABASE_URL), no Kafka or Redis.
import { describe, it, before, after } from "node:test";
import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";

const { default: db } = await import("../../src/config/db.ts");
const { storeEvent, IdempotencyConflictError } = await import("../../src/lib/storeEvent.ts");

const DEVICE = randomUUID();
const ev = (o = {}) => ({
  id: randomUUID(),
  deviceId: DEVICE,
  eventType: "temperature",
  value: 21.5,
  timestamp: Date.now(),
  ...o,
});

// Same shape the consumer uses: one transaction per batch, one savepoint per message.
async function store(event) {
  const c = await db.connect();
  try {
    await c.query("BEGIN");
    await c.query("SAVEPOINT sp");
    try {
      const r = await storeEvent(c, event);
      await c.query("RELEASE SAVEPOINT sp");
      await c.query("COMMIT");
      return r;
    } catch (e) {
      await c.query("ROLLBACK TO SAVEPOINT sp");
      await c.query("COMMIT");
      throw e;
    }
  } finally {
    c.release();
  }
}
const rowsFor = async (source) =>
  (await db.query("SELECT id, value, seq, metadata FROM events WHERE source = $1 ORDER BY seq, ingest_order", [source])).rows;
const countId = async (id) => Number((await db.query("SELECT count(*) FROM events WHERE id = $1", [id])).rows[0].count);
const src = () => `dedup-test/${randomUUID()}`;

describe("stored at most once, decided by Postgres", () => {
  after(() => db.end());

  it("a redelivered event (same id, same payload) is a duplicate, not a second row", async () => {
    const e = ev();
    assert.equal(await store(e), "stored");
    assert.equal(await store(e), "duplicate");
    assert.equal(await countId(e.id), 1);
  });

  it("same id with a different value is a conflict; the first payload is kept", async () => {
    const e = ev({ value: 1 });
    await store(e);
    await assert.rejects(store({ ...e, value: 2 }), IdempotencyConflictError);
    assert.equal((await db.query("SELECT value FROM events WHERE id = $1", [e.id])).rows[0].value, 1);
  });

  it("same id carrying a different source/seq is a conflict (previously accepted as a duplicate)", async () => {
    const s = src();
    const e = ev({ source: s, seq: 1 });
    await store(e);
    await assert.rejects(store({ ...e, seq: 2 }), IdempotencyConflictError);
    await assert.rejects(store({ ...e, source: src() }), IdempotencyConflictError);
    assert.deepEqual((await rowsFor(s)).map((r) => r.seq), ["1"]);
  });

  it("same id carrying different metadata is a conflict (previously accepted as a duplicate)", async () => {
    const e = ev({ metadata: { site: "a" } });
    await store(e);
    await assert.rejects(store({ ...e, metadata: { site: "b" } }), IdempotencyConflictError);
    await assert.rejects(store({ ...e, metadata: undefined }), IdempotencyConflictError);
  });

  it("metadata is stored, and key order does not matter", async () => {
    const e = ev({ metadata: { site: "lab", floor: 3, ok: true } });
    await store(e);
    const { rows } = await db.query("SELECT metadata FROM events WHERE id = $1", [e.id]);
    assert.deepEqual(rows[0].metadata, { site: "lab", floor: 3, ok: true });
    assert.equal(await store({ ...e, metadata: { ok: true, floor: 3, site: "lab" } }), "duplicate");
  });

  it("a retry with a FRESH idempotency key but the same (source, seq) and payload stores one row", async () => {
    const s = src();
    const first = ev({ source: s, seq: 7 });
    assert.equal(await store(first), "stored");
    const retry = { ...first, id: randomUUID() };
    assert.equal(await store(retry), "duplicate");
    const rows = await rowsFor(s);
    assert.equal(rows.length, 1);
    assert.equal(rows[0].id, first.id, "the first row wins");
    assert.equal(await countId(retry.id), 0);
  });

  it("the same (source, seq) under a new key with a DIFFERENT payload is a conflict; first row kept", async () => {
    const s = src();
    const first = ev({ source: s, seq: 3, value: 10 });
    await store(first);
    await assert.rejects(
      store({ ...first, id: randomUUID(), value: 99 }),
      (err) => err instanceof IdempotencyConflictError && /Sequence conflict/.test(err.message)
    );
    const rows = await rowsFor(s);
    assert.equal(rows.length, 1);
    assert.equal(rows[0].value, 10);
  });

  it("events with no source/seq are untracked: distinct ids are all stored", async () => {
    const a = ev(), b = ev();
    assert.equal(await store(a), "stored");
    assert.equal(await store(b), "stored");
  });

  it("different seqs from one source are all stored", async () => {
    const s = src();
    for (let seq = 1; seq <= 5; seq++) assert.equal(await store(ev({ source: s, seq })), "stored");
    assert.equal((await rowsFor(s)).length, 5);
  });

  it("the database itself refuses a second row for the same (source, seq)", async () => {
    const s = src();
    const insert = (id) =>
      db.query(
        "INSERT INTO events (id, device_id, event_type, value, timestamp, source, seq) VALUES ($1, $2, 'x', 1, 1, $3, 1)",
        [id, DEVICE, s]
      );
    await insert(randomUUID());
    await assert.rejects(insert(randomUUID()), (err) => err.code === "23505");
  });

  it("two consumers racing on the same (source, seq) with different keys store exactly one row", async () => {
    const s = src();
    const base = ev({ source: s, seq: 1 }); // identical payload, only the key differs
    const results = await Promise.all(
      Array.from({ length: 8 }, () => store({ ...base, id: randomUUID() }))
    );
    assert.equal(results.filter((r) => r === "stored").length, 1);
    assert.equal(results.filter((r) => r === "duplicate").length, 7);
    assert.equal((await rowsFor(s)).length, 1);
  });
});
