/**
 * Chaos run judged by the gap checker.
 *
 * Several numbered sources send events through POST /v1/events -- retrying exactly like
 * the Wikimedia bridge (same Idempotency-Key and body, next seq only after a 202) --
 * while the consumer, gateway, Postgres, Redis and the broker are killed, paused or
 * stopped in turn. Afterwards the gap checker (src/gapcheck.ts), reading only Postgres,
 * must find every source complete: nothing lost, nothing duplicated, nothing out of order.
 *
 * Needs the compose stack: postgres redis redpanda create-topic api-gateway metrics-consumer
 * (the same one the integration suite uses) and DATABASE_URL pointing at its Postgres
 * (default postgresql://postgres:postgres@localhost:5432/pulsestream).
 *
 * Env: CHAOS_SOURCES (4)  CHAOS_EVENTS_PER_SOURCE (1200)  CHAOS_PACE_MS (50)  CHAOS_FAULT_GAP_MS (9000)
 */
import { describe, it, after } from "node:test";
import assert from "node:assert/strict";
import pg from "pg";
import { C, GATEWAY, API_KEY, sleep, uuid, waitFor, waitForDrain, waitForGateway, pause, unpause, kill9, start, stop, dockerTry } from "../integration/helpers.mjs";
import { runPass } from "../../src/gapcheck.ts";
import { uuidV5 } from "../../src/bridge/wikimedia.ts";

const N_SOURCES = Number(process.env.CHAOS_SOURCES ?? 4);
const PER_SOURCE = Number(process.env.CHAOS_EVENTS_PER_SOURCE ?? 1200);
const PACE_MS = Number(process.env.CHAOS_PACE_MS ?? 50);
const FAULT_GAP_MS = Number(process.env.CHAOS_FAULT_GAP_MS ?? 9000);
const MIN_FAULTS = 5;

const pool = new pg.Pool({
  connectionString: process.env.DATABASE_URL ?? "postgresql://postgres:postgres@localhost:5432/pulsestream",
});
after(() => pool.end());

const run = uuid().slice(0, 8);
const sources = Array.from({ length: N_SOURCES }, (_, i) => `chaos/${run}/${i}`);

/** One source: strictly in order, retrying each event until the gateway acknowledges it. */
async function sendSource(source, stats) {
  const deviceId = uuidV5(source);
  for (let seq = 1; seq <= PER_SOURCE; seq++) {
    const key = uuidV5(`${source}:${seq}`);
    const body = JSON.stringify({
      deviceId, eventType: "chaos", value: seq, timestamp: Date.now(), source, seq,
    });
    for (let attempt = 0; ; attempt++) {
      let status = 0;
      try {
        const res = await fetch(`${GATEWAY}/v1/events`, {
          method: "POST",
          headers: { "content-type": "application/json", "x-api-key": API_KEY, "Idempotency-Key": key },
          body,
          signal: AbortSignal.timeout(10_000),
        });
        status = res.status;
        await res.text();
      } catch { /* network error / timeout: retry */ }
      if (status === 202) { stats.acked++; break; }
      if (status === 0 || status === 409 || status === 429 || status >= 500) {
        stats.retries++;
        await sleep(Math.min(2000, 250 * 2 ** Math.min(attempt, 3)));
        continue;
      }
      stats.rejected++; // permanent 4xx: would be a real gap, and must not happen here
      break;
    }
    if (PACE_MS) await sleep(PACE_MS);
  }
}

const FAULTS = [
  ["kill -9 consumer", () => { kill9(C.consumer); start(C.consumer); }],
  ["pause postgres 6s", async () => { pause(C.postgres); await sleep(6000); unpause(C.postgres); }],
  ["pause redis 6s", async () => { pause(C.redis); await sleep(6000); unpause(C.redis); }],
  ["restart broker", async () => { stop(C.redpanda); await sleep(3000); start(C.redpanda); }],
  ["kill -9 gateway", () => { kill9(C.gateway); start(C.gateway); }],
  ["pause consumer 8s", async () => { pause(C.consumer); await sleep(8000); unpause(C.consumer); }],
];

async function restoreAll() {
  for (const c of [C.consumer, C.redis, C.redpanda, C.postgres, C.gateway]) {
    dockerTry("unpause", c);
    if (dockerTry("inspect", "-f", "{{.State.Running}}", c).stdout.trim() !== "true") start(c);
  }
  await waitForGateway();
  await waitForDrain();
}

describe("chaos run judged by the gap checker", { timeout: 1_800_000 }, () => {
  it("loses, duplicates and reorders nothing across process kills, pauses and a broker restart", async () => {
    await waitForGateway();
    await waitForDrain();

    const stats = { acked: 0, retries: 0, rejected: 0 };
    let done = false;
    const faultLog = [];
    const injector = (async () => {
      for (let i = 0; !done; i++) {
        await sleep(FAULT_GAP_MS);
        if (done) break;
        const [name, fn] = FAULTS[i % FAULTS.length];
        try { await fn(); faultLog.push(name); } catch (e) { faultLog.push(`${name} (error: ${e.message})`); }
      }
    })();

    await Promise.all(sources.map((s) => sendSource(s, stats))).finally(() => { done = true; });
    await injector;
    await restoreAll();

    // Wait until Postgres holds everything that was acknowledged.
    const total = N_SOURCES * PER_SOURCE;
    await waitFor(
      async () => Number((await pool.query("SELECT count(*) FROM events WHERE source = ANY($1)", [sources])).rows[0].count) >= total,
      { timeout: 180_000, interval: 1000, what: `${total} tracked rows in Postgres` },
    );

    // Let rows age past the checker's grace period, then judge.
    const opts = { graceSeconds: 3, lostAfterSeconds: 60, batchSize: 50_000 };
    await sleep((opts.graceSeconds + 1) * 1000);
    await runPass(pool, opts);
    await runPass(pool, opts);

    const q = async (sql) => (await pool.query(sql, [sources])).rows;
    const lost = await q("SELECT source, from_seq, to_seq FROM gapcheck_gaps WHERE source = ANY($1) AND resolved_at IS NULL");
    const resolved = await q("SELECT source FROM gapcheck_gaps WHERE source = ANY($1) AND resolved_at IS NOT NULL");
    const violations = await q("SELECT kind, source, seq, detail FROM gapcheck_violations WHERE source = ANY($1)");
    const settled = await q("SELECT source, settled_through FROM gapcheck_sources WHERE source = ANY($1)");
    const rows = Number((await q("SELECT count(*) AS c FROM events WHERE source = ANY($1)"))[0].c);

    console.log(JSON.stringify({ faults: faultLog, ...stats, rows, lateButFilled: resolved.length }, null, 1));

    assert.ok(faultLog.length >= MIN_FAULTS, `only ${faultLog.length} faults were injected; the run was too short to mean anything`);
    assert.equal(stats.rejected, 0, "gateway permanently rejected events");
    assert.equal(stats.acked, total, "every event should eventually be acknowledged");
    assert.deepEqual(lost, [], "events missing from Postgres");
    assert.deepEqual(violations, [], "duplicates or out-of-order writes");
    assert.equal(rows, total, "row count must equal events sent (exactly once)");
    assert.equal(settled.length, N_SOURCES, "checker must have tracked every source");
    for (const s of settled) assert.equal(Number(s.settled_through), PER_SOURCE, `${s.source} not fully verified up to seq ${PER_SOURCE}`);
  });
});
