// Fail-open behaviour of the gateway when Redis is unreachable.
// Needs no Docker: Redis is pointed at a closed port, Postgres is stubbed.
import { describe, it, before, after, mock } from "node:test";
import assert from "node:assert/strict";

// Must be set before the config modules load. Port 1 is never listening.
process.env.REDIS_URL = "redis://127.0.0.1:1";
process.env.NODE_ENV = "test";

const { default: redis, subRedis } = await import("../../src/config/redis.ts");
const { default: db } = await import("../../src/config/db.ts");
const { tryRedis, resetRedisBreaker } = await import("../../src/lib/failOpenRedis.ts");
const { enforceIdempotency } = await import("../../src/middleware/idempotency.ts");
const { authenticate, clearAuthLocalCache } = await import("../../src/middleware/auth.ts");
const { errorHandler } = await import("../../src/middleware/errorHandler.ts");

const silence = () => {
  mock.method(console, "error", () => {});
  mock.method(console, "log", () => {});
};

// Minimal Express response double that records what the middleware did.
function fakeRes() {
  const res = { statusCode: 200, headers: {}, body: undefined, sent: false };
  res.status = (c) => ((res.statusCode = c), res);
  res.json = (b) => ((res.body = b), (res.sent = true), res);
  res.setHeader = (k, v) => ((res.headers[k] = v), res);
  return res;
}
const fakeReq = (headers = {}, body = {}) => ({
  body,
  path: "/v1/events",
  method: "POST",
  header: (name) => headers[name.toLowerCase()] ?? headers[name],
});
const run = (mw, req, res) =>
  new Promise((resolve) => {
    const done = (err) => resolve({ nextCalled: true, err });
    Promise.resolve(mw(req, res, done)).then(() => {
      if (res.sent) resolve({ nextCalled: false });
    });
  });

describe("gateway with Redis unreachable", () => {
  before(silence);
  after(async () => {
    mock.restoreAll();
    redis.disconnect();
    subRedis.disconnect();
    await db.end().catch(() => {});
  });

  it("tryRedis returns immediately instead of waiting out the command timeout", async () => {
    const t0 = Date.now();
    const r = await tryRedis(() => redis.get("anything"));
    assert.equal(r.ok, false);
    assert.ok(Date.now() - t0 < 200, `took ${Date.now() - t0}ms`);
  });

  it("idempotency middleware lets the request through and flags the skipped check", async () => {
    const key = "3b1d6c1e-8f0a-4a52-9b53-1f6f0d6a7c11";
    const res = fakeRes();
    const out = await run(enforceIdempotency, fakeReq({ "idempotency-key": key }, { a: 1 }), res);
    assert.equal(out.nextCalled, true);
    assert.equal(out.err, undefined, "must not pass an error to the error handler");
    assert.equal(res.sent, false, "must not respond itself");
    assert.equal(res.headers["X-Idempotency-Check"], "skipped-redis-unavailable");
  });

  it("idempotency middleware still validates the header before touching Redis", async () => {
    const missing = fakeRes();
    await run(enforceIdempotency, fakeReq({}, {}), missing);
    assert.equal(missing.statusCode, 400);
    const bad = fakeRes();
    await run(enforceIdempotency, fakeReq({ "idempotency-key": "nope" }, {}), bad);
    assert.equal(bad.statusCode, 400);
  });

  describe("authentication", () => {
    let queries;
    before(() => {
      queries = 0;
      mock.method(db, "query", async (_sql, [apiKey]) => {
        queries++;
        if (apiKey === "good") return { rows: [{ id: "c1", name: "Client One", active: true }] };
        if (apiKey === "revoked") return { rows: [{ id: "c2", name: "Old", active: false }] };
        return { rows: [] };
      });
    });

    it("falls back to Postgres, then serves repeat requests from the in-process cache", async () => {
      clearAuthLocalCache();
      queries = 0;
      const first = fakeReq({ "x-api-key": "good" });
      const out1 = await run(authenticate, first, fakeRes());
      assert.equal(out1.err, undefined);
      assert.deepEqual(first.client, { id: "c1", name: "Client One" });
      assert.equal(queries, 1);

      const second = fakeReq({ "x-api-key": "good" });
      await run(authenticate, second, fakeRes());
      assert.deepEqual(second.client, { id: "c1", name: "Client One" });
      assert.equal(queries, 1, "second request must not hit Postgres");
    });

    it("still rejects unknown and deactivated keys with 401", async () => {
      clearAuthLocalCache();
      for (const key of ["unknown", "revoked"]) {
        const res = fakeRes();
        const out = await run(authenticate, fakeReq({ "x-api-key": key }), res);
        assert.equal(out.nextCalled, false);
        assert.equal(res.statusCode, 401);
      }
    });
  });
});

describe("circuit breaker", () => {
  before(() => {
    silence();
    resetRedisBreaker();
    // Pretend the connection is up so the breaker logic (not the status check) is under test.
    redis.status = "ready";
  });
  after(() => {
    redis.status = "connecting";
    resetRedisBreaker();
    mock.restoreAll();
  });

  it("opens after a failure, skips Redis while open, probes once, then closes", async () => {
    let calls = 0;
    const failing = async () => (calls++, Promise.reject(new Error("Command timed out")));
    const working = async () => (calls++, "PONG");

    let now = 1_000_000;
    mock.method(Date, "now", () => now);

    assert.equal((await tryRedis(failing)).ok, false);
    assert.equal(calls, 1);

    // Breaker open: operations are not even attempted.
    assert.equal((await tryRedis(working)).ok, false);
    assert.equal(calls, 1);

    // After the open window, one request probes; a success closes the breaker.
    now += 6_000;
    const probe = await tryRedis(working);
    assert.deepEqual(probe, { ok: true, value: "PONG" });
    assert.equal(calls, 2);
    assert.equal((await tryRedis(working)).ok, true);
    assert.equal(calls, 3);
  });

  it("lets only one request probe a recovering Redis at a time", async () => {
    resetRedisBreaker();
    let now = 5_000_000;
    mock.method(Date, "now", () => now);
    await tryRedis(async () => Promise.reject(new Error("down")));
    now += 6_000;

    let attempts = 0;
    let release;
    const slow = () => (attempts++, new Promise((r) => (release = () => r("ok"))));
    const first = tryRedis(slow);
    const second = await tryRedis(slow); // arrives while the probe is in flight
    assert.equal(second.ok, false);
    assert.equal(attempts, 1);
    release();
    assert.equal((await first).ok, true);
  });
});

describe("error handler", () => {
  it("reports an unreachable broker as 503 with Retry-After, not 500", () => {
    mock.method(console, "error", () => {});
    const res = fakeRes();
    const err = Object.assign(new Error("Connection error"), { name: "KafkaJSConnectionError" });
    errorHandler(err, fakeReq(), res, () => {});
    assert.equal(res.statusCode, 503);
    assert.equal(res.headers["Retry-After"], "5");
    mock.restoreAll();
  });

  it("still reports ordinary failures as 500", () => {
    mock.method(console, "error", () => {});
    const res = fakeRes();
    errorHandler(new Error("boom"), fakeReq(), res, () => {});
    assert.equal(res.statusCode, 500);
    mock.restoreAll();
  });
});
