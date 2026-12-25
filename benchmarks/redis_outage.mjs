#!/usr/bin/env node
/**
 * Redis-outage availability measurement.
 *
 * Sends numbered events to POST /v1/events at a FIXED rate (open loop: a slow or failing
 * response never delays the next send, so errors cannot hide behind a client that slows
 * down), takes Redis away for a window, brings it back, and reports per phase:
 * how many requests were accepted (202), rejected (4xx/5xx), or got no answer, the latency
 * of the accepted ones, and how long the longest run of failures lasted. Afterwards it
 * checks Postgres: every accepted event must be stored exactly once.
 *
 * Needs the compose stack's postgres, redis and redpanda containers plus a gateway on
 * :3000 and the consumer running (the same stack tests/integration uses).
 *
 *   node benchmarks/redis_outage.mjs [--label NAME] [--rate 50] [--baseline 10]
 *        [--outage 30] [--recovery 15] [--mode stop|pause] [--retry-every 10] [--out file.json]
 *
 * mode stop  : Redis is shut down (connections are refused / reset)  - docker stop
 * mode pause : Redis stops answering but the socket stays open       - docker pause
 *              (the harder case: every command has to time out)
 */
import { spawn } from "node:child_process";
import { writeFileSync } from "node:fs";
import { GATEWAY, API_KEY, C, psql, redisCli, waitFor, waitForGateway, waitForDrain, uuid, sleep } from "../tests/integration/helpers.mjs";

const arg = (n, d) => {
  const i = process.argv.indexOf(`--${n}`);
  return i === -1 ? d : process.argv[i + 1];
};
const LABEL = arg("label", "run");
const RATE = Number(arg("rate", 50)); // requests per second
const BASELINE_S = Number(arg("baseline", 10));
const OUTAGE_S = Number(arg("outage", 30));
const RECOVERY_S = Number(arg("recovery", 15));
const MODE = arg("mode", "stop");
const RETRY_EVERY = Number(arg("retry-every", 10)); // every Nth event is re-sent once with the same key
const TIMEOUT_MS = Number(arg("timeout", 5000));
const OUT = arg("out", "");
if (!["stop", "pause"].includes(MODE)) throw new Error("--mode must be stop or pause");

const outageAt = BASELINE_S * 1000;
const restoreAt = outageAt + OUTAGE_S * 1000;
const endAt = restoreAt + RECOVERY_S * 1000;
const phaseOf = (t) => (t < outageAt ? "baseline" : t < restoreAt ? "outage" : "recovery");

const SOURCE = `redis-outage/${uuid().slice(0, 8)}`;
const DEVICE = uuid();

const dockerAsync = (...args) =>
  new Promise((resolve) => spawn("docker", args, { stdio: "ignore" }).on("close", resolve));
const takeRedisAway = () => (MODE === "stop" ? dockerAsync("stop", "-t", "2", C.redis) : dockerAsync("pause", C.redis));
const bringRedisBack = () => (MODE === "stop" ? dockerAsync("start", C.redis) : dockerAsync("unpause", C.redis));

const records = []; // one per HTTP request: { phase, t, status, ms, retry }
const acked = new Map(); // idempotency key -> seq, for events that got a 202 on any attempt
const sentKeys = new Map(); // key -> seq, every first attempt

async function send(key, seq, body, t0, retry) {
  const sentAt = performance.now() - t0;
  const started = performance.now();
  let status = 0;
  try {
    const res = await fetch(`${GATEWAY}/v1/events`, {
      method: "POST",
      headers: { "content-type": "application/json", "x-api-key": API_KEY, "Idempotency-Key": key },
      body: JSON.stringify(body),
      signal: AbortSignal.timeout(TIMEOUT_MS),
    });
    await res.arrayBuffer();
    status = res.status;
  } catch {
    status = 0; // timeout or connection failure: the client got no answer
  }
  if (status === 202) acked.set(key, seq);
  records.push({ phase: phaseOf(sentAt), t: sentAt, status, ms: performance.now() - started, retry });
}

const pct = (sorted, p) => (sorted.length ? sorted[Math.min(sorted.length - 1, Math.floor((p / 100) * sorted.length))] : null);
const round = (n) => (n == null ? null : Math.round(n * 10) / 10);

function summarize(rs) {
  const ok = rs.filter((r) => r.status === 202);
  const lat = ok.map((r) => r.ms).sort((a, b) => a - b);
  return {
    sent: rs.length,
    accepted: ok.length,
    rejected5xx: rs.filter((r) => r.status >= 500).length,
    rejected4xx: rs.filter((r) => r.status >= 400 && r.status < 500).length,
    noAnswer: rs.filter((r) => r.status === 0).length,
    acceptedPct: rs.length ? round((ok.length / rs.length) * 100) : null,
    p50ms: round(pct(lat, 50)),
    p95ms: round(pct(lat, 95)),
    p99ms: round(pct(lat, 99)),
    maxMs: round(lat[lat.length - 1] ?? null),
  };
}

// Longest stretch (by send time) in which every first attempt failed.
function longestFailureMs(rs) {
  const firsts = rs.filter((r) => !r.retry).sort((a, b) => a.t - b.t);
  let best = 0, runStart = null, last = null;
  for (const r of firsts) {
    if (r.status !== 202) {
      runStart ??= r.t;
      last = r.t;
      best = Math.max(best, last - runStart + 1000 / RATE);
    } else {
      runStart = null;
    }
  }
  return Math.round(best);
}

async function main() {
  await waitForGateway();
  console.error(`[${LABEL}] ${RATE} req/s, baseline ${BASELINE_S}s, Redis ${MODE} for ${OUTAGE_S}s, recovery ${RECOVERY_S}s, source ${SOURCE}`);

  const total = Math.floor((endAt / 1000) * RATE);
  const inflight = [];
  const t0 = performance.now();
  let faultOut = false, faultBack = false;
  let tOut = null, tBack = null;

  for (let i = 0; i < total; i++) {
    const due = (i * 1000) / RATE;
    const wait = due - (performance.now() - t0);
    if (wait > 0) await sleep(wait);

    const now = performance.now() - t0;
    if (!faultOut && now >= outageAt) {
      faultOut = true;
      tOut = now;
      inflight.push(takeRedisAway());
    }
    if (!faultBack && now >= restoreAt) {
      faultBack = true;
      tBack = now;
      inflight.push(bringRedisBack());
    }

    const seq = i + 1;
    const key = uuid();
    const body = { deviceId: DEVICE, eventType: "bench", value: seq, timestamp: Date.now(), source: SOURCE, seq };
    sentKeys.set(key, seq);
    inflight.push(send(key, seq, body, t0, false));
    if (RETRY_EVERY > 0 && seq % RETRY_EVERY === 0) {
      // A client that did not see the ack (or got an error) sends the same event again.
      inflight.push(sleep(500).then(() => send(key, seq, body, t0, true)));
    }
  }
  await Promise.all(inflight);
  if (!faultBack) await bringRedisBack();

  // Everything the gateway acknowledged must end up in Postgres exactly once.
  await waitForDrain(180_000);
  const stored = psql(`SELECT id FROM events WHERE source = '${SOURCE}'`).split("\n").filter(Boolean);
  const storedSet = new Set(stored);
  const lost = [...acked.keys()].filter((k) => !storedSet.has(k));
  const rowsBySeq = psql(`SELECT count(*) - count(DISTINCT seq) FROM events WHERE source = '${SOURCE}'`);
  const retryAcceptedDuringOutage = records.filter((r) => r.retry && r.phase === "outage" && r.status === 202).length;

  // The gateway's dashboard feed listens on a Redis pub/sub channel. After the outage the
  // subscription must be back, and the gateway process must still be alive.
  const gatewayAliveAtEnd = await fetch(`${GATEWAY}/health`, { signal: AbortSignal.timeout(3000) }).then((r) => r.ok, () => false);
  const dashboardSubscriptionRestored = await waitFor(
    () => Number(redisCli("PUBSUB", "NUMSUB", "events:stream").split("\n")[1]) >= 1,
    { timeout: 20_000, interval: 500, what: "dashboard subscription on events:stream" }
  ).then(() => true, () => false);

  const first = records.filter((r) => !r.retry);
  const byPhase = Object.fromEntries(["baseline", "outage", "recovery"].map((p) => [p, summarize(first.filter((r) => r.phase === p))]));
  const afterRestore = first.filter((r) => r.t >= (tBack ?? Infinity) && r.status === 202).sort((a, b) => a.t - b.t)[0];

  const result = {
    label: LABEL,
    config: { rate: RATE, baselineS: BASELINE_S, outageS: OUTAGE_S, recoveryS: RECOVERY_S, mode: MODE, retryEvery: RETRY_EVERY, timeoutMs: TIMEOUT_MS },
    phases: byPhase,
    longestFailureWindowMs: longestFailureMs(records),
    firstAcceptedAfterRestoreMs: afterRestore && tBack != null ? Math.round(afterRestore.t - tBack) : null,
    retriesAcceptedDuringOutage: retryAcceptedDuringOutage,
    gatewayAliveAtEnd,
    dashboardSubscriptionRestored,
    correctness: {
      firstAttempts: sentKeys.size,
      acknowledgedEvents: acked.size,
      storedRows: stored.length,
      acknowledgedButNotStored: lost.length,
      duplicateRowsForSameSeq: Number(rowsBySeq),
    },
  };

  console.log(`\n### ${LABEL}  (Redis ${MODE}, ${OUTAGE_S}s outage, ${RATE} req/s open loop)\n`);
  console.log("| phase | sent | accepted (202) | 5xx | no answer | accepted % | p50 ms | p95 ms | p99 ms |");
  console.log("|---|--:|--:|--:|--:|--:|--:|--:|--:|");
  for (const [p, s] of Object.entries(byPhase)) {
    console.log(`| ${p} | ${s.sent} | ${s.accepted} | ${s.rejected5xx} | ${s.noAnswer} | ${s.acceptedPct} | ${s.p50ms} | ${s.p95ms} | ${s.p99ms} |`);
  }
  console.log(`\nlongest run of failed first attempts: ${result.longestFailureWindowMs} ms`);
  console.log(`first accepted request after Redis came back: ${result.firstAcceptedAfterRestoreMs} ms`);
  console.log(`retries accepted during the outage (duplicate publishes the consumer must absorb): ${retryAcceptedDuringOutage}`);
  console.log(`acknowledged ${acked.size}, stored ${stored.length}, acknowledged-but-not-stored ${lost.length}, duplicate rows ${rowsBySeq}`);
  console.log(`gateway alive at end: ${gatewayAliveAtEnd}; dashboard subscription restored: ${dashboardSubscriptionRestored}`);
  if (OUT) writeFileSync(OUT, JSON.stringify(result, null, 2));
  process.exit(lost.length === 0 && Number(rowsBySeq) === 0 && gatewayAliveAtEnd && dashboardSubscriptionRestored ? 0 : 1);
}

main().catch((e) => {
  console.error(e);
  process.exit(2);
});
