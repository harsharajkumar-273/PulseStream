// Regression test: the gateway must survive a Redis that comes back but does not answer SUBSCRIBE.
// ioredis re-subscribes on reconnect without a catch handler; with commandTimeout set, a stalled
// re-subscribe rejects with "Command timed out" and, unhandled, exits the whole process.
// No Docker needed: a fake Redis plays the part.
import { describe, it, after } from "node:test";
import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { startFakeRedis } from "./fakeRedis.mjs";

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

function runChild(port) {
  const child = spawn("node", ["--import", "tsx", "tests/redis-resubscribe/child.mjs"], {
    env: { ...process.env, REDIS_URL: `redis://127.0.0.1:${port}`, NODE_ENV: "test" },
    stdio: ["ignore", "pipe", "pipe"],
  });
  const out = { stdout: "", stderr: "", exited: null };
  child.stdout.on("data", (d) => (out.stdout += d));
  child.stderr.on("data", (d) => (out.stderr += d));
  child.on("exit", (code, signal) => (out.exited = { code, signal }));
  return { child, out };
}

const until = async (fn, ms, what) => {
  const t0 = Date.now();
  while (Date.now() - t0 < ms) {
    if (fn()) return;
    await sleep(100);
  }
  throw new Error(`timed out waiting for ${what}`);
};

describe("Redis subscriber reconnect", () => {
  let fake, running;
  after(() => {
    running?.child.kill("SIGKILL");
    fake?.close();
  });

  it("survives a re-subscribe that gets no answer, then recovers the subscription", { timeout: 60_000 }, async () => {
    fake = await startFakeRedis();
    running = runChild(fake.port);
    const { out } = running;

    await until(() => out.stdout.includes("Subscribed to Redis Pub/Sub channel"), 15_000, "initial subscription");

    // Redis "restarts": connections drop, and it stops answering SUBSCRIBE.
    fake.state.mode = "ignore-subscribe";
    fake.dropConnections();

    // Longer than the 2s commandTimeout, so a stalled re-subscribe has timed out by now.
    await sleep(6_000);
    assert.equal(out.exited, null, `gateway process died: ${JSON.stringify(out.exited)}\n${out.stderr.slice(-600)}`);

    // Redis becomes healthy again: the subscription must come back and deliver messages.
    fake.state.mode = "normal";
    await until(() => fake.state.subscribers.size > 0, 20_000, "a new subscription after recovery");
    await sleep(300);
    fake.publish("events:stream", "hello");
    await until(() => out.stdout.includes("GOT_MESSAGE events:stream hello"), 5_000, "a message on the recovered subscription");
    assert.equal(out.exited, null);
  });
});
