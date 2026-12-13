import { describe, it } from "node:test";
import assert from "node:assert/strict";
import { uuidV5, toEvent, SseParser } from "../../src/bridge/wikimedia.ts";

describe("bridge helpers", () => {
  it("uuidV5 matches the RFC 4122 reference value", () => {
    assert.equal(uuidV5("www.example.com", "6ba7b810-9dad-11d1-80b4-00c04fd430c8"), "2ed6657d-e927-568b-95e1-2665a8aea6a2");
  });
  it("maps a change to a gateway event with stable ids", () => {
    const c = { type: "edit", wiki: "enwiki", timestamp: 1700000000, length: { old: 100, new: 140 } };
    const a = toEvent(c, "abc123", 7, 5), b = toEvent(c, "abc123", 7, 9);
    assert.equal(a.idempotencyKey, b.idempotencyKey);
    assert.notEqual(a.idempotencyKey, toEvent(c, "abc123", 8, 5).idempotencyKey);
    assert.equal(a.body.value, 40);
    assert.equal(a.body.source, "wikimedia/abc123/enwiki");
    assert.equal(a.body.seq, 7);
    assert.match(a.body.deviceId, /^[0-9a-f]{8}-[0-9a-f]{4}-5[0-9a-f]{3}-[89ab]/);
    assert.equal(toEvent({ type: "edit" }, "r", 1), null);
  });
  it("parses SSE split across arbitrary chunk boundaries", () => {
    const p = new SseParser();
    const out = [];
    for (const piece of ["id: [{\"t\":1}]\nda", "ta: {\"a\":1}\n", "\n:comment\ndata: x\r\n", "data: y\r\n\r\n"]) out.push(...p.push(piece));
    assert.deepEqual(out, [{ id: '[{"t":1}]', data: '{"a":1}' }, { id: '[{"t":1}]', data: "x\ny" }]);
  });
});

import { CreateEventSchema } from "../../src/schemas/event.ts";
describe("gateway clock-drift window", () => {
  const base = { deviceId: "6ba7b811-9dad-41d1-80b4-00c04fd430c8", eventType: "wiki_edit", value: 1 };
  const ok = (e) => CreateEventSchema.safeParse(e).success;
  const min = 60_000;
  it("keeps 5 minutes for untracked events", () => {
    assert.ok(ok({ ...base, timestamp: Date.now() - 4 * min }));
    assert.ok(!ok({ ...base, timestamp: Date.now() - 6 * min }));
  });
  it("lets tracked events be retried for hours, but never from the future", () => {
    assert.ok(ok({ ...base, source: "s", seq: 1, timestamp: Date.now() - 3 * 60 * min }));
    assert.ok(!ok({ ...base, source: "s", seq: 1, timestamp: Date.now() - 25 * 60 * min }));
    assert.ok(!ok({ ...base, source: "s", seq: 1, timestamp: Date.now() + 6 * min }));
  });
  it("requires source and seq together", () => {
    assert.ok(!ok({ ...base, source: "s", timestamp: Date.now() }));
    assert.ok(!ok({ ...base, seq: 1, timestamp: Date.now() }));
  });
});
