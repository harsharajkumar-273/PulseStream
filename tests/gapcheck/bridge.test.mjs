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
