# PulseStream: System Design

How PulseStream ingests telemetry events, what it guarantees, and what happens when parts of it fail. Every statement here is meant to match the code; file paths are given so it can be checked.

---

## 1. Components

*   **Gateway** (`src/app.ts`, `src/routes/event.ts`): Node.js / TypeScript, Express, Zod validation. Accepts `POST /v1/events`, publishes to Redpanda, returns `202`. Also serves `/health`, `/metrics` (unauthenticated), a static dashboard, and a WebSocket feed at `/v1/stream`.
*   **Redis** (optional accelerator): API-key cache, an early duplicate check, and the pub/sub channel behind the dashboard feed. **Nothing depends on Redis for correctness**: with it down the gateway keeps accepting events (section 4).
*   **Broker**: Redpanda (Kafka API). Topic `metrics.raw` has 3 partitions and is keyed by `deviceId`. `metrics.dlq` holds messages the consumer could not store. The compose stack runs a single node in `dev-container` mode (no replication, relaxed fsync).
*   **Consumer** (`src/consumer.ts`, `src/lib/storeEvent.ts`): KafkaJS batch consumer that writes to PostgreSQL.
*   **PostgreSQL 15**: the source of truth. The `events` table has a primary key on `id` and a unique partial index on `(source, seq)`.
*   **Delivery verification** (`src/gapcheck.ts`, `src/bridge/wikimedia.ts`): reads only PostgreSQL and reports missing, duplicated or out-of-order events per source.
*   **Observability**: Prometheus metrics from the gateway and the consumer; Grafana in the compose file. Optional Spark job for windowed aggregates (`src/spark_processor.py`).

---

## 2. Request and storage flow

```
Client
  │  POST /v1/events   x-api-key, Idempotency-Key (UUID), JSON body (max 10 kB)
  ▼
[1. authenticate]  in-process cache (30 s) -> Redis (5 min) -> PostgreSQL        else 401
  ▼
[2. idempotency]   Redis SET NX lock + payload fingerprint (best effort)         409 / 422 / replay
  ▼
[3. validate]      Zod schema, clock-drift window                                else 400
  ▼
[4. publish]       metrics.raw, key = deviceId                                   Kafka error -> 503
  ▼
[5. respond]       202 Accepted  (and a best-effort Redis publish for the dashboard)

Kafka  ──►  Consumer (batch)
              BEGIN
                per message: SAVEPOINT -> storeEvent() -> RELEASE   (error -> ROLLBACK TO SAVEPOINT, mark for DLQ)
              COMMIT
              then: send marked messages to metrics.dlq, resolve offsets
```

Order matters: the gateway checks the idempotency key *before* validating the body. A `400` from validation is below 500, so it is stored as that key's response for 24 h: the same key cannot be reused with a corrected body (it gets `422`), and an identical retry replays the `400`. Clients should use a fresh key after fixing a rejected request.

---

## 3. Sub-systems

### A. Authentication (`src/middleware/auth.ts`)
1.  Look up the `x-api-key` in an **in-process cache** (30 s, at most 10,000 entries per instance).
2.  On a miss, ask **Redis** (`client:key:<key>`, 5 min TTL). A hit is copied into the in-process cache.
3.  On a miss, query the PostgreSQL `clients` table. An unknown, inactive or missing key is rejected with **401**. A valid key is cached in both layers.

Consequence: a revoked key can keep working for up to about 5.5 minutes (5 min in Redis plus 30 s in-process). Invalid keys are not cached, so a flood of bad keys reaches PostgreSQL. API keys are stored in plain text.

### B. Early idempotency check (`src/middleware/idempotency.ts`) — an optimization, not the guarantee
The client supplies a UUID `Idempotency-Key`. With Redis available the gateway runs `SET idempotency:key:<uuid> IN_PROGRESS:<fingerprint> EX 10 NX`, where the fingerprint is a SHA-256 of the canonicalised body (key order does not matter).

*   Lock acquired: the request proceeds. When it responds with a status below 500, the key is rewritten to `RESOLVED:<fingerprint>:<response>` for 24 h so a replay gets the same response. On a 5xx the key is deleted so the client can retry at once.
*   Key exists and the fingerprint differs: **422** (same key, different payload).
*   Key exists, `IN_PROGRESS`: **409** (the same request is still in flight).
*   Key exists, `RESOLVED`: the stored response is returned and nothing is published.

This is only an early filter. The 10 s lock can expire while a slow Kafka publish is still running, so a retry can publish again. Redis can be down or empty. Both cases are handled by section C.

### C. Deduplication in PostgreSQL (`src/lib/storeEvent.ts`) — the guarantee
An event is a duplicate if it has the same `id` (the `Idempotency-Key`) or the same `(source, seq)` as a stored row. Both are unique in the database. For each message the consumer inserts with `ON CONFLICT DO NOTHING`; if nothing was inserted it compares the stored row with the incoming event in SQL:

*   **Same event** (device, type, value, timestamp, source, seq and metadata all equal): a harmless redelivery or retry, counted as stored.
*   **Different event under the same `id` or `(source, seq)`**: the first row is kept, the consumer logs an `Idempotency conflict` / `Sequence conflict` error, and the message goes to `metrics.dlq`. The DLQ message is the original event; the reason is only in the log.

A client that retries a numbered event with a *fresh* `Idempotency-Key` therefore still stores one row. `metadata` is stored as JSONB.

`source` and `seq` are optional but must be sent together. Events that carry them are tracked by the gap checker (section F) and may be up to 24 h old when they arrive; untracked events must be within 5 minutes. Future timestamps beyond 5 minutes are rejected (`src/schemas/event.ts`).

### D. Partition-keyed broker
The message key is `deviceId`, so all events of one device go to one partition and are consumed in the order they were produced. That order is only as good as the order the client sent them in: a client with several requests in flight can have them published out of order, and `(source, seq)` ordering is checked after the fact by the gap checker, not enforced.

### E. Batch consumer (`src/consumer.ts`)
1.  KafkaJS delivers a batch (its size is whatever the fetch returns; no batch size is configured). The consumer opens one PostgreSQL transaction for it.
2.  Each message runs inside its own `SAVEPOINT`. A message that cannot be parsed or stored rolls back to its savepoint and is marked for the DLQ, so one bad record cannot fail its neighbours.
3.  After `COMMIT`, marked messages are sent to `metrics.dlq` and offsets are resolved. Nothing is acted on before the commit, so a crash mid-batch cannot move Kafka past events that were never written; they are redelivered and deduplicated.
4.  A database-level failure (for example the connection drops) rolls back the whole batch and the consumer does not advance; KafkaJS retries with backoff. If a DLQ send itself fails, the consumer exits so the orchestrator restarts it.

### F. Delivery verification (`src/gapcheck.ts`)
A source numbers its events `1, 2, 3, …` before sending. The gap checker reads PostgreSQL only and reports, per source, **gaps** (a number missing while a later one has been durable for more than 30 s; still open after 15 min means *lost*), **duplicates** (the same `(source, seq)` under two ids, which the unique index now prevents and the checker keeps as a safety net) and **out-of-order** writes. `src/bridge/wikimedia.ts` feeds it real traffic from Wikimedia's public recent-changes stream.

### G. Dashboard feed
After a successful publish the gateway sends the event to a Redis pub/sub channel (`events:stream`, best effort, not awaited). A separate subscriber connection forwards it to WebSocket clients at `/v1/stream`. The subscriber re-subscribes on every reconnect and retries failures; ioredis' own auto-resubscribe is disabled because an unanswered re-subscribe rejected unhandled and killed the gateway process.

---

## 4. Failure behaviour

| Scenario | What happens |
|---|---|
| **Redis stopped or hung** | **Fail open** (`src/lib/failOpenRedis.ts`). After one failed call the gateway skips Redis for 5 s, then lets a single request probe for recovery. When Redis hangs (as opposed to refusing connections), requests already in flight each wait out the 2 s command timeout once. Auth uses the in-process cache, then PostgreSQL. The idempotency check is skipped (`X-Idempotency-Check: skipped-redis-unavailable` on the response), so a retried event can be published twice and is deduplicated by the consumer. Lost while Redis is down: replay of the original response and the `422` for a reused key. The dashboard feed pauses and resumes when Redis returns. |
| **Redis returns after an outage** | The subscriber re-subscribes with its own handler; a stalled attempt is logged and retried every 2 s instead of crashing the gateway. |
| **Kafka unreachable** | The publish fails after KafkaJS retries and the gateway returns **503** with `Retry-After: 5`. The event is *not* accepted; the client must retry. |
| **Single broker node crashes** | Events the broker had acknowledged can be lost (no replication, relaxed fsync). The chaos tests restart the broker with `docker stop` (SIGTERM first), not a hard kill, so they do not demonstrate durability across a crash. |
| **PostgreSQL unavailable** | The consumer's batch transaction fails and rolls back, offsets are not advanced, and Redpanda keeps buffering. The consumer catches up from the last committed offset once the database is back. |
| **Consumer crashes mid-batch** | Uncommitted offsets are redelivered; the unique keys make the replay harmless. |
| **Poison message** | Rolled back to its savepoint and sent to `metrics.dlq`; the rest of the batch is stored. |
| **Gateway crashes mid-request** | The client sees a failure and retries. If it was holding the Redis lock, a retry of the same key within 10 s gets `409` until the lock expires. |
| **Client retries with a new key** | Stored once if the event carries `(source, seq)` and is identical; dead-lettered if the payload differs. Without `(source, seq)` there is nothing to deduplicate on and both copies are stored. |

---

## 5. What is and is not guaranteed

*   A **`202` means the broker accepted the event**. It does not mean the event is stored.
*   Events are stored **at most once per `id` and per `(source, seq)`**, and delivered **at least once** if the client retries until it succeeds. There is no end-to-end exactly-once delivery.
*   **Order** holds per device partition, and per source only for a client that sends one request at a time. The gap checker detects violations; it does not prevent them.
*   An event a source never numbered, or never sent, cannot be detected as missing.
*   Not implemented: rate limiting, API-key hashing, authentication on `/metrics`, replication of the broker.
