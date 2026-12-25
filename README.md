# PulseStream

A telemetry ingestion pipeline: devices POST events to an Express API, the API publishes them to Redpanda (Kafka-compatible), and a batch consumer writes them to PostgreSQL. Deduplication is enforced in PostgreSQL, Redis only speeds up the gateway (it keeps accepting events when Redis is down), and there is a dead-letter topic, Prometheus metrics, a delivery gap checker, and an optional Spark stage for windowed aggregates.

[![TypeScript](https://img.shields.io/badge/TypeScript-5-3178C6?style=flat-square&logo=typescript&logoColor=white)](https://www.typescriptlang.org/)
[![Redpanda](https://img.shields.io/badge/Redpanda-Kafka_API-E4405F?style=flat-square)](https://redpanda.com/)
[![PostgreSQL](https://img.shields.io/badge/PostgreSQL-15-4169E1?style=flat-square&logo=postgresql&logoColor=white)](https://www.postgresql.org/)
[![Redis](https://img.shields.io/badge/Redis-7-DC382D?style=flat-square&logo=redis&logoColor=white)](https://redis.io)
[![License: MIT](https://img.shields.io/badge/License-MIT-green?style=flat-square)](LICENSE)

| | |
|---|---|
| **Measured** | 419 req/s average, 93 ms p50 / 596 ms p99 ingestion acknowledgments (50 connections, 30 s, MacBook Air + Docker Desktop, 0 errors) |
| **Also measured** | 30 s, 50-connection run through the API on a MacBook Air (Docker Desktop): 12,945 acknowledged events, all 12,945 in PostgreSQL (0 lost), 430 events/s durable, p50 180 ms / p99 854 ms from send to durable row, consumer fully drained 0.1 s after sending stopped — see [Benchmark](#benchmark) |
| **Also measured** | One crash-injection run: 3,000 events total, produced directly to Kafka, with 3 `SIGKILL`s during that run (consumer, Postgres, consumer). Every broker-acknowledged event had a row in PostgreSQL after the drain. The broker was never killed. See [Correctness under failure](#correctness-under-failure) |
| **Stack** | Express · KafkaJS · Redpanda · Redis · PostgreSQL · Prometheus/Grafana · Spark + Delta Lake (optional) |

---

## How it works

```mermaid
flowchart LR
    Dev[Devices] -->|POST /v1/events<br/>x-api-key + Idempotency-Key| API[Express API]
    API -.->|optional: auth cache,<br/>early duplicate check| Redis[(Redis)]
    API -->|publish, key = deviceId| Raw[[metrics.raw]]
    API -.->|202 Accepted| Dev
    Raw --> Con[Batch consumer]
    Con -->|INSERT ... ON CONFLICT DO NOTHING| PG[(PostgreSQL)]
    Con -->|poison messages| DLQ[[metrics.dlq]]
    Raw --> Spark[Spark windowed aggregates<br/>to Delta Lake]
```

1. **Ingest.** The API checks the API key, validates the body with Zod, and takes a best-effort Redis `SET NX` lock on the `Idempotency-Key` so a retried request usually isn't published twice. Redis is only an accelerator: if it is unreachable the gateway fails open (Postgres for auth, no early duplicate check) and the consumer's `ON CONFLICT` still stores each event once. It publishes to `metrics.raw` (3 partitions) keyed by `deviceId`, so each device's events stay ordered within one partition, then returns `202 Accepted`.
2. **Persist.** The consumer reads batches and writes each batch inside one PostgreSQL transaction, with a `SAVEPOINT` per message so one bad record can't take its batch neighbors down with it. A unique `id` and a unique `(source, seq)` make redelivered events harmless, and an event that reuses either with *different* data is dead-lettered instead of silently dropped (see [Deduplication](#deduplication)).
3. **Isolate failures.** A message that can't be parsed or inserted rolls back to its savepoint and goes to `metrics.dlq` instead of blocking its partition or poisoning the rest of the batch. A database-level failure (e.g. the connection itself drops) rolls back the whole batch and lets KafkaJS retry with exponential backoff — Kafka offsets and DLQ sends are only acted on *after* the batch's transaction durably commits, so a crash mid-batch can't advance past events that were never actually written.
4. **Observe.** Both services expose Prometheus metrics (request counts, in-flight requests, processed and failed events, DB write duration). Grafana ships in the compose file.
5. **Aggregate (optional).** `src/spark_processor.py` reads the topic with Spark Structured Streaming and writes windowed averages, minimums, maximums, and counts to Delta Lake.

Design write-up: [`SYSTEM_DESIGN.md`](SYSTEM_DESIGN.md).

---

## Deduplication

PostgreSQL decides what is a duplicate; the gateway's Redis check is only an early filter. The rules live in [`src/lib/storeEvent.ts`](src/lib/storeEvent.ts), which the consumer calls for every message:

- **Two unique keys.** `events.id` (the client's `Idempotency-Key`) is the primary key, and `(source, seq)` has a unique partial index. A client that retries a numbered event with a *fresh* `Idempotency-Key` therefore still stores one row.
- **Same event, harmless.** If the row that is already there holds the same event, the insert is a no-op (a redelivery or an identical retry).
- **Different event, a conflict.** If the same `id`, or the same `(source, seq)`, arrives with different data, the first row is kept, the consumer logs an `Idempotency conflict` or `Sequence conflict` error, and the message goes to `metrics.dlq` (the DLQ message is the original event; the reason is only in the log). Every field is compared (device, type, value, timestamp, source, seq, metadata), in SQL, so uuid case, floats and JSON key order are judged by Postgres.
- **`metadata`** is stored as JSONB. Before this change it was validated and published, then silently dropped.

[`tests/dedup`](tests/dedup/dedup.test.mjs) covers all of this against a real Postgres, including eight consumers racing on the same `(source, seq)` (exactly one row is stored).

**Existing databases:** re-run `schema.sql`. Creating the unique index fails if duplicate `(source, seq)` rows are already stored, so check first with the query in the file. `cluster/00-postgres.yaml` carries its own copy of the schema with the same change.

---

## When Redis is down

Redis speeds the gateway up, but nothing depends on it for correctness. All Redis calls on the request path go through [`src/lib/failOpenRedis.ts`](src/lib/failOpenRedis.ts): after one failed call the gateway skips Redis for 5 s, then lets a single request probe for recovery, so when Redis hangs, the requests already in flight each wait out the 2 s command timeout once, and after that the cost is at most one slow probe request every 5 s.

| What Redis does | While Redis is unreachable |
|---|---|
| API-key cache (5 min) | A 30 s in-process cache, then PostgreSQL |
| Early duplicate rejection, and replaying the original response | Skipped. The response carries `X-Idempotency-Check: skipped-redis-unavailable`. A retried event can be published to Kafka twice; the consumer stores it once |
| `422` for a key reused with a different payload | Not available at the gateway. The consumer dead-letters the conflict instead |
| Dashboard feed (`events:stream` pub/sub) | Best effort. The websocket subscription is re-established when Redis returns |

If publishing to Kafka fails (a KafkaJS error), the gateway returns `503` with `Retry-After: 5`: the event was **not** accepted, so the client must retry.

Two bugs this replaced: a Redis outage used to return `503` for *all* ingestion, and when Redis came back ioredis' automatic re-subscribe (no error handler, plus the 2 s `commandTimeout`) could reject unhandled and exit the whole gateway process. The subscriber now re-subscribes itself on every reconnect and retries on failure. Tests: [`tests/failopen`](tests/failopen/failopen.test.mjs) and [`tests/redis-resubscribe`](tests/redis-resubscribe/resubscribe.test.mjs) need no Docker (the second uses a fake Redis), and the Redis-outage case in the API-level suite runs against the real stack.

---

## Benchmark

Two scripts measure two different things. [`benchmarks/load_test.js`](benchmarks/load_test.js) (via [autocannon](https://github.com/mcollina/autocannon)) measures how fast the API answers with `202` — ingestion-edge latency. [`benchmarks/e2e_benchmark.js`](benchmarks/e2e_benchmark.js) measures how many events per second actually land a durable row in PostgreSQL, and how long that full round trip takes — the number that actually matters for a telemetry pipeline, since a fast HTTP ACK doesn't mean the event survived.

```bash
docker-compose up --build -d   # also provisions metrics.raw with 3 partitions
npm install --save-dev autocannon
node benchmarks/load_test.js       # HTTP ACK latency + req/s
node benchmarks/e2e_benchmark.js   # events actually persisted/s + true end-to-end latency
```

Latest recorded runs (50 connections, 30 s, run back to back on the same machine):

```
# load_test.js — HTTP ACK latency (MacBook Air, Docker Desktop)
Latency  p50 93 ms · p97.5 400 ms · p99 596 ms · avg 118 ms · max 957 ms
Req/Sec  avg 419.27 · 13k requests in 30.43 s · 2xx: 12,578 · non-2xx/errors: 0

# e2e_benchmark.js — events actually persisted in Postgres (MacBook Air, Docker Desktop)
Sent (202 ACKed):        12,945
Persisted in Postgres:   12,945
Lost (never persisted):  0
Send window:             30.1s
First send -> last row:  30.1s (drain after window: 0.1s)
Accepted rate:           430.7 events/s
Durable rate:            430.0 events/s
End-to-end latency p50/p95/p99 (ms): 180 / 592 / 854
```

**How to read these numbers.** Both scripts show the same thing from two sides: the API takes about 93 ms (p50) to answer `202` on this setup, so 50 connections can only push ~420 requests/s. The consumer kept pace with that (drain 0.1 s after sending stopped), so accepted rate and durable rate are both ~430 events/s and send-to-durable latency is p50 180 ms / p99 854 ms. The limit here is the API/Docker path on a laptop, not the consumer or Postgres, so ~430/s is a floor for this setup, not the pipeline's ceiling. The consumer's own ceiling was not measured.

Only the numbers above are reproducible: they come from the scripts in `benchmarks/`, with the hardware and conditions stated. Figures from older, undocumented runs have been removed.

---

## Correctness under failure

The consumer used to resolve each message's Kafka offset — and send DLQ messages — *inside* the per-message loop, before the batch's PostgreSQL transaction ever reached `COMMIT`. Two related problems followed: once any single insert threw, Postgres aborted the whole transaction, so every subsequent message in that batch also failed and was misrouted to the DLQ even though it was perfectly valid; and if the process crashed between an early offset resolution and the final `COMMIT`, Kafka could advance past events whose insert was never actually durable — silent, permanent data loss.

**Fix:** a `SAVEPOINT` per message isolates one bad record from its batch neighbors, and offsets/DLQ sends are only acted on after the batch's transaction durably commits (see [`src/consumer.ts`](src/consumer.ts)).

[`benchmarks/crash_test.js`](benchmarks/crash_test.js) produces a batch of uniquely-identified events straight onto `metrics.raw` while repeatedly `SIGKILL`-ing the consumer and/or Postgres containers mid-stream (a real crash, not a graceful shutdown), then diffs every broker-acknowledged id against what's actually stored once the consumer drains:

```bash
docker-compose up --build -d
node benchmarks/crash_test.js --count 3000 --kills 3
```

```
Produce attempted: 3000 (events in this run, total)
Broker-acked:      3000
Stored (matched):  3000
Lost (acked, no row): 0
Duplicated:        0 (PK-enforced; sanity check, not evidence)
Injected crashes:  3 (consumer, postgres, consumer)
events table rows: 15945 -> 18945
✅ PASS: all 3000 broker-acked events stored across 3 injected crashes in one run.
```

What this run does and doesn't establish:

- **Scope.** It was **one run of 3,000 events in total**, not 3,000 per crash. The 3 kills happened during that one run, in a fixed order: consumer, Postgres, consumer.
- **What was checked.** Every event id whose Kafka produce call succeeded ended up with a row in `events` once consumer-group lag reached 0. In other words, a `SIGKILL` of the consumer or the database mid-batch didn't cause the consumer to commit offsets past unwritten rows. All 3,000 attempted events were broker-acknowledged, and the table grew by exactly 3,000 rows (15,945 → 18,945). The output doesn't show whether each kill interrupted an in-flight transaction.
- **Duplicates.** `Duplicated: 0` comes from the schema, not from the experiment: `events.id` is a primary key and inserts use `ON CONFLICT DO NOTHING`. Redelivery after a crash is expected and is absorbed as a no-op.
- **Not covered.** The broker was never killed. The compose stack runs a single Redpanda node in `dev-container` mode, with no replication and relaxed fsync, so this says nothing about broker-crash durability or end-to-end exactly-once delivery. The HTTP gateway was bypassed. API-path cases, including a consumer `SIGKILL` mid-transaction, are covered by the integration suite below.

For comparison, running the same test against the pre-fix code with a single malformed message mixed into one batch — no crash required — sent 2 perfectly valid sibling events straight to the DLQ, because the poison message aborted the shared transaction and every subsequent insert in that batch inherited the same "current transaction is aborted" error.

### API-level failure tests

`benchmarks/crash_test.js` produces straight onto Kafka. [`tests/integration/api.test.mjs`](tests/integration/api.test.mjs) goes through `POST /v1/events` and tracks acknowledged ids, persisted ids, payload correctness and DLQ contents (`npm run test:integration`, against the compose stack). It covers a valid-invalid-valid batch (the invalid event is a NUL byte in `eventType`, which passes Zod but not Postgres), repeated and concurrent idempotency keys, one key with different payloads (now an explicit `422`), consumer SIGKILL mid-transaction, a failure after COMMIT but before offsets advance, a Redis outage, and a request that outlives its idempotency lock.

Against the fixed code all 11 pass. Against the pre-fix consumer the valid-invalid-valid test fails because the valid events are silently rolled back while their offsets advance; CI (`.github/workflows/integration.yml`) runs both and requires that exact result. Because the payload fingerprint lives only in Redis, a different-payload replay after Redis state loss, lock expiry or a Redis outage is accepted by the gateway; the consumer then catches it (see [Deduplication](#deduplication)). Writing the suite also found and fixed three more bugs: the same idempotency key silently accepted a different payload, requests hung forever during a Redis outage (since replaced by the fail-open behaviour above), and a failed DLQ send left the consumer permanently stopped while `/health` still said UP.

---

## Quick start

```bash
git clone https://github.com/harsharajkumar-273/PulseStream.git
cd PulseStream
docker-compose up --build
```

| Service | URL |
|---|---|
| Ingestion API | http://localhost:3000 |
| Consumer metrics | http://localhost:3001/metrics |
| Grafana | http://localhost:3002 |

`src/simulator.ts` sends sample device traffic, including duplicate requests to show the idempotency check returning `409 Conflict`.

### Running the tests

| Command | Needs | Covers |
|---|---|---|
| `npm run test:failopen` | nothing | gateway behaviour with Redis unreachable (auth fallback, skipped duplicate check, circuit breaker, Kafka errors as `503`) |
| `npm run test:resubscribe` | nothing (fake Redis) | the gateway survives a Redis that comes back but does not answer `SUBSCRIBE`, and recovers the subscription |
| `npm run test:dedup` | PostgreSQL with `schema.sql` applied (`DATABASE_URL`) | the storage and conflict rules above |
| `npm run test:gapcheck` | PostgreSQL with `schema.sql` applied (`DATABASE_URL`) | the gap checker and the Wikimedia bridge helpers |
| `npm run test:integration` | the compose stack | API-level failure semantics |
| `npm run test:chaos` | the compose stack | the chaos run described below |

`test:dedup` and `test:gapcheck` must not run at the same time against one database: the gap checker's duplicate test temporarily drops the unique index to build the state it needs to detect. CI runs them as separate jobs.

---

## Delivery verification (gap checker)

Tests prove the guarantees once; the gap checker checks them continuously. A source numbers its events `1, 2, 3, …` (`source` + `seq` on `POST /v1/events`) **before** sending, and [`src/gapcheck.ts`](src/gapcheck.ts) reads only PostgreSQL and reports, per source:

- **gap** — a number is missing while a later one has been durable for more than `GRACE_SECONDS` (30). Gaps that fill in are *resolved* (their age is the pipeline's real delivery lag); gaps still open after `LOST_AFTER_SECONDS` (900) are *lost* — a broken guarantee.
- **duplicate** — the same `(source, seq)` stored under two event ids. A database with the unique `(source, seq)` index cannot reach this state; the check remains as a safety net for databases that have not applied the index yet.
- **out of order** — within a source, a row written after a row with a higher `seq`.

Progress and findings live in `gapcheck_*` tables, so it is incremental and restartable. `npm run gapcheck -- --once` prints a JSON summary and exits 1 on any lost event, duplicate or ordering violation; without `--once` it loops every `INTERVAL_SECONDS` and, with `METRICS_PORT` set, serves Prometheus gauges.

[`src/bridge/wikimedia.ts`](src/bridge/wikimedia.ts) feeds it real traffic: it reads Wikimedia's public recent-changes stream, numbers changes per wiki, and posts them with retries (honouring `Retry-After`; deterministic idempotency keys). `docker compose --profile live up -d --build` starts the whole stack plus the bridge and the checker; read the verdict with `docker compose exec gapcheck node dist/gapcheck.js --once`.

**Redis outage:** [`benchmarks/redis_outage.mjs`](benchmarks/redis_outage.mjs) sends 50 req/s at a fixed rate while Redis is stopped or paused for 30 s. On `main` the gateway accepted 0.2-6.7 % of requests during the outage; with the fail-open change and the re-subscribe fix it accepted 100 % in all 6 runs, with every acknowledged event stored exactly once, the gateway alive and its dashboard subscription restored afterwards. Three runs per configuration on one VM, with the gateway and consumer as host processes rather than containers, and the Postgres dedup change not included in the measured builds. The crash it found is only shown to be fixed by a fake-Redis test, not by a real-Redis reproduction. Full method, raw data and caveats: [`benchmarks/redis_outage_results.md`](benchmarks/redis_outage_results.md).

**Chaos run:** [`tests/chaos`](tests/chaos/chaos.test.mjs) (`npm run test:chaos`, CI workflow `chaos.yml`) sends numbered events from several sources through the API while the consumer, gateway, Postgres, Redis and the broker are killed, paused or restarted in turn, then asks the gap checker to judge: every source must be complete, with no loss, duplicate or reordering. First CI run passed: 4,800 events from 4 sources, all six fault types injected (consumer `kill -9`, Postgres pause, Redis pause, broker restart, gateway `kill -9`, consumer pause), 16 client retries, 0 permanently rejected, 4,800 rows stored, 0 lost / duplicated / out of order, in 93 s. That is one run on a CI runner, not a soak test.

**Late retries:** events that carry `source`/`seq` may be up to 24 h old when they reach the gateway (untracked events keep the 5-minute clock check), so a broker outage doesn't turn into false "lost" events. Retries past 24 h are rejected and do show as gaps.

**Live run (one):** about 1 h 20 min of real Wikimedia recent-changes edits through the full stack on a MacBook Air (Docker Desktop, `docker compose --profile live`), ~30 events/s. At the end the checker reported 145,134 stored events from 205 wikis with 0 lost, 0 duplicated and 0 out of order, and no gap ever opened. The bridge's counters around the same time (taken separately, and they do not reconcile with the stored count, which exceeds the number read; this has not been traced): 145,005 read, 144,820 sent, 185 still in flight, 249 retries (all later acknowledged), 0 rejected, 0 dropped. The stream connection was closed once by the server during the run and the bridge reconnected. This is a single short run on a laptop, not a long soak, and because no event arrived late the run says nothing about delivery delay; failure behaviour is covered by the chaos run above.

**Not covered:** events a source never numbered (e.g. Wikimedia dropping one before the bridge reads it), and the very last events of a source that stopped for good. Existing databases need the new columns and index: re-apply `schema.sql` (it is idempotent, but see [Deduplication](#deduplication) about checking for duplicate `(source, seq)` rows first). The checker's tests (`npm run test:gapcheck`) need a PostgreSQL via `DATABASE_URL`.

---

## KEDA autoscaling

[`keda-hpa.yaml`](keda-hpa.yaml) scales the consumer on `metrics.raw` consumer-group lag. It's been deployed and proven on a real local Kubernetes cluster (not just configuration) — see [`cluster/`](cluster/) for the manifests and setup. Getting it actually working surfaced three real bugs: the broker address pointed at Redpanda's *external* listener instead of the internal one, the topic name didn't match what the app uses, and a Kubernetes DNS gotcha — **the KEDA operator resolves the broker hostname from its own pod's namespace** (`keda`), not the target deployment's, so Redpanda's advertised address had to be fully-qualified.

Measured run (300,000-event burst against a `kind` cluster):

```
t=3s    lag/threshold ratio 300/100   desired=1  running_pods=3   (spinning up)
t=15s   lag/threshold ratio 100/100   desired=3  running_pods=3   (steady-state, draining)
t=42s   lag/threshold ratio   0/100   desired=3  running_pods=3   (drained)
~5 min later (HPA's default scale-down stabilization window): back to 1 replica
```

`pulsestream-consumer-deployment` scaled from 1 → 3 real pods (capped there by `metrics.raw`'s 3 partitions — a 4th replica would have no partition to own) purely off Kafka consumer-group lag, then scaled back down once the backlog cleared. All 300,000 events landed in Postgres with 0 loss.

[`benchmarks/lag_chart.js`](benchmarks/lag_chart.js) is a faster, no-cluster stand-in against docker-compose for the same underlying mechanism: a single 300,000-event burst, scaled from 1→3 replicas mid-drain, went from ~2,972 events/s drained at 1 replica to ~8,404 events/s at 3 replicas (~2.8x).

---

## Limitations

- The benchmarks ran on one machine with everything in Docker. These are not production capacity numbers.
- A `202` means the broker accepted the event, not that it is stored. The compose stack runs a single Redpanda node with relaxed fsync, so a broker crash can lose acknowledged events. There is no exactly-once delivery: events are stored at most once, and delivered at least once if the client retries.
- While Redis is down, a retried event is published to Kafka again (and deduplicated by the consumer), and the gateway cannot replay the original response or return the `422` for a reused key.
- A revoked API key can keep working for up to about 5.5 minutes: 5 minutes in the Redis cache, plus 30 s in the in-process cache it is copied into.
- API keys are stored in plain text, and `schema.sql` seeds a development key. Do not use either as-is in production.
- Rate limiting is not implemented.
- `benchmarks/crash_test.js` and `benchmarks/e2e_benchmark.js` are targeted failure/latency checks, not a general automated test suite.
- The KEDA cluster proof uses a local `kind` cluster with everything (Postgres, Redis, Redpanda, consumer) redeployed in-cluster for isolation, not the exact docker-compose stack — see [`cluster/README.md`](cluster/README.md) for how it differs.

## License

MIT. See [`LICENSE`](LICENSE).
