# Redis outage: availability before and after the fail-open change

**Question.** If Redis dies, does the gateway keep accepting events?

**Answer.** On `main` (`bbf64f0`), no: for the whole 30 s outage almost every request failed (0.2-6.7 % accepted). With the fail-open change (`b7e2c52`), every request was accepted in all 6 runs, and every acknowledged event was stored exactly once. Setup, caveats and one crash of the old gateway (cause found since; the build measured here does not include the fix) are below; read them before quoting the numbers. A second set of runs on a build with both the fail-open change and the crash fix (`d1be912`) is in [Re-run with both fixes combined](#re-run-with-both-fixes-combined).

## Which code was measured

| Build | What it contains |
|---|---|
| `bbf64f0` | `main` at the time, the "before" |
| `b7e2c52` | `main` plus the fail-open change |
| `d1be912` | the fail-open change plus the Redis re-subscribe crash fix |

All three fixes are now in [PulseStream#21](https://github.com/harsharajkumar-273/PulseStream/pull/21). Its third change, the Postgres dedup hardening, was **not** part of any measured build, so these numbers do not cover its overhead. A single stop run and a single pause run on the fully merged build also passed the harness checks, but those two runs were not saved, so nothing below depends on them.

## What was measured

[`benchmarks/redis_outage.mjs`](redis_outage.mjs) sends numbered events to `POST /v1/events` at a **fixed 50 requests/s, open loop**: a slow or failing response never delays the next send, so errors can't hide behind a client that slows down. Timeline: 10 s baseline, 30 s with Redis taken away, 15 s recovery. Every 10th event is sent a second time with the same `Idempotency-Key` (a client that missed the ack). Afterwards it waits for the consumer to drain and checks Postgres: every acknowledged event must be stored exactly once.

Two ways of taking Redis away:

- **stop**: `docker stop` the Redis container (connections are refused or reset).
- **pause**: `docker pause` it (the socket stays open but nothing answers, so every command has to time out; the harder case).

## Results

Each row is one run of the same harness with the same parameters. "Accepted" means HTTP 202 for a first attempt. The latency is of accepted requests only. Raw data for every run: [`results/redis-outage/`](results/redis-outage/).

| Code | Redis fault | Run | Outage: accepted % | Outage: p99 ms | Longest failure run ms | Recovery: accepted % | Acknowledged | Stored | Ack'd but not stored | Duplicate rows |
|---|---|--:|--:|--:|--:|--:|--:|--:|--:|--:|
| main `bbf64f0` | stop | 1 | 6.5 | 2034.3 | 28041 | 100 | 1350 | 1350 | 0 | 0 |
| main `bbf64f0` | stop | 2 | 0.2 | 3.4 | 30540 | 96.1 | 1226 | 1226 | 0 | 0 |
| main `bbf64f0` | stop | 3 | 0.3 | 5.8 | 30561 | 23.2 | 682 | 682 | 0 | 0 |
| fail-open `b7e2c52` | stop | 1 | 100 | 4.5 | 0 | 100 | 2750 | 2750 | 0 | 0 |
| fail-open `b7e2c52` | stop | 2 | 100 | 4.8 | 0 | 100 | 2750 | 2750 | 0 | 0 |
| fail-open `b7e2c52` | stop | 3 | 100 | 5.6 | 0 | 100 | 2750 | 2750 | 0 | 0 |
| main `bbf64f0` | pause | 1 | 6.7 | 1992.7 | 27980 | 100 | 1354 | 1354 | 0 | 0 |
| main `bbf64f0` | pause | 2 | 6.6 | 2004.6 | 28020 | 100 | 1352 | 1353 | 0 | 0 |
| fail-open `b7e2c52` | pause | 1 | 100 | 2004.3 | 0 | 100 | 2750 | 2750 | 0 | 0 |
| fail-open `b7e2c52` | pause | 2 | 100 | 2003.6 | 0 | 100 | 2750 | 2750 | 0 | 0 |
| fail-open `b7e2c52` | pause | 3 | 100 | 2002.7 | 0 | 100 | 2750 | 2750 | 0 | 0 |

Per-phase tables (baseline / outage / recovery, with p50/p95/p99) are in the JSON files.

## What the numbers say

- **Availability.** With Redis down, `main` accepted 0.2-6.7 % of requests and had one unbroken run of failed requests lasting 28-31 s, which is essentially the whole outage. The fail-open code accepted 100 % and had no failure at all. The 6-7 % that `main` did accept in some runs match the first ~2 s of the window, which I take to be the time before the `docker stop` / `docker pause` command actually took effect (inferred from timing, not measured).
- **Recovery.** Fail-open recovered instantly (first accepted request 2-3 ms after Redis returned). `main` did not always: in stop-mode runs 2 and 3, only 96.1 % and 23.2 % of requests in the 15 s recovery phase were accepted, and the first accepted request came 581 ms and 640 ms after Redis was back.
- **Correctness.** 0 acknowledged events lost and 0 duplicate rows in every run, on both code versions. In the fail-open runs, 150 retries per run were accepted during the outage, i.e. published to Kafka a second time because the early duplicate check was unavailable. The consumer's `ON CONFLICT` absorbed all of them. That is the cost the design accepts, and the test shows it works.
- **An event the client was told had failed was stored.** In `main` pause run 2, 1,353 rows were stored for 1,352 acknowledged events. That is consistent with the bug in `routes/event.ts` where the dashboard publish to Redis runs after the Kafka write and can turn an accepted event into a 5xx. I did not trace this particular event, so treat it as consistent with that bug, not proof of it.
- **Latency cost of a hung Redis (pause mode).** Fail-open p99 during the outage is about 2,000 ms, not milliseconds. Requests already in flight when Redis hangs each wait out the 2 s command timeout before the breaker opens; after that they skip Redis. A lower `commandTimeout` would shrink this, at the price of more false positives on a slow-but-alive Redis. I haven't changed it. With a stopped (not hung) Redis there is no such cost: p99 4.5-5.6 ms.

## Re-run with both fixes combined

After finding the cause of the gateway crash (see the last caveat), I merged the fail-open change (`b7e2c52`) and the re-subscribe fix (branch `fix/gateway-crash-on-redis-resubscribe`) into one build (`d1be912`) and ran the same harness again, 3 runs per mode, same parameters, same VM and setup. The harness gained two checks: that the gateway process is still alive at the end, and that its dashboard subscription (`PUBSUB NUMSUB events:stream`) is back after Redis returns. Raw data: [`results/redis-outage-combined/`](results/redis-outage-combined/).

| Redis fault | Run | Outage: accepted % | Outage: p99 ms | Longest failure run ms | Recovery: accepted % | Acknowledged | Stored | Ack'd but not stored | Duplicate rows | Gateway alive at end | Dashboard subscription restored | Retries absorbed |
|---|--:|--:|--:|--:|--:|--:|--:|--:|--:|---|---|--:|
| stop | 1 | 100 | 11.8 | 0 | 100 | 2750 | 2750 | 0 | 0 | yes | yes | 150 |
| stop | 2 | 100 | 4.8 | 0 | 100 | 2750 | 2750 | 0 | 0 | yes | yes | 150 |
| stop | 3 | 100 | 4.5 | 0 | 100 | 2750 | 2750 | 0 | 0 | yes | yes | 150 |
| pause | 1 | 100 | 2002.9 | 0 | 100 | 2750 | 2750 | 0 | 0 | yes | yes | 150 |
| pause | 2 | 100 | 2002.9 | 0 | 100 | 2750 | 2750 | 0 | 0 | yes | yes | 150 |
| pause | 3 | 100 | 2003.4 | 0 | 100 | 2750 | 2750 | 0 | 0 | yes | yes | 150 |

- **Same availability as before.** 100 % accepted through every outage, no failure run, no acknowledged event lost or duplicated, 150 retries per run absorbed by the consumer. The pause-mode p99 of about 2 s is the same cost described above.
- **The gateway survived all 6 runs and its dashboard subscription came back every time**, on a real Redis. That is a real-Redis check that the re-subscribe change works (the subscription is restored by our own `ready` handler, since ioredis' automatic re-subscribe is now off).
- **Rapid cycling, no load:** 8 stop/start cycles (3 s down) and 8 pause/unpause cycles (5 s paused). After every one of the 16, the gateway was up and the subscription was restored ([`rapid-cycles.txt`](results/redis-outage-combined/rapid-cycles.txt)).
- **What this does not show.** The original crash happened once in about 10 runs of the old code and I could not trigger it again on real Redis even on the old build (7 attempts). So these crash-free runs cannot show that the fix changes how often it happens in practice. The evidence that the fix closes the hole is the deterministic reproduction against a fake Redis (it kills the old code and not the new), plus the real-Redis checks above showing the change causes no regression.

## Caveats

- **Small and single-machine.** 3 runs per configuration (2 for `main` + pause: the old gateway process had crashed before the third could start; see the last caveat). One 4-vCPU / 15 GiB cloud VM, kernel 6.18, Node 22, Docker 29.9. Not a CI runner, not a soak test. Variation between runs of the same configuration is visible (e.g. `main` stop runs 1 vs 2-3), so don't read more precision into the numbers than that.
- **Not the full compose stack.** Postgres 15, Redis 7 and a single-node Redpanda v23.2.1 (dev-container mode) ran in Docker. The gateway and the consumer ran as host Node processes from the compiled code, because Docker builds in this sandbox can't reach the npm registry. Redis behaviour is the same either way, but absolute latencies are not comparable with a compose run.
- **Measures first-attempt availability.** A client that retries until it succeeds would eventually get its events through on `main` too (the chaos test shows this). So `main` loses time and requests, not acknowledged data. The cost is the outage window itself.
- **Load is far below capacity** (50 req/s, ~3 ms baseline latency). This says nothing about behaviour near saturation, or about Postgres load when the auth cache is gone: with Redis down, only the 30 s in-process cache stands between each new API key and a Postgres lookup.
- **Only Redis was faulted.** The consumer, Postgres and the broker were not killed here; the chaos test covers those.
- **Gateway crash on a stalled Redis re-subscribe (found after the first set of runs).** After its third stop-mode run, the `main` gateway process exited on an uncaught `Command timed out` error from ioredis, right after Redis reconnected. Cause: when the dashboard's subscriber reconnects, ioredis re-issues `SUBSCRIBE` itself (`autoResubscribe`, `ioredis/built/redis/event_handler.js:264`) with no callback and no `.catch`, and `src/config/redis.ts` sets `commandTimeout: 2000`. If that command gets no answer within 2 s, it rejects unhandled and Node exits. This was established by reading the ioredis source and by a deterministic reproduction against a fake Redis that drops its connections and then ignores `SUBSCRIBE`: the old code exits with code 1 and the same `Command.js:195` error, the fixed code survives and recovers its subscription. What was **not** established is why the real Redis container did not answer in time in that one run (a plausible but unconfirmed explanation is that Docker's published port accepts connections slightly before Redis is serving after `docker start`). The first set of runs (`bbf64f0`, `b7e2c52`) does not include the fix. The combined build (`d1be912`) does, and ran 6 full runs and 16 rapid cycles without a crash, which is consistent with the fix but, given that the crash was never reproduced on real Redis, is not proof of it. The fix is included in [PulseStream#21](https://github.com/harsharajkumar-273/PulseStream/pull/21) (also on branch `fix/gateway-crash-on-redis-resubscribe`).

## Reproduce

Start the stack (`docker compose up -d --build postgres redis redpanda create-topic api-gateway metrics-consumer`), then:

```bash
node benchmarks/redis_outage.mjs --label "my run" --mode stop  --out result.json
node benchmarks/redis_outage.mjs --label "my run" --mode pause --out result.json
```

Defaults: 50 req/s, 10 s baseline, 30 s outage, 15 s recovery, one retry per 10 events. The script exits non-zero if any acknowledged event is missing or duplicated, or if the gateway is dead or its dashboard subscription is not back at the end. To get the "before" numbers, run it against a gateway built from `bbf64f0`.
