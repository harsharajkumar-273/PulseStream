/**
 * Gap checker: continuously verifies that every event a source sent was stored
 * exactly once and in order.
 *
 * A source numbers its events 1,2,3,... (the bridge does this *before* sending, so
 * a lost HTTP call, a dropped Kafka message and a dead-lettered event all show up
 * as the same thing: a missing number). The checker looks only at PostgreSQL, the
 * end of the pipeline, and reports:
 *
 *   gap          a number is missing while a later number has been durable for more
 *                than GRACE_SECONDS. Gaps that fill in later are "resolved" (that is
 *                the pipeline's real delivery lag); gaps still open after
 *                LOST_AFTER_SECONDS are "lost" -- a broken delivery guarantee.
 *   duplicate    the same (source, seq) stored under two different event ids. Schemas with
 *                uq_events_source_seq cannot reach this state; it stays as a detector for
 *                databases that have not applied the index.
 *   out_of_order within one source, a row was written after a row with a higher seq.
 *
 * Progress is stored in the database (gapcheck_* tables), so each pass only looks
 * at new rows and the checker can be restarted without losing findings.
 *
 * Known limits: it cannot see events a source never numbered (e.g. the upstream
 * feed dropping them before the bridge), and the tail of a source that stopped
 * for good is only checked once a later event arrives.
 *
 * Usage: tsx src/gapcheck.ts [--once]   (--once exits 1 on lost/duplicate/out-of-order)
 */
import pg from 'pg';

export interface GapcheckOptions {
  graceSeconds: number;
  lostAfterSeconds: number;
  batchSize: number;
}

export const defaultOptions: GapcheckOptions = {
  graceSeconds: 30,
  lostAfterSeconds: 900,
  batchSize: 50_000,
};

export interface Summary {
  sources: number;
  tracked_rows: number;
  open_gaps: number;
  open_missing_events: number;
  lost_gaps: number;
  lost_events: number;
  resolved_gaps: number;
  max_resolved_delay_seconds: number | null;
  duplicates: number;
  out_of_order: number;
}

interface Row { ingest_order: string; source: string; seq: string; id: string }

/** One checking pass. Safe to call repeatedly; idempotent for unchanged data. */
export async function runPass(pool: pg.Pool, opts: GapcheckOptions = defaultOptions): Promise<void> {
  // 1. Duplicate and ordering checks over rows written since the last pass.
  for (;;) {
    const client = await pool.connect();
    try {
      await client.query('BEGIN');
      const { rows: meta } = await client.query('SELECT order_through FROM gapcheck_meta FOR UPDATE');
      const wm = meta[0].order_through as string;
      // Don't look at rows newer than the grace period: a transaction that started
      // earlier may still be about to commit lower ingest_order values.
      const { rows } = await client.query<Row>(
        `WITH cut AS (
           SELECT COALESCE(MIN(ingest_order), 9223372036854775807) AS c
           FROM events WHERE ingest_order > $1 AND created_at >= now() - make_interval(secs => $2)
         )
         SELECT ingest_order, source, seq, id FROM events, cut
         WHERE source IS NOT NULL AND ingest_order > $1 AND ingest_order < cut.c
         ORDER BY ingest_order LIMIT $3`,
        [wm, opts.graceSeconds, opts.batchSize]
      );
      if (rows.length === 0) {
        await client.query('COMMIT');
        break;
      }

      const sources = [...new Set(rows.map((r) => r.source))];
      await client.query(
        'INSERT INTO gapcheck_sources (source) SELECT unnest($1::text[]) ON CONFLICT DO NOTHING',
        [sources]
      );
      const { rows: st } = await client.query(
        'SELECT source, last_seq FROM gapcheck_sources WHERE source = ANY($1) FOR UPDATE',
        [sources]
      );
      const last = new Map<string, bigint>(st.map((r) => [r.source, BigInt(r.last_seq)]));

      for (const r of rows) {
        const seq = BigInt(r.seq);
        const prev = last.get(r.source) ?? 0n;
        if (seq < prev) {
          await client.query(
            `INSERT INTO gapcheck_violations (kind, source, seq, detail) VALUES ('out_of_order', $1, $2, $3)`,
            [r.source, r.seq, `row ${r.id} written after a row with seq ${prev}`]
          );
        } else {
          last.set(r.source, seq);
        }
      }
      for (const [source, seq] of last) {
        await client.query('UPDATE gapcheck_sources SET last_seq = $2 WHERE source = $1', [source, seq.toString()]);
      }

      const { rows: dups } = await client.query(
        `SELECT e.source, e.seq, array_agg(DISTINCT o.id::text) AS ids
         FROM events e JOIN events o ON o.source = e.source AND o.seq = e.seq AND o.id <> e.id
         WHERE e.ingest_order = ANY($1::bigint[]) GROUP BY e.source, e.seq`,
        [rows.map((r) => r.ingest_order)]
      );
      for (const d of dups) {
        const known = await client.query(
          `SELECT 1 FROM gapcheck_violations WHERE kind = 'duplicate' AND source = $1 AND seq = $2`,
          [d.source, d.seq]
        );
        if (known.rowCount === 0) {
          await client.query(
            `INSERT INTO gapcheck_violations (kind, source, seq, detail) VALUES ('duplicate', $1, $2, $3)`,
            [d.source, d.seq, `also stored under id(s) ${d.ids.join(', ')}`]
          );
        }
      }

      await client.query('UPDATE gapcheck_meta SET order_through = $1', [rows[rows.length - 1].ingest_order]);
      await client.query('COMMIT');
      if (rows.length < opts.batchSize) break;
    } catch (e) {
      await client.query('ROLLBACK').catch(() => {});
      throw e;
    } finally {
      client.release();
    }
  }

  // 2. Gap detection, resolution and loss declaration.
  const client = await pool.connect();
  try {
    await client.query('BEGIN');
    await client.query('LOCK TABLE gapcheck_meta IN SHARE ROW EXCLUSIVE MODE'); // one checker at a time

    // "Points" are the seqs present beyond each source's settled floor, plus the floor itself.
    const pts = `
      pts AS (
        SELECT s.source, s.settled_through AS seq, '-infinity'::timestamptz AS at FROM gapcheck_sources s
        UNION ALL
        SELECT e.source, e.seq, MIN(e.created_at) FROM events e
        JOIN gapcheck_sources s ON s.source = e.source AND e.seq > s.settled_through
        GROUP BY e.source, e.seq
      ),
      nx AS (
        SELECT source, seq, at,
               LEAD(seq) OVER w AS next_seq, LEAD(at) OVER w AS next_at
        FROM pts WINDOW w AS (PARTITION BY source ORDER BY seq)
      )`;

    // Holes whose upper neighbour has been durable longer than the grace period.
    const { rows: holes } = await client.query<{ source: string; from_seq: string; to_seq: string }>(
      `WITH ${pts}
       SELECT source, seq + 1 AS from_seq, next_seq - 1 AS to_seq FROM nx
       WHERE next_seq - seq > 1 AND next_at < now() - make_interval(secs => $1)`,
      [opts.graceSeconds]
    );
    const { rows: open } = await client.query<{ source: string; from_seq: string; to_seq: string; first_seen: Date }>(
      'SELECT source, from_seq, to_seq, first_seen FROM gapcheck_gaps WHERE resolved_at IS NULL AND lost_at IS NULL'
    );

    const holeKey = (h: { source: string; from_seq: string }) => `${h.source}#${h.from_seq}`;
    const holeKeys = new Set(holes.map(holeKey));
    for (const h of holes) {
      const same = open.find((g) => holeKey(g) === holeKey(h));
      if (same) {
        if (same.to_seq !== h.to_seq) {
          await client.query('UPDATE gapcheck_gaps SET to_seq = $3 WHERE source = $1 AND from_seq = $2', [h.source, h.from_seq, h.to_seq]);
        }
        continue;
      }
      // A shrunken gap keeps the age of the gap it came from, so the loss clock is not reset.
      const from = BigInt(h.from_seq), to = BigInt(h.to_seq);
      const parents = open.filter((g) => g.source === h.source && BigInt(g.from_seq) <= to && BigInt(g.to_seq) >= from);
      const firstSeen = parents.length ? new Date(Math.min(...parents.map((g) => g.first_seen.getTime()))) : new Date();
      await client.query(
        `INSERT INTO gapcheck_gaps (source, from_seq, to_seq, first_seen) VALUES ($1, $2, $3, $4)
         ON CONFLICT (source, from_seq) DO UPDATE SET to_seq = EXCLUDED.to_seq, resolved_at = NULL`,
        [h.source, h.from_seq, h.to_seq, firstSeen]
      );
    }
    // An open gap that is no longer a hole has been filled (or replaced by a smaller gap).
    for (const g of open) {
      if (!holeKeys.has(holeKey(g))) {
        await client.query('UPDATE gapcheck_gaps SET resolved_at = now() WHERE source = $1 AND from_seq = $2', [g.source, g.from_seq]);
      }
    }
    await client.query(
      `UPDATE gapcheck_gaps SET lost_at = now()
       WHERE resolved_at IS NULL AND lost_at IS NULL AND first_seen < now() - make_interval(secs => $1)`,
      [opts.lostAfterSeconds]
    );

    // Advance each source's floor up to the first hole that is still open or too young
    // to judge, but past holes already declared lost (they are on the record).
    await client.query(
      `WITH ${pts},
       limits AS (
         SELECT source,
                MIN(seq) FILTER (WHERE next_seq - seq > 1 AND NOT EXISTS (
                  SELECT 1 FROM gapcheck_gaps g WHERE g.source = nx.source AND g.from_seq = nx.seq + 1 AND g.lost_at IS NOT NULL
                )) AS first_hole,
                MIN(seq - 1) FILTER (WHERE at >= now() - make_interval(secs => $1)) AS first_young,
                MAX(seq) AS top
         FROM nx GROUP BY source
       )
       UPDATE gapcheck_sources s
       SET settled_through = GREATEST(s.settled_through,
             LEAST(COALESCE(l.first_hole, l.top), COALESCE(l.first_young, l.top), l.top))
       FROM limits l WHERE l.source = s.source`,
      [opts.graceSeconds]
    );
    await client.query('COMMIT');
  } catch (e) {
    await client.query('ROLLBACK').catch(() => {});
    throw e;
  } finally {
    client.release();
  }
}

export async function summarize(pool: pg.Pool): Promise<Summary> {
  const { rows } = await pool.query(`
    SELECT
      (SELECT count(*) FROM gapcheck_sources)::int AS sources,
      (SELECT count(*) FROM events WHERE source IS NOT NULL)::bigint AS tracked_rows,
      (SELECT count(*) FROM gapcheck_gaps WHERE resolved_at IS NULL AND lost_at IS NULL)::int AS open_gaps,
      (SELECT COALESCE(sum(to_seq - from_seq + 1), 0) FROM gapcheck_gaps WHERE resolved_at IS NULL AND lost_at IS NULL)::bigint AS open_missing_events,
      (SELECT count(*) FROM gapcheck_gaps WHERE lost_at IS NOT NULL)::int AS lost_gaps,
      (SELECT COALESCE(sum(to_seq - from_seq + 1), 0) FROM gapcheck_gaps WHERE lost_at IS NOT NULL)::bigint AS lost_events,
      (SELECT count(*) FROM gapcheck_gaps WHERE resolved_at IS NOT NULL)::int AS resolved_gaps,
      (SELECT max(extract(epoch FROM resolved_at - first_seen)) FROM gapcheck_gaps WHERE resolved_at IS NOT NULL)::float AS max_resolved_delay_seconds,
      (SELECT count(*) FROM gapcheck_violations WHERE kind = 'duplicate')::int AS duplicates,
      (SELECT count(*) FROM gapcheck_violations WHERE kind = 'out_of_order')::int AS out_of_order`);
  const r = rows[0];
  return {
    sources: r.sources,
    tracked_rows: Number(r.tracked_rows),
    open_gaps: r.open_gaps,
    open_missing_events: Number(r.open_missing_events),
    lost_gaps: r.lost_gaps,
    lost_events: Number(r.lost_events),
    resolved_gaps: r.resolved_gaps,
    max_resolved_delay_seconds: r.max_resolved_delay_seconds,
    duplicates: r.duplicates,
    out_of_order: r.out_of_order,
  };
}

export const isClean = (s: Summary) => s.lost_gaps === 0 && s.duplicates === 0 && s.out_of_order === 0;

async function main() {
  const once = process.argv.includes('--once');
  const num = (name: string, d: number) => (process.env[name] ? Number(process.env[name]) : d);
  const opts: GapcheckOptions = {
    graceSeconds: num('GRACE_SECONDS', defaultOptions.graceSeconds),
    lostAfterSeconds: num('LOST_AFTER_SECONDS', defaultOptions.lostAfterSeconds),
    batchSize: defaultOptions.batchSize,
  };
  const pool = new pg.Pool({
    connectionString: process.env.DATABASE_URL ?? 'postgresql://postgres:postgres@localhost:5432/pulsestream',
    max: 3,
  });

  let gauges: ((s: Summary) => void) | undefined;
  if (!once && process.env.METRICS_PORT) {
    const [{ default: http }, prom] = await Promise.all([import('http'), import('prom-client')]);
    const reg = new prom.Registry();
    const g = (name: string, help: string) => new prom.Gauge({ name, help, registers: [reg] });
    const m = {
      sources: g('gapcheck_sources', 'Sources being tracked'),
      open: g('gapcheck_open_missing_events', 'Events currently missing (within the loss deadline)'),
      lost: g('gapcheck_lost_events', 'Events missing past the loss deadline'),
      dups: g('gapcheck_duplicates_total', 'Duplicate (source, seq) rows found'),
      ooo: g('gapcheck_out_of_order_total', 'Out-of-order writes found'),
      delay: g('gapcheck_max_resolved_delay_seconds', 'Longest time a gap stayed open before filling in'),
    };
    gauges = (s) => {
      m.sources.set(s.sources); m.open.set(s.open_missing_events); m.lost.set(s.lost_events);
      m.dups.set(s.duplicates); m.ooo.set(s.out_of_order); m.delay.set(s.max_resolved_delay_seconds ?? 0);
    };
    http.createServer(async (_req, res) => {
      res.setHeader('Content-Type', reg.contentType);
      res.end(await reg.metrics());
    }).listen(Number(process.env.METRICS_PORT));
  }

  const tick = async () => {
    await runPass(pool, opts);
    const s = await summarize(pool);
    gauges?.(s);
    console.log(JSON.stringify({ at: new Date().toISOString(), ...s }));
    return s;
  };

  if (once) {
    const s = await tick();
    await pool.end();
    process.exit(isClean(s) ? 0 : 1);
  }
  const interval = num('INTERVAL_SECONDS', 60) * 1000;
  for (;;) {
    try { await tick(); } catch (e) { console.error('gapcheck pass failed:', e); }
    await new Promise((r) => setTimeout(r, interval));
  }
}

if (import.meta.url === `file://${process.argv[1]}`) {
  main().catch((e) => { console.error(e); process.exit(1); });
}
