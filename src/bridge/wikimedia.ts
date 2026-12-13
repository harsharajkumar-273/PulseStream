/**
 * Bridge: Wikimedia's public "recent changes" stream -> PulseStream's POST /v1/events.
 *
 * Every change is numbered per wiki (source "wikimedia/<run>/<wiki>", seq 1,2,3,...)
 * the moment it is read, BEFORE it is sent. So anything lost afterwards -- a failed
 * request, a dropped Kafka message, a dead-lettered event -- is a missing number
 * that the gap checker (src/gapcheck.ts) will find. The run id changes on every
 * process start, so a restart begins fresh sources instead of faking gaps or
 * duplicates.
 *
 * Delivery: per-wiki in-order queues; a 429/5xx/network error is retried with the
 * same Idempotency-Key and body (derived from source+seq), honouring Retry-After.
 * Other 4xx responses (including 400 after the gateway's 24 h window for tracked
 * events) are permanent: the event is counted as rejected and shows up as a gap.
 *
 * Env: GATEWAY_URL (http://localhost:3000)  API_KEY  STREAM_URL  MAX_QUEUED (50000)
 *      CONTACT (optional, appended to the User-Agent as Wikimedia asks of clients)
 */
import { createHash, randomBytes } from 'crypto';

export const NAMESPACE = '6ba7b811-9dad-11d1-80b4-00c04fd430c8'; // RFC 4122 URL namespace

/** RFC 4122 version-5 UUID: the same input always gives the same id. */
export function uuidV5(name: string, namespace = NAMESPACE): string {
  const h = createHash('sha1').update(Buffer.from(namespace.replace(/-/g, ''), 'hex')).update(name).digest();
  h[6] = (h[6] & 0x0f) | 0x50;
  h[8] = (h[8] & 0x3f) | 0x80;
  const x = h.subarray(0, 16).toString('hex');
  return `${x.slice(0, 8)}-${x.slice(8, 12)}-${x.slice(12, 16)}-${x.slice(16, 20)}-${x.slice(20)}`;
}

export interface WikiChange {
  type?: string;
  wiki?: string;
  timestamp?: number; // seconds
  length?: { old?: number; new?: number };
}

export interface GatewayEvent {
  idempotencyKey: string;
  body: Record<string, unknown>;
}

/** Maps one change to the gateway's event format. Returns null for unusable records. */
export function toEvent(change: WikiChange, runId: string, seq: number, now = Date.now()): GatewayEvent | null {
  if (!change.wiki || !change.type) return null;
  const source = `wikimedia/${runId}/${change.wiki}`;
  const delta = (change.length?.new ?? 0) - (change.length?.old ?? 0);
  return {
    idempotencyKey: uuidV5(`${source}:${seq}`),
    body: {
      deviceId: uuidV5(source),
      eventType: `wiki_${change.type}`.slice(0, 50),
      value: change.type === 'edit' || change.type === 'new' ? delta : 0,
      // Receive time. The gateway allows tracked (source+seq) events to be up to 24 h old,
      // so retries across a long outage still get through with this same timestamp.
      timestamp: now,
      source,
      seq,
      metadata: { wiki: change.wiki, eventTime: (change.timestamp ?? 0) * 1000 },
    },
  };
}

/** Incremental Server-Sent-Events parser: feed it text chunks, get {id, data} messages. */
export class SseParser {
  private buf = '';
  private data: string[] = [];
  private id: string | undefined;
  push(chunk: string): { id?: string; data: string }[] {
    this.buf += chunk;
    const out: { id?: string; data: string }[] = [];
    let nl: number;
    while ((nl = this.buf.search(/\r\n|\n|\r/)) >= 0) {
      const line = this.buf.slice(0, nl);
      this.buf = this.buf.slice(nl + (this.buf.startsWith('\r\n', nl) ? 2 : 1));
      if (line === '') {
        if (this.data.length) out.push({ id: this.id, data: this.data.join('\n') });
        this.data = [];
      } else if (line.startsWith('data:')) this.data.push(line.slice(5).replace(/^ /, ''));
      else if (line.startsWith('id:')) this.id = line.slice(3).replace(/^ /, '');
    }
    return out;
  }
}

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

async function main() {
  const GATEWAY = process.env.GATEWAY_URL ?? 'http://localhost:3000';
  const API_KEY = process.env.API_KEY ?? 'ps_live_test_key_abc123xyz';
  const STREAM = process.env.STREAM_URL ?? 'https://stream.wikimedia.org/v2/stream/recentchange';
  const MAX_QUEUED = Number(process.env.MAX_QUEUED ?? 50_000);
  const UA = `PulseStream-bridge/1.0 (${process.env.CONTACT ?? 'https://github.com/harsharajkumar-273/pulsestream'})`;
  const runId = randomBytes(3).toString('hex');

  const seqs = new Map<string, number>();
  const queues = new Map<string, Promise<void>>();
  const stats = { read: 0, sent: 0, retried: 0, rejected: 0, shed: 0, queued: 0 };

  async function deliver(ev: GatewayEvent): Promise<void> {
    for (let attempt = 0; ; attempt++) {
      let wait = Math.min(30_000, 500 * 2 ** Math.min(attempt, 6));
      try {
        const res = await fetch(`${GATEWAY}/v1/events`, {
          method: 'POST',
          headers: { 'Content-Type': 'application/json', 'x-api-key': API_KEY, 'Idempotency-Key': ev.idempotencyKey },
          body: JSON.stringify(ev.body), // identical on every retry, or the idempotency check rightly refuses it
        });
        if (res.status === 202 || res.status === 200) return void stats.sent++;
        if (res.status === 429 || res.status === 503) {
          const ra = Number(res.headers.get('retry-after'));
          if (ra > 0) wait = ra * 1000;
        } else if (res.status === 409 || res.status >= 500) {
          // already in flight, or transient server error: retry the same key
        } else {
          console.error(`rejected ${res.status}: ${(await res.text()).slice(0, 200)}`);
          return void stats.rejected++;
        }
      } catch { /* network error: retry */ }
      stats.retried++;
      await sleep(wait);
    }
  }

  function enqueue(wiki: string, ev: GatewayEvent) {
    if (stats.queued >= MAX_QUEUED) { stats.shed++; return; } // numbered, never sent: the checker will report the gap
    stats.queued++;
    const tail = queues.get(wiki) ?? Promise.resolve();
    queues.set(wiki, tail.then(() => deliver(ev)).finally(() => { stats.queued--; }));
  }

  setInterval(() => console.log(JSON.stringify({ at: new Date().toISOString(), runId, ...stats })), 60_000);

  let lastEventId: string | undefined;
  for (;;) {
    try {
      const res = await fetch(STREAM, {
        headers: { Accept: 'text/event-stream', 'User-Agent': UA, ...(lastEventId ? { 'Last-Event-ID': lastEventId } : {}) },
      });
      if (!res.ok || !res.body) throw new Error(`stream HTTP ${res.status}`);
      const parser = new SseParser();
      const dec = new TextDecoder();
      for await (const chunk of res.body as unknown as AsyncIterable<Uint8Array>) {
        for (const m of parser.push(dec.decode(chunk, { stream: true }))) {
          if (m.id) lastEventId = m.id;
          let change: WikiChange;
          try { change = JSON.parse(m.data); } catch { continue; }
          const wiki = change.wiki;
          if (!wiki) continue;
          const seq = (seqs.get(wiki) ?? 0) + 1;
          const ev = toEvent(change, runId, seq);
          if (!ev) continue;
          seqs.set(wiki, seq);
          stats.read++;
          enqueue(wiki, ev);
        }
      }
      console.error('stream ended, reconnecting');
    } catch (e) {
      console.error('stream error, reconnecting in 5s:', (e as Error).message);
    }
    await sleep(5000);
  }
}

if (import.meta.url === `file://${process.argv[1]}`) {
  main().catch((e) => { console.error(e); process.exit(1); });
}
