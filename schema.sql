-- PostgreSQL Schema Definition for PulseStream

-- Enable UUID extension if not enabled
CREATE EXTENSION IF NOT EXISTS "uuid-ossp";

-- 1. Clients Table (For API Key Authentication)
CREATE TABLE IF NOT EXISTS clients (
    id UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    api_key VARCHAR(255) UNIQUE NOT NULL,
    name VARCHAR(255) NOT NULL,
    active BOOLEAN DEFAULT TRUE,
    created_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP
);

-- 2. Events Table (For Ingested Metrics)
-- The primary key 'id' represents the unique Idempotency-Key sent by the client.
-- This enforces database-level idempotency natively.
CREATE TABLE IF NOT EXISTS events (
    id UUID PRIMARY KEY,
    device_id UUID NOT NULL,
    event_type VARCHAR(50) NOT NULL,
    value DOUBLE PRECISION NOT NULL,
    timestamp BIGINT NOT NULL,
    created_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP
);

-- Delivery-tracking columns (used by the gap checker, src/gapcheck.ts).
-- A source numbers its events 1,2,3,... ; (source, seq) lets the checker prove
-- every event arrived exactly once. ingest_order is the order rows were written.
-- Nullable: events from clients that don't send a source/seq are simply not tracked.
ALTER TABLE events ADD COLUMN IF NOT EXISTS source TEXT;
ALTER TABLE events ADD COLUMN IF NOT EXISTS seq BIGINT;
ALTER TABLE events ADD COLUMN IF NOT EXISTS ingest_order BIGSERIAL;
-- Optional client-supplied key/value pairs, kept as sent.
ALTER TABLE events ADD COLUMN IF NOT EXISTS metadata JSONB;
-- A numbered event is stored at most once, even if a client retries with a new
-- Idempotency-Key. On an existing database this fails if duplicates are already
-- stored; find them first with:
--   SELECT source, seq, count(*) FROM events WHERE source IS NOT NULL
--   GROUP BY source, seq HAVING count(*) > 1;
CREATE UNIQUE INDEX IF NOT EXISTS uq_events_source_seq ON events (source, seq) WHERE source IS NOT NULL;
DROP INDEX IF EXISTS idx_events_source_seq;
CREATE INDEX IF NOT EXISTS idx_events_ingest_order ON events (ingest_order);

-- Gap checker state and findings.
CREATE TABLE IF NOT EXISTS gapcheck_sources (
    source TEXT PRIMARY KEY,
    settled_through BIGINT NOT NULL DEFAULT 0, -- every seq <= this is present or declared lost
    last_seq BIGINT NOT NULL DEFAULT 0,        -- seq of the last row seen in ingest order
    first_seen TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS gapcheck_meta (
    id BOOLEAN PRIMARY KEY DEFAULT TRUE CHECK (id),
    order_through BIGINT NOT NULL DEFAULT 0    -- ingest_order already checked for dupes/order
);
INSERT INTO gapcheck_meta DEFAULT VALUES ON CONFLICT DO NOTHING;
CREATE TABLE IF NOT EXISTS gapcheck_gaps (
    source TEXT NOT NULL,
    from_seq BIGINT NOT NULL,
    to_seq BIGINT NOT NULL,
    first_seen TIMESTAMPTZ NOT NULL DEFAULT now(),
    resolved_at TIMESTAMPTZ,                   -- the missing events showed up late
    lost_at TIMESTAMPTZ,                       -- still missing after the loss deadline
    PRIMARY KEY (source, from_seq)
);
CREATE TABLE IF NOT EXISTS gapcheck_violations (
    id BIGSERIAL PRIMARY KEY,
    kind TEXT NOT NULL CHECK (kind IN ('duplicate', 'out_of_order')),
    source TEXT NOT NULL,
    seq BIGINT NOT NULL,
    detail TEXT,
    seen_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Index for querying metrics by device and type
CREATE INDEX IF NOT EXISTS idx_events_device_type ON events (device_id, event_type);
-- Index for querying metrics by timestamp (useful for timeseries aggregation)
CREATE INDEX IF NOT EXISTS idx_events_timestamp ON events (timestamp DESC);

-- Seed a default test client (we can use this key for development)
INSERT INTO clients (api_key, name, active)
VALUES ('ps_live_test_key_abc123xyz', 'Developer Test IoT Device', true)
ON CONFLICT (api_key) DO NOTHING;
