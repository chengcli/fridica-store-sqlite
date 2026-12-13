-- A thread's pinned ledger (fridica-core `memory`): standing requests, owner
-- rulings and commitments, kept per key until retired. Every write is a new
-- revision; readers take the latest revision of each key.
CREATE TABLE IF NOT EXISTS thread_memory (
    session_id TEXT NOT NULL REFERENCES threads (id),
    kind TEXT NOT NULL,
    key TEXT NOT NULL,
    revision INTEGER NOT NULL,
    data_json TEXT NOT NULL,
    actor TEXT NOT NULL,
    retired INTEGER NOT NULL DEFAULT 0,
    created REAL NOT NULL,
    PRIMARY KEY (session_id, kind, key, revision)
);
