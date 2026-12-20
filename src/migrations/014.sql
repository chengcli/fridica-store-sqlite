-- Keep the watch, its claims and timers in the same transaction as the
-- thread binding. Existing watches with no timer are immediately eligible.
CREATE INDEX IF NOT EXISTS threads_watch_due
    ON threads(COALESCE(json_extract(context_json,'$.jira_watch.next_due'),0), id)
    WHERE control='active' AND json_type(context_json,'$.jira_sprint')='text';

-- Versioned projections double as command receipts. A duplicate must
-- recover the original outcome even after the head has moved on.
CREATE TABLE coordination_decisions (
    stream TEXT NOT NULL,
    revision INTEGER NOT NULL CHECK (revision > 0),
    origin TEXT NOT NULL,
    command_id TEXT NOT NULL,
    digest TEXT NOT NULL,
    projection_json TEXT NOT NULL CHECK (json_valid(projection_json)),
    created REAL NOT NULL,
    PRIMARY KEY (stream, revision),
    UNIQUE (stream, origin, command_id)
);
