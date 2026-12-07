CREATE TABLE retention_scan_cursor (
    target text PRIMARY KEY,
    last_id text NOT NULL DEFAULT '',
    last_subkey text NOT NULL DEFAULT ''
);
INSERT INTO retention_scan_cursor (target) VALUES ('search_documents_orphan'), ('applied_stat_deltas');

CREATE TABLE worker_maintenance_schedule (
    target text PRIMARY KEY,
    next_due_at timestamptz NOT NULL
);

CREATE TABLE meilisearch_cleanup_generation (
    index_uid text PRIMARY KEY,
    created_at timestamptz NOT NULL
);
