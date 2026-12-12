-- The resume cursor and the lower bound of the last acknowledged REQ are
-- different clocks. Keep the requested bound alongside the relay's EOSE.
ALTER TABLE ingest_checkpoints ADD COLUMN eose_since bigint;
