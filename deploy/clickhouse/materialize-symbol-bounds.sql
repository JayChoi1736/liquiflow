-- Existing volumes only. Apply 01-schema.sql first. Each mutation waits
-- for local completion before the next table starts. Safe to rerun.
SET mutations_sync = 1;

ALTER TABLE md.trades MATERIALIZE PROJECTION symbol_bounds;
ALTER TABLE md.bbo MATERIALIZE PROJECTION symbol_bounds;
ALTER TABLE md.depth MATERIALIZE PROJECTION symbol_bounds;