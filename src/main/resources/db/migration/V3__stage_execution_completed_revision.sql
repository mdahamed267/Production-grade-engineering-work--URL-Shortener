-- Tracks, per (saga, stage), which saga revision that stage most recently
-- completed for. Needed to make dynamic re-planning correct: comparing an
-- incoming event's revision against the saga's current (already-bumped)
-- global revision counter cannot distinguish "this stage already handled
-- the new revision" from "this stage hasn't seen the new revision yet".
ALTER TABLE stage_executions ADD COLUMN completed_revision INT NOT NULL DEFAULT -1;
