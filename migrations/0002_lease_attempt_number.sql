-- Add explicit lease_attempt_number tracking for Phase 1/Phase 2 lease recovery
ALTER TABLE webhook_jobs ADD COLUMN lease_attempt_number INTEGER;
