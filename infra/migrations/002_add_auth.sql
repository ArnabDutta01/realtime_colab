-- Migration 002: Add authentication support.
--
-- Adds password_hash to users table for bcrypt-based auth.

BEGIN;

ALTER TABLE users ADD COLUMN password_hash TEXT;

-- For existing rows (if any), set a placeholder that can never match bcrypt verify
UPDATE users SET password_hash = '!' WHERE password_hash IS NULL;

ALTER TABLE users ALTER COLUMN password_hash SET NOT NULL;

COMMIT;
