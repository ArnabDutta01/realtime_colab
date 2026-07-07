-- Migration 001: Initial schema for the real-time collaboration platform.
--
-- Tables: users, documents, document_acl, document_updates, document_snapshots
--
-- Requires: citext extension (for case-insensitive email).

BEGIN;

CREATE EXTENSION IF NOT EXISTS citext;

-- ---------------------------------------------------------------------------
-- Users
-- ---------------------------------------------------------------------------

CREATE TABLE users (
  id            UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  email         CITEXT UNIQUE NOT NULL,
  display_name  TEXT NOT NULL,
  avatar_color  CHAR(7) NOT NULL DEFAULT '#5b8def',
  created_at    TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- ---------------------------------------------------------------------------
-- Documents
-- ---------------------------------------------------------------------------

CREATE TABLE documents (
  id            UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  owner_id      UUID NOT NULL REFERENCES users(id),
  title         TEXT NOT NULL DEFAULT 'Untitled',
  is_deleted    BOOLEAN NOT NULL DEFAULT false,
  created_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
  updated_at    TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX idx_documents_owner ON documents(owner_id) WHERE NOT is_deleted;

-- ---------------------------------------------------------------------------
-- Access Control List
-- ---------------------------------------------------------------------------

CREATE TABLE document_acl (
  doc_id     UUID NOT NULL REFERENCES documents(id) ON DELETE CASCADE,
  user_id    UUID NOT NULL REFERENCES users(id),
  role       TEXT NOT NULL CHECK (role IN ('viewer','commenter','editor')),
  granted_by UUID NOT NULL REFERENCES users(id),
  PRIMARY KEY (doc_id, user_id)
);

CREATE INDEX idx_document_acl_user ON document_acl(user_id);

-- ---------------------------------------------------------------------------
-- Append-only CRDT update log
--
-- Hot table: minimal indexes. BRIN on seq gives cheap range scans for
-- hydration (seq > snapshot.upToSeq) without the write amplification of B-tree.
-- ---------------------------------------------------------------------------

CREATE TABLE document_updates (
  doc_id     UUID   NOT NULL REFERENCES documents(id) ON DELETE CASCADE,
  seq        BIGINT NOT NULL,
  update     BYTEA  NOT NULL,
  origin_uid UUID   NOT NULL,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY (doc_id, seq)
);

-- BRIN index on seq within each doc — optimised for the append-only pattern.
-- Hydration queries filter `WHERE doc_id = $1 AND seq > $2` and scan forward.
CREATE INDEX idx_document_updates_seq_brin
  ON document_updates USING BRIN (doc_id, seq)
  WITH (pages_per_range = 32);

-- ---------------------------------------------------------------------------
-- Snapshots (compacted state)
-- ---------------------------------------------------------------------------

CREATE TABLE document_snapshots (
  doc_id      UUID   NOT NULL REFERENCES documents(id) ON DELETE CASCADE,
  up_to_seq   BIGINT NOT NULL,
  state       BYTEA,
  state_url   TEXT,
  state_sha   BYTEA  NOT NULL,
  label       TEXT,
  created_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY (doc_id, up_to_seq),
  CHECK (state IS NOT NULL OR state_url IS NOT NULL)
);

COMMIT;
