/**
 * Document service — CRUD operations with ACL-based authorization.
 * 
 * Owners have implicit 'editor' role. Soft-delete sets is_deleted = true
 * (30-day purge handled by a background job, not this service).
 */

import { getPool } from '../db.js';
import type { DocumentRole } from '@collab/protocol';

export interface Document {
  id: string;
  ownerId: string;
  title: string;
  isDeleted: boolean;
  createdAt: Date;
  updatedAt: Date;
}

export interface DocumentWithRole extends Document {
  role: DocumentRole;
}

export class DocService {
  /**
   * Create a new document owned by the given user.
   * Also creates an 'editor' ACL entry for the owner.
   */
  async create(ownerId: string, title: string = 'Untitled'): Promise<Document> {
    const pool = getPool();

    const result = await pool.query(
      `INSERT INTO documents (owner_id, title)
       VALUES ($1, $2)
       RETURNING id, owner_id AS "ownerId", title, is_deleted AS "isDeleted",
                 created_at AS "createdAt", updated_at AS "updatedAt"`,
      [ownerId, title],
    );

    return result.rows[0] as Document;
  }

  /**
   * List all documents accessible to a user (owned + shared, excluding deleted).
   * Returns documents with the user's role on each.
   */
  async listForUser(userId: string): Promise<DocumentWithRole[]> {
    const pool = getPool();

    const result = await pool.query(
      `SELECT d.id, d.owner_id AS "ownerId", d.title,
              d.is_deleted AS "isDeleted",
              d.created_at AS "createdAt", d.updated_at AS "updatedAt",
              CASE
                WHEN d.owner_id = $1 THEN 'editor'
                ELSE COALESCE(acl.role, 'viewer')
              END AS role
       FROM documents d
       LEFT JOIN document_acl acl ON acl.doc_id = d.id AND acl.user_id = $1
       WHERE d.is_deleted = false
         AND (d.owner_id = $1 OR acl.user_id IS NOT NULL)
       ORDER BY d.updated_at DESC`,
      [userId],
    );

    return result.rows as DocumentWithRole[];
  }

  /**
   * Get a single document if the user has access.
   */
  async getForUser(docId: string, userId: string): Promise<DocumentWithRole | null> {
    const pool = getPool();

    const result = await pool.query(
      `SELECT d.id, d.owner_id AS "ownerId", d.title,
              d.is_deleted AS "isDeleted",
              d.created_at AS "createdAt", d.updated_at AS "updatedAt",
              CASE
                WHEN d.owner_id = $1 THEN 'editor'
                ELSE COALESCE(acl.role, NULL)
              END AS role
       FROM documents d
       LEFT JOIN document_acl acl ON acl.doc_id = d.id AND acl.user_id = $1
       WHERE d.id = $2
         AND d.is_deleted = false
         AND (d.owner_id = $1 OR acl.user_id IS NOT NULL)`,
      [userId, docId],
    );

    return (result.rows[0] as DocumentWithRole) ?? null;
  }

  /**
   * Rename a document. Only the owner can rename.
   */
  async rename(docId: string, userId: string, newTitle: string): Promise<Document | null> {
    const pool = getPool();

    const result = await pool.query(
      `UPDATE documents
       SET title = $1, updated_at = now()
       WHERE id = $2 AND owner_id = $3 AND is_deleted = false
       RETURNING id, owner_id AS "ownerId", title, is_deleted AS "isDeleted",
                 created_at AS "createdAt", updated_at AS "updatedAt"`,
      [newTitle, docId, userId],
    );

    return (result.rows[0] as Document) ?? null;
  }

  /**
   * Soft-delete a document. Only the owner can delete.
   */
  async softDelete(docId: string, userId: string): Promise<boolean> {
    const pool = getPool();

    const result = await pool.query(
      `UPDATE documents
       SET is_deleted = true, updated_at = now()
       WHERE id = $1 AND owner_id = $2 AND is_deleted = false`,
      [docId, userId],
    );

    return (result.rowCount ?? 0) > 0;
  }

  /**
   * Resolve the user's role for a document (owner check + ACL lookup).
   * Returns null if the user has no access.
   */
  async resolveRole(docId: string, userId: string): Promise<DocumentRole | null> {
    const pool = getPool();

    // Check ownership first
    const ownerCheck = await pool.query(
      `SELECT 1 FROM documents WHERE id = $1 AND owner_id = $2 AND is_deleted = false`,
      [docId, userId],
    );
    if ((ownerCheck.rowCount ?? 0) > 0) return 'editor';

    // Check ACL
    const aclCheck = await pool.query(
      `SELECT acl.role FROM document_acl acl
       JOIN documents d ON d.id = acl.doc_id
       WHERE acl.doc_id = $1 AND acl.user_id = $2 AND d.is_deleted = false`,
      [docId, userId],
    );

    return (aclCheck.rows[0]?.role as DocumentRole) ?? null;
  }
}
