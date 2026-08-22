/**
 * ACL service — manages document sharing with role-based access.
 * 
 * Roles: viewer, commenter, editor.
 * Only the document owner can manage ACL entries.
 */

import { getPool } from '../db.js';
import type { DocumentRole } from '@collab/protocol';

export interface AclEntry {
  docId: string;
  userId: string;
  userEmail: string;
  userDisplayName: string;
  role: DocumentRole;
  grantedBy: string;
}

export class AclService {
  /**
   * Share a document with a user (by email). Upserts the ACL entry.
   * Returns the created/updated ACL entry, or null if the target user doesn't exist.
   */
  async share(
    docId: string,
    targetEmail: string,
    role: DocumentRole,
    grantedBy: string,
  ): Promise<AclEntry | null> {
    const pool = getPool();

    // Resolve target user by email
    const userResult = await pool.query(
      `SELECT id, email, display_name AS "displayName" FROM users WHERE email = $1`,
      [targetEmail],
    );

    if (userResult.rows.length === 0) return null;

    const targetUser = userResult.rows[0] as { id: string; email: string; displayName: string };

    // Prevent sharing with the owner (they already have implicit editor)
    const ownerCheck = await pool.query(
      `SELECT owner_id FROM documents WHERE id = $1`,
      [docId],
    );
    if (ownerCheck.rows[0]?.owner_id === targetUser.id) {
      return null; // Owner doesn't need an ACL entry
    }

    // Upsert the ACL entry
    await pool.query(
      `INSERT INTO document_acl (doc_id, user_id, role, granted_by)
       VALUES ($1, $2, $3, $4)
       ON CONFLICT (doc_id, user_id) DO UPDATE SET role = $3, granted_by = $4`,
      [docId, targetUser.id, role, grantedBy],
    );

    return {
      docId,
      userId: targetUser.id,
      userEmail: targetUser.email,
      userDisplayName: targetUser.displayName,
      role,
      grantedBy,
    };
  }

  /**
   * List all ACL entries for a document.
   */
  async listForDoc(docId: string): Promise<AclEntry[]> {
    const pool = getPool();

    const result = await pool.query(
      `SELECT acl.doc_id AS "docId", acl.user_id AS "userId",
              u.email AS "userEmail", u.display_name AS "userDisplayName",
              acl.role, acl.granted_by AS "grantedBy"
       FROM document_acl acl
       JOIN users u ON u.id = acl.user_id
       WHERE acl.doc_id = $1
       ORDER BY u.display_name`,
      [docId],
    );

    return result.rows as AclEntry[];
  }

  /**
   * Remove a user's access to a document.
   */
  async revoke(docId: string, userId: string): Promise<boolean> {
    const pool = getPool();

    const result = await pool.query(
      `DELETE FROM document_acl WHERE doc_id = $1 AND user_id = $2`,
      [docId, userId],
    );

    return (result.rowCount ?? 0) > 0;
  }
}
