/**
 * Share dialog — manage document sharing with users by email.
 */

import { useState, useEffect } from 'react';
import * as api from '../api.ts';
import type { DocInfo, AclEntry } from '../api.ts';

interface Props {
  doc: DocInfo;
  onClose: () => void;
}

export default function ShareDialog({ doc, onClose }: Props) {
  const [entries, setEntries] = useState<AclEntry[]>([]);
  const [email, setEmail] = useState('');
  const [role, setRole] = useState<string>('editor');
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState<string | null>(null);

  useEffect(() => {
    api.listAcl(doc.id).then(({ acl }) => setEntries(acl)).catch(() => {});
  }, [doc.id]);

  const handleShare = async (e: React.FormEvent) => {
    e.preventDefault();
    if (!email.trim()) return;
    setLoading(true);
    setError(null);
    try {
      const { acl } = await api.shareDoc(doc.id, email.trim(), role);
      setEntries(prev => [...prev.filter(e => e.userId !== acl.userId), acl]);
      setEmail('');
    } catch (err) {
      setError(err instanceof api.ApiError ? err.message : 'Failed to share');
    } finally {
      setLoading(false);
    }
  };

  const handleRevoke = async (userId: string) => {
    await api.revokeAccess(doc.id, userId);
    setEntries(prev => prev.filter(e => e.userId !== userId));
  };

  return (
    <div className="modal-overlay" onClick={onClose}>
      <div className="modal-content" onClick={e => e.stopPropagation()} id="share-dialog">
        <div style={{ display: 'flex', alignItems: 'center', justifyContent: 'space-between', marginBottom: 'var(--space-lg)' }}>
          <h2 className="modal-title" style={{ margin: 0 }}>Share "{doc.title}"</h2>
          <button className="btn-icon" onClick={onClose}>✕</button>
        </div>

        <form onSubmit={handleShare} style={{ display: 'flex', gap: 'var(--space-sm)', marginBottom: 'var(--space-lg)' }}>
          <input value={email} onChange={e => setEmail(e.target.value)} placeholder="Email address" type="email" required style={{ flex: 1 }} id="share-email" />
          <select value={role} onChange={e => setRole(e.target.value)} style={{ width: 120 }} id="share-role">
            <option value="editor">Editor</option>
            <option value="commenter">Commenter</option>
            <option value="viewer">Viewer</option>
          </select>
          <button className="btn btn-primary" type="submit" disabled={loading} id="share-submit">
            {loading ? <span className="spinner" style={{ width: 14, height: 14 }} /> : 'Share'}
          </button>
        </form>

        {error && <div style={{ padding: 'var(--space-sm) var(--space-md)', background: 'rgba(239,68,68,0.1)', border: '1px solid rgba(239,68,68,0.3)', borderRadius: 'var(--radius-sm)', color: 'var(--accent-danger)', fontSize: 'var(--font-size-sm)', marginBottom: 'var(--space-md)' }}>{error}</div>}

        {entries.length > 0 && (
          <div style={{ display: 'flex', flexDirection: 'column', gap: 'var(--space-sm)' }}>
            <div style={{ fontSize: 'var(--font-size-xs)', color: 'var(--text-muted)', textTransform: 'uppercase', letterSpacing: 0.5, fontWeight: 600 }}>People with access</div>
            {entries.map(entry => (
              <div key={entry.userId} style={{ display: 'flex', alignItems: 'center', justifyContent: 'space-between', padding: 'var(--space-sm)', borderRadius: 'var(--radius-sm)', background: 'var(--surface-2)' }}>
                <div>
                  <div style={{ fontSize: 'var(--font-size-sm)', fontWeight: 500 }}>{entry.userDisplayName}</div>
                  <div style={{ fontSize: 'var(--font-size-xs)', color: 'var(--text-muted)' }}>{entry.userEmail}</div>
                </div>
                <div style={{ display: 'flex', alignItems: 'center', gap: 'var(--space-sm)' }}>
                  <span style={{ fontSize: 'var(--font-size-xs)', color: 'var(--text-secondary)', padding: '2px 8px', background: 'var(--surface-3)', borderRadius: 'var(--radius-sm)' }}>{entry.role}</span>
                  <button className="btn-icon" onClick={() => handleRevoke(entry.userId)} style={{ color: 'var(--accent-danger)' }} title="Remove">✕</button>
                </div>
              </div>
            ))}
          </div>
        )}
      </div>
    </div>
  );
}
