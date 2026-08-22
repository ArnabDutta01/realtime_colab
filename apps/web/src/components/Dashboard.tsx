import { useState } from 'react';
import { useAuth } from '../hooks/useAuth.tsx';
import { useDocuments } from '../hooks/useDocuments.ts';
import ShareDialog from './ShareDialog.tsx';
import type { DocInfo } from '../api.ts';

interface Props { onOpenDoc: (id: string) => void; }

export default function Dashboard({ onOpenDoc }: Props) {
  const { user, logout } = useAuth();
  const { docs, loading, create, rename, remove } = useDocuments();
  const [renamingId, setRenamingId] = useState<string | null>(null);
  const [renameValue, setRenameValue] = useState('');
  const [shareDoc, setShareDoc] = useState<DocInfo | null>(null);
  const [creating, setCreating] = useState(false);

  const handleCreate = async () => {
    setCreating(true);
    try { const doc = await create(); onOpenDoc(doc.id); } finally { setCreating(false); }
  };

  const handleRenameSubmit = async (e: React.FormEvent) => {
    e.preventDefault();
    if (renamingId && renameValue.trim()) { await rename(renamingId, renameValue.trim()); setRenamingId(null); }
  };

  const timeAgo = (d: string) => {
    const m = Math.floor((Date.now() - new Date(d).getTime()) / 60000);
    if (m < 1) return 'just now';
    if (m < 60) return `${m}m ago`;
    const h = Math.floor(m / 60);
    if (h < 24) return `${h}h ago`;
    return `${Math.floor(h / 24)}d ago`;
  };

  return (
    <div style={{ minHeight: '100vh', background: 'var(--surface-0)' }}>
      <header style={{ padding: 'var(--space-md) var(--space-xl)', display: 'flex', alignItems: 'center', justifyContent: 'space-between', borderBottom: '1px solid var(--border-subtle)', background: 'var(--glass-bg)', backdropFilter: 'blur(16px)', position: 'sticky', top: 0, zIndex: 400 }}>
        <div style={{ display: 'flex', alignItems: 'center', gap: 'var(--space-sm)' }}>
          <div style={{ width: 32, height: 32, borderRadius: 'var(--radius-sm)', background: 'linear-gradient(135deg, var(--accent-primary), #8b5cf6)', display: 'flex', alignItems: 'center', justifyContent: 'center', fontSize: 16, fontWeight: 700, color: 'white' }}>C</div>
          <span style={{ fontWeight: 600, fontSize: 'var(--font-size-lg)' }}>Collab</span>
        </div>
        <div style={{ display: 'flex', alignItems: 'center', gap: 'var(--space-md)' }}>
          <div style={{ display: 'flex', alignItems: 'center', gap: 'var(--space-sm)' }}>
            <div style={{ width: 28, height: 28, borderRadius: '50%', background: user?.avatarColor, display: 'flex', alignItems: 'center', justifyContent: 'center', fontSize: 12, fontWeight: 600, color: 'white' }}>{user?.displayName?.[0]?.toUpperCase()}</div>
            <span style={{ fontSize: 'var(--font-size-sm)', color: 'var(--text-secondary)' }}>{user?.displayName}</span>
          </div>
          <button className="btn btn-ghost btn-sm" onClick={logout}>Sign Out</button>
        </div>
      </header>

      <main style={{ maxWidth: 900, margin: '0 auto', padding: 'var(--space-2xl) var(--space-xl)' }}>
        <div style={{ display: 'flex', alignItems: 'center', justifyContent: 'space-between', marginBottom: 'var(--space-xl)' }}>
          <h1 style={{ fontSize: 'var(--font-size-2xl)', fontWeight: 700, background: 'linear-gradient(135deg, var(--text-primary), var(--accent-primary-hover))', WebkitBackgroundClip: 'text', WebkitTextFillColor: 'transparent' }}>Your Documents</h1>
          <button className="btn btn-primary" onClick={handleCreate} disabled={creating} id="create-doc-btn">
            {creating ? <span className="spinner" /> : <><svg width="16" height="16" viewBox="0 0 16 16" fill="none"><path d="M8 3v10M3 8h10" stroke="currentColor" strokeWidth="2" strokeLinecap="round" /></svg> New Document</>}
          </button>
        </div>

        {loading ? (
          <div style={{ display: 'flex', justifyContent: 'center', padding: 'var(--space-3xl)' }}><span className="spinner" style={{ width: 32, height: 32 }} /></div>
        ) : docs.length === 0 ? (
          <div style={{ textAlign: 'center', padding: 'var(--space-3xl)', color: 'var(--text-muted)', animation: 'fadeIn var(--duration-normal) var(--ease-out)' }}>
            <div style={{ fontSize: 48, marginBottom: 'var(--space-md)', opacity: 0.5 }}>📝</div>
            <p style={{ fontSize: 'var(--font-size-lg)' }}>No documents yet</p>
            <p style={{ fontSize: 'var(--font-size-sm)' }}>Create your first document to get started</p>
          </div>
        ) : (
          <div style={{ display: 'flex', flexDirection: 'column', gap: 'var(--space-sm)' }}>
            {docs.map((doc, i) => (
              <div key={doc.id} className="card" style={{ display: 'flex', alignItems: 'center', justifyContent: 'space-between', padding: 'var(--space-md) var(--space-lg)', cursor: 'pointer', animation: `fadeInUp ${0.3 + i * 0.05}s var(--ease-out)` }} onClick={() => onOpenDoc(doc.id)} role="button" tabIndex={0} id={`doc-${doc.id}`}>
                <div style={{ flex: 1, minWidth: 0 }}>
                  {renamingId === doc.id ? (
                    <form onSubmit={handleRenameSubmit} onClick={e => e.stopPropagation()}>
                      <input value={renameValue} onChange={e => setRenameValue(e.target.value)} autoFocus onBlur={() => setRenamingId(null)} style={{ background: 'var(--surface-3)', fontSize: 'var(--font-size-base)', padding: 'var(--space-xs) var(--space-sm)' }} />
                    </form>
                  ) : (
                    <div className="truncate" style={{ fontWeight: 500 }}>{doc.title}</div>
                  )}
                  <div style={{ fontSize: 'var(--font-size-xs)', color: 'var(--text-muted)', marginTop: 2, display: 'flex', alignItems: 'center', gap: 'var(--space-sm)' }}>
                    <span>{timeAgo(doc.updatedAt)}</span>
                    {doc.role !== 'editor' && <span style={{ padding: '1px 6px', borderRadius: 'var(--radius-sm)', background: 'var(--surface-3)', fontSize: 10, textTransform: 'uppercase', letterSpacing: 0.5 }}>{doc.role}</span>}
                  </div>
                </div>
                <div style={{ display: 'flex', gap: 'var(--space-xs)' }} onClick={e => e.stopPropagation()}>
                  {doc.ownerId === user?.id && <>
                    <button className="btn-icon" onClick={() => { setRenamingId(doc.id); setRenameValue(doc.title); }} title="Rename"><svg width="14" height="14" viewBox="0 0 16 16" fill="none"><path d="M11.5 1.5l3 3L5 14H2v-3L11.5 1.5z" stroke="currentColor" strokeWidth="1.5" strokeLinecap="round" strokeLinejoin="round" /></svg></button>
                    <button className="btn-icon" onClick={() => setShareDoc(doc)} title="Share"><svg width="14" height="14" viewBox="0 0 16 16" fill="none"><circle cx="12" cy="3" r="2" stroke="currentColor" strokeWidth="1.5" /><circle cx="4" cy="8" r="2" stroke="currentColor" strokeWidth="1.5" /><circle cx="12" cy="13" r="2" stroke="currentColor" strokeWidth="1.5" /><path d="M5.7 7l4.6-3M5.7 9l4.6 3" stroke="currentColor" strokeWidth="1.5" /></svg></button>
                    <button className="btn-icon" onClick={() => { if (window.confirm('Move this document to trash?')) remove(doc.id); }} title="Delete" style={{ color: 'var(--accent-danger)' }}><svg width="14" height="14" viewBox="0 0 16 16" fill="none"><path d="M2 4h12M5.3 4V2.7a.7.7 0 01.7-.7h4a.7.7 0 01.7.7V4m1.3 0v9.3a1.3 1.3 0 01-1.3 1.3H5.3A1.3 1.3 0 014 13.3V4" stroke="currentColor" strokeWidth="1.5" strokeLinecap="round" /></svg></button>
                  </>}
                </div>
              </div>
            ))}
          </div>
        )}
      </main>
      {shareDoc && <ShareDialog doc={shareDoc} onClose={() => setShareDoc(null)} />}
    </div>
  );
}
