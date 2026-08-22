/**
 * Editor component — Tiptap rich text editor with collaboration bindings.
 */

import { useEffect, useState } from 'react';
import { useEditor, EditorContent } from '@tiptap/react';
import StarterKit from '@tiptap/starter-kit';
import Collaboration from '@tiptap/extension-collaboration';
import CollaborationCursor from '@tiptap/extension-collaboration-cursor';
import Highlight from '@tiptap/extension-highlight';
import TaskList from '@tiptap/extension-task-list';
import TaskItem from '@tiptap/extension-task-item';
import Typography from '@tiptap/extension-typography';
import Placeholder from '@tiptap/extension-placeholder';
import { useAuth } from '../hooks/useAuth.tsx';
import { useCollaboration } from '../hooks/useCollaboration.ts';
import type { AwarenessUser } from '../hooks/useCollaboration.ts';
import ReconnectBanner from './ReconnectBanner.tsx';

interface Props {
  docId: string;
  onBack: () => void;
}

export default function Editor({ docId, onBack }: Props) {
  const { user } = useAuth();
  const [title, setTitle] = useState('');

  const collab = useCollaboration(user ? {
    docId,
    userId: user.id,
    userName: user.displayName,
    userColor: user.avatarColor,
  } : null);

  const editor = useEditor({
    extensions: [
      StarterKit.configure({ history: false }),
      Highlight,
      TaskList,
      TaskItem.configure({ nested: true }),
      Typography,
      Placeholder.configure({ placeholder: 'Start writing...' }),
      ...(collab ? [
        Collaboration.configure({ document: collab.doc }),
        CollaborationCursor.configure({
          provider: { awareness: collab.awareness } as any,
          user: { name: user?.displayName ?? 'Anonymous', color: user?.avatarColor ?? '#5b8def' },
        }),
      ] : []),
    ],
    editorProps: {
      attributes: { class: 'tiptap-prose' },
    },
  }, [collab?.doc]);

  // Fetch doc title
  useEffect(() => {
    fetch(`/docs`, { headers: { 'Authorization': `Bearer ${localStorage.getItem('session_token')}` } })
      .then(r => r.json())
      .then(({ docs }) => {
        const doc = docs?.find((d: any) => d.id === docId);
        if (doc) setTitle(doc.title);
      })
      .catch(() => {});
  }, [docId]);

  return (
    <div style={{ minHeight: '100vh', display: 'flex', flexDirection: 'column', background: 'var(--surface-0)' }}>
      {collab && <ReconnectBanner status={collab.status} reconnectIn={collab.reconnectIn} />}

      {/* Header bar */}
      <header style={{
        padding: 'var(--space-sm) var(--space-lg)',
        display: 'flex',
        alignItems: 'center',
        justifyContent: 'space-between',
        borderBottom: '1px solid var(--border-subtle)',
        background: 'var(--glass-bg)',
        backdropFilter: 'blur(16px)',
        position: 'sticky',
        top: 0,
        zIndex: 300,
        marginTop: collab && collab.status !== 'connected' ? 36 : 0,
        transition: 'margin-top var(--duration-normal) var(--ease-out)',
      }}>
        <div style={{ display: 'flex', alignItems: 'center', gap: 'var(--space-md)' }}>
          <button className="btn-icon" onClick={onBack} title="Back to documents" id="back-btn">
            <svg width="18" height="18" viewBox="0 0 16 16" fill="none"><path d="M10 2L4 8l6 6" stroke="currentColor" strokeWidth="2" strokeLinecap="round" strokeLinejoin="round" /></svg>
          </button>
          <span style={{ fontWeight: 500, fontSize: 'var(--font-size-base)' }} className="truncate">{title || 'Untitled'}</span>
        </div>

        <div style={{ display: 'flex', alignItems: 'center', gap: 'var(--space-sm)' }}>
          {/* Connected users avatars */}
          <UserAvatars users={collab?.connectedUsers ?? []} />
          {/* Status indicator */}
          <StatusDot status={collab?.status ?? 'disconnected'} />
        </div>
      </header>

      {/* Toolbar */}
      {editor && (
        <div style={{
          padding: 'var(--space-xs) var(--space-lg)',
          display: 'flex',
          alignItems: 'center',
          gap: '2px',
          borderBottom: '1px solid var(--border-subtle)',
          background: 'var(--surface-1)',
          flexWrap: 'wrap',
        }}>
          <ToolbarBtn active={editor.isActive('bold')} onClick={() => editor.chain().focus().toggleBold().run()} label="B" style={{ fontWeight: 700 }} />
          <ToolbarBtn active={editor.isActive('italic')} onClick={() => editor.chain().focus().toggleItalic().run()} label="I" style={{ fontStyle: 'italic' }} />
          <ToolbarBtn active={editor.isActive('strike')} onClick={() => editor.chain().focus().toggleStrike().run()} label="S" style={{ textDecoration: 'line-through' }} />
          <ToolbarBtn active={editor.isActive('code')} onClick={() => editor.chain().focus().toggleCode().run()} label="<>" style={{ fontFamily: 'var(--font-mono)', fontSize: 11 }} />
          <div style={{ width: 1, height: 20, background: 'var(--border-default)', margin: '0 4px' }} />
          <ToolbarBtn active={editor.isActive('heading', { level: 1 })} onClick={() => editor.chain().focus().toggleHeading({ level: 1 }).run()} label="H1" />
          <ToolbarBtn active={editor.isActive('heading', { level: 2 })} onClick={() => editor.chain().focus().toggleHeading({ level: 2 }).run()} label="H2" />
          <ToolbarBtn active={editor.isActive('heading', { level: 3 })} onClick={() => editor.chain().focus().toggleHeading({ level: 3 }).run()} label="H3" />
          <div style={{ width: 1, height: 20, background: 'var(--border-default)', margin: '0 4px' }} />
          <ToolbarBtn active={editor.isActive('bulletList')} onClick={() => editor.chain().focus().toggleBulletList().run()} label="•" />
          <ToolbarBtn active={editor.isActive('orderedList')} onClick={() => editor.chain().focus().toggleOrderedList().run()} label="1." />
          <ToolbarBtn active={editor.isActive('taskList')} onClick={() => editor.chain().focus().toggleTaskList().run()} label="☑" />
          <div style={{ width: 1, height: 20, background: 'var(--border-default)', margin: '0 4px' }} />
          <ToolbarBtn active={editor.isActive('blockquote')} onClick={() => editor.chain().focus().toggleBlockquote().run()} label="❝" />
          <ToolbarBtn active={editor.isActive('codeBlock')} onClick={() => editor.chain().focus().toggleCodeBlock().run()} label="{}" />
          <ToolbarBtn active={editor.isActive('highlight')} onClick={() => editor.chain().focus().toggleHighlight().run()} label="🖊" />
        </div>
      )}

      {/* Editor area */}
      <div className="tiptap-editor" style={{ flex: 1, overflow: 'auto' }}>
        <EditorContent editor={editor} />
      </div>
    </div>
  );
}

function ToolbarBtn({ active, onClick, label, style }: { active: boolean; onClick: () => void; label: string; style?: React.CSSProperties }) {
  return (
    <button
      onClick={onClick}
      style={{
        padding: '4px 8px',
        borderRadius: 'var(--radius-sm)',
        border: 'none',
        background: active ? 'var(--accent-primary-muted)' : 'transparent',
        color: active ? 'var(--accent-primary-hover)' : 'var(--text-secondary)',
        cursor: 'pointer',
        fontFamily: 'var(--font-sans)',
        fontSize: 13,
        fontWeight: 500,
        transition: 'all var(--duration-fast) var(--ease-out)',
        minWidth: 28,
        ...style,
      }}
      onMouseEnter={e => { if (!active) (e.target as HTMLElement).style.background = 'var(--surface-3)'; }}
      onMouseLeave={e => { if (!active) (e.target as HTMLElement).style.background = 'transparent'; }}
    >
      {label}
    </button>
  );
}

function UserAvatars({ users }: { users: AwarenessUser[] }) {
  if (users.length === 0) return null;
  return (
    <div style={{ display: 'flex', marginRight: 'var(--space-sm)' }}>
      {users.slice(0, 5).map((u, i) => (
        <div key={u.clientId} title={u.user.name} style={{
          width: 26, height: 26, borderRadius: '50%', background: u.user.color, display: 'flex', alignItems: 'center', justifyContent: 'center', fontSize: 11, fontWeight: 600, color: 'white', border: '2px solid var(--surface-0)', marginLeft: i > 0 ? -8 : 0, zIndex: 5 - i, transition: 'transform var(--duration-fast) var(--ease-out)',
        }}>
          {u.user.name[0]?.toUpperCase()}
        </div>
      ))}
      {users.length > 5 && <div style={{ width: 26, height: 26, borderRadius: '50%', background: 'var(--surface-3)', display: 'flex', alignItems: 'center', justifyContent: 'center', fontSize: 10, color: 'var(--text-secondary)', border: '2px solid var(--surface-0)', marginLeft: -8 }}>+{users.length - 5}</div>}
    </div>
  );
}

function StatusDot({ status }: { status: string }) {
  const color = status === 'connected' ? 'var(--accent-success)' : status === 'connecting' ? 'var(--accent-warning)' : 'var(--accent-danger)';
  return (
    <div title={status} style={{ display: 'flex', alignItems: 'center', gap: 'var(--space-xs)' }}>
      <div style={{ width: 8, height: 8, borderRadius: '50%', background: color, boxShadow: `0 0 6px ${color}`, animation: status === 'connecting' ? 'pulse 1.5s infinite' : 'none' }} />
      <span style={{ fontSize: 'var(--font-size-xs)', color: 'var(--text-muted)', textTransform: 'capitalize' }}>{status}</span>
    </div>
  );
}
