/**
 * App root — handles routing between auth, dashboard, and editor views.
 * Uses simple state-based routing (no React Router needed for 3 views).
 */

import { useState } from 'react';
import { AuthProvider, useAuth } from './hooks/useAuth.tsx';
import AuthPage from './components/AuthPage.tsx';
import Dashboard from './components/Dashboard.tsx';
import Editor from './components/Editor.tsx';

function AppContent() {
  const { user, loading } = useAuth();
  const [activeDocId, setActiveDocId] = useState<string | null>(null);

  // Loading state
  if (loading) {
    return (
      <div style={{
        minHeight: '100vh',
        display: 'flex',
        alignItems: 'center',
        justifyContent: 'center',
        background: 'var(--surface-0)',
      }}>
        <div style={{ textAlign: 'center', animation: 'fadeIn 0.5s var(--ease-out)' }}>
          <div style={{
            width: 48, height: 48, borderRadius: 'var(--radius-md)',
            background: 'linear-gradient(135deg, var(--accent-primary), #8b5cf6)',
            display: 'flex', alignItems: 'center', justifyContent: 'center',
            fontSize: 24, fontWeight: 700, color: 'white', margin: '0 auto var(--space-md)',
            boxShadow: 'var(--shadow-glow)',
          }}>C</div>
          <span className="spinner" style={{ width: 24, height: 24, margin: '0 auto', display: 'block' }} />
        </div>
      </div>
    );
  }

  // Not authenticated
  if (!user) {
    return <AuthPage />;
  }

  // Editing a document
  if (activeDocId) {
    return <Editor docId={activeDocId} onBack={() => setActiveDocId(null)} />;
  }

  // Dashboard
  return <Dashboard onOpenDoc={setActiveDocId} />;
}

export default function App() {
  return (
    <AuthProvider>
      <AppContent />
    </AuthProvider>
  );
}
