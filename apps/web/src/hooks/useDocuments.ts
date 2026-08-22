/**
 * Documents hook — manages document list and CRUD operations.
 */

import { useState, useEffect, useCallback } from 'react';
import * as api from '../api.ts';

export function useDocuments() {
  const [docs, setDocs] = useState<api.DocInfo[]>([]);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState<string | null>(null);

  const refresh = useCallback(async () => {
    try {
      setLoading(true);
      const { docs } = await api.listDocs();
      setDocs(docs);
      setError(null);
    } catch (err) {
      setError(err instanceof api.ApiError ? err.message : 'Failed to load documents');
    } finally {
      setLoading(false);
    }
  }, []);

  useEffect(() => {
    refresh();
  }, [refresh]);

  const create = useCallback(async (title?: string) => {
    const { doc } = await api.createDoc(title);
    setDocs(prev => [{ ...doc, role: 'editor' as const }, ...prev]);
    return doc;
  }, []);

  const rename = useCallback(async (id: string, title: string) => {
    const { doc } = await api.renameDoc(id, title);
    setDocs(prev => prev.map(d => d.id === id ? { ...d, title: doc.title } : d));
  }, []);

  const remove = useCallback(async (id: string) => {
    await api.deleteDoc(id);
    setDocs(prev => prev.filter(d => d.id !== id));
  }, []);

  return { docs, loading, error, refresh, create, rename, remove };
}
