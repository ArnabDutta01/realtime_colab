/**
 * API client — typed fetch wrapper for the control plane.
 * Handles session token storage and automatic header injection.
 */

const API_BASE = '';  // Proxied by Vite in dev

let sessionToken: string | null = localStorage.getItem('session_token');

export function setSessionToken(token: string | null) {
  sessionToken = token;
  if (token) {
    localStorage.setItem('session_token', token);
  } else {
    localStorage.removeItem('session_token');
  }
}

export function getSessionToken(): string | null {
  return sessionToken;
}

async function apiFetch<T>(path: string, options: RequestInit = {}): Promise<T> {
  const headers: Record<string, string> = {
    // Only declare a JSON body when there is one — Fastify rejects an empty
    // body sent with Content-Type: application/json (FST_ERR_CTP_EMPTY_JSON_BODY).
    ...(options.body !== undefined ? { 'Content-Type': 'application/json' } : {}),
    ...(options.headers as Record<string, string> ?? {}),
  };

  if (sessionToken) {
    headers['Authorization'] = `Bearer ${sessionToken}`;
  }

  const res = await fetch(`${API_BASE}${path}`, {
    ...options,
    headers,
    credentials: 'include',
  });

  if (!res.ok) {
    const body = await res.json().catch(() => ({ error: res.statusText }));
    throw new ApiError(res.status, body.error ?? 'Request failed');
  }

  return res.json() as Promise<T>;
}

export class ApiError extends Error {
  constructor(public status: number, message: string) {
    super(message);
    this.name = 'ApiError';
  }
}

// ─── Auth ───────────────────────────────────────────────

export interface UserInfo {
  id: string;
  email: string;
  displayName: string;
  avatarColor: string;
}

export async function signup(email: string, displayName: string, password: string) {
  return apiFetch<{ token: string; user: UserInfo }>('/auth/signup', {
    method: 'POST',
    body: JSON.stringify({ email, displayName, password }),
  });
}

export async function login(email: string, password: string) {
  return apiFetch<{ token: string; user: UserInfo }>('/auth/login', {
    method: 'POST',
    body: JSON.stringify({ email, password }),
  });
}

export async function getSession() {
  return apiFetch<{ user: UserInfo }>('/auth/session');
}

export async function logout() {
  return apiFetch<{ ok: boolean }>('/auth/logout', { method: 'POST' });
}

// ─── Documents ──────────────────────────────────────────

export interface DocInfo {
  id: string;
  ownerId: string;
  title: string;
  isDeleted: boolean;
  createdAt: string;
  updatedAt: string;
  role: 'viewer' | 'commenter' | 'editor';
}

export async function createDoc(title?: string) {
  return apiFetch<{ doc: DocInfo }>('/docs', {
    method: 'POST',
    body: JSON.stringify({ title }),
  });
}

export async function listDocs() {
  return apiFetch<{ docs: DocInfo[] }>('/docs');
}

export async function renameDoc(id: string, title: string) {
  return apiFetch<{ doc: DocInfo }>(`/docs/${id}`, {
    method: 'PATCH',
    body: JSON.stringify({ title }),
  });
}

export async function deleteDoc(id: string) {
  return apiFetch<{ ok: boolean }>(`/docs/${id}`, { method: 'DELETE' });
}

// ─── Tickets ────────────────────────────────────────────

export async function mintTicket(docId: string) {
  return apiFetch<{ ticket: string; syncUrl: string }>(`/docs/${docId}/ticket`, {
    method: 'POST',
  });
}

// ─── ACL ────────────────────────────────────────────────

export interface AclEntry {
  docId: string;
  userId: string;
  userEmail: string;
  userDisplayName: string;
  role: 'viewer' | 'commenter' | 'editor';
  grantedBy: string;
}

export async function shareDoc(docId: string, email: string, role: string) {
  return apiFetch<{ acl: AclEntry }>(`/docs/${docId}/acl`, {
    method: 'POST',
    body: JSON.stringify({ email, role }),
  });
}

export async function listAcl(docId: string) {
  return apiFetch<{ acl: AclEntry[]; isOwner: boolean }>(`/docs/${docId}/acl`);
}

export async function revokeAccess(docId: string, userId: string) {
  return apiFetch<{ ok: boolean }>(`/docs/${docId}/acl/${userId}`, {
    method: 'DELETE',
  });
}
