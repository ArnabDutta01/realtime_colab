/**
 * Auth hook — manages authentication state across the app.
 * Checks for existing session on mount, provides login/signup/logout.
 */

import { useState, useEffect, useCallback, createContext, useContext } from 'react';
import type { ReactNode } from 'react';
import * as api from '../api.ts';

interface AuthState {
  user: api.UserInfo | null;
  loading: boolean;
  error: string | null;
}

interface AuthContextValue extends AuthState {
  login: (email: string, password: string) => Promise<void>;
  signup: (email: string, displayName: string, password: string) => Promise<void>;
  logout: () => Promise<void>;
  clearError: () => void;
}

const AuthContext = createContext<AuthContextValue | null>(null);

export function AuthProvider({ children }: { children: ReactNode }) {
  const [state, setState] = useState<AuthState>({
    user: null,
    loading: true,
    error: null,
  });

  // Check existing session on mount
  useEffect(() => {
    const token = api.getSessionToken();
    if (!token) {
      setState({ user: null, loading: false, error: null });
      return;
    }

    api.getSession()
      .then(({ user }) => setState({ user, loading: false, error: null }))
      .catch(() => {
        api.setSessionToken(null);
        setState({ user: null, loading: false, error: null });
      });
  }, []);

  const loginFn = useCallback(async (email: string, password: string) => {
    setState(s => ({ ...s, loading: true, error: null }));
    try {
      const { token, user } = await api.login(email, password);
      api.setSessionToken(token);
      setState({ user, loading: false, error: null });
    } catch (err) {
      setState(s => ({
        ...s,
        loading: false,
        error: err instanceof api.ApiError ? err.message : 'Login failed',
      }));
    }
  }, []);

  const signupFn = useCallback(async (email: string, displayName: string, password: string) => {
    setState(s => ({ ...s, loading: true, error: null }));
    try {
      const { token, user } = await api.signup(email, displayName, password);
      api.setSessionToken(token);
      setState({ user, loading: false, error: null });
    } catch (err) {
      setState(s => ({
        ...s,
        loading: false,
        error: err instanceof api.ApiError ? err.message : 'Signup failed',
      }));
    }
  }, []);

  const logoutFn = useCallback(async () => {
    await api.logout().catch(() => {});
    api.setSessionToken(null);
    setState({ user: null, loading: false, error: null });
  }, []);

  const clearError = useCallback(() => {
    setState(s => ({ ...s, error: null }));
  }, []);

  return (
    <AuthContext.Provider value={{ ...state, login: loginFn, signup: signupFn, logout: logoutFn, clearError }}>
      {children}
    </AuthContext.Provider>
  );
}

export function useAuth(): AuthContextValue {
  const ctx = useContext(AuthContext);
  if (!ctx) throw new Error('useAuth must be used within AuthProvider');
  return ctx;
}
