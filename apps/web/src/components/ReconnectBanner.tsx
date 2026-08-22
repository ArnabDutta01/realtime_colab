/**
 * Reconnect Banner — shows connection status with backoff countdown.
 * Slides down from top, color-coded by status.
 */

import type { ConnectionStatus } from '../hooks/useCollaboration.ts';

interface Props {
  status: ConnectionStatus;
  reconnectIn: number | null;
}

export default function ReconnectBanner({ status, reconnectIn }: Props) {
  if (status === 'connected') return null;

  const config = {
    connecting: { bg: 'rgba(99,102,241,0.15)', border: 'rgba(99,102,241,0.3)', color: 'var(--accent-primary-hover)', icon: '⟳', text: 'Connecting...' },
    disconnected: { bg: 'rgba(239,68,68,0.15)', border: 'rgba(239,68,68,0.3)', color: 'var(--accent-danger)', icon: '⚠', text: 'Disconnected' },
    offline: { bg: 'rgba(251,191,36,0.15)', border: 'rgba(251,191,36,0.3)', color: 'var(--accent-warning)', icon: '⏳', text: reconnectIn !== null ? `Reconnecting in ${reconnectIn}s...` : 'Offline — editing locally' },
  }[status];

  return (
    <div id="reconnect-banner" style={{
      position: 'fixed',
      top: 0,
      left: 0,
      right: 0,
      zIndex: 400,
      padding: 'var(--space-sm) var(--space-md)',
      background: config.bg,
      borderBottom: `1px solid ${config.border}`,
      color: config.color,
      fontSize: 'var(--font-size-sm)',
      fontWeight: 500,
      textAlign: 'center',
      display: 'flex',
      alignItems: 'center',
      justifyContent: 'center',
      gap: 'var(--space-sm)',
      animation: 'slideDown var(--duration-normal) var(--ease-out)',
      backdropFilter: 'blur(8px)',
    }}>
      <span style={status === 'connecting' ? { animation: 'spin 1s linear infinite', display: 'inline-block' } : {}}>{config.icon}</span>
      {config.text}
    </div>
  );
}
