import type { BackendHealthStatus } from '../types/health';

interface BackendStatusCardProps {
  readonly health: BackendHealthStatus;
  readonly onRefresh: () => void;
}

export function BackendStatusCard({ health, onRefresh }: BackendStatusCardProps) {
  const isLoading = health.state === 'loading';

  return (
    <section className="status-card" aria-live="polite">
      <div className="status-header">
        <div>
          <h2 className="status-title">System Connectivity</h2>
          <p className="status-subtitle">
            Live status from Express API and Neon PostgreSQL
          </p>
        </div>
        <button
          type="button"
          className="refresh-button"
          onClick={onRefresh}
          disabled={isLoading}
        >
          {isLoading ? 'Checking...' : 'Check Again'}
        </button>
      </div>

      {health.state === 'loading' && (
        <div className="status-banner status-banner--loading">
          <span className="status-dot status-dot--loading" />
          <span>Checking backend and database connectivity...</span>
        </div>
      )}

      {health.state === 'healthy' && (
        <>
          <div className="status-banner status-banner--ok">
            <span className="status-dot status-dot--ok" />
            <span>Backend and Neon PostgreSQL are online</span>
          </div>
          <dl className="status-grid">
            <div className="status-item">
              <dt>Backend API</dt>
              <dd>{health.data.checks.server.toUpperCase()}</dd>
            </div>
            <div className="status-item">
              <dt>PostgreSQL</dt>
              <dd>{health.data.checks.database.toUpperCase()}</dd>
            </div>
            <div className="status-item">
              <dt>Environment</dt>
              <dd>{health.data.environment}</dd>
            </div>
            <div className="status-item">
              <dt>Uptime</dt>
              <dd>{health.data.uptimeSeconds.toFixed(1)}s</dd>
            </div>
          </dl>
        </>
      )}

      {health.state === 'degraded' && (
        <>
          <div className="status-banner status-banner--warn">
            <span className="status-dot status-dot--warn" />
            <span>Backend is running, but database connectivity is degraded</span>
          </div>
          <dl className="status-grid">
            <div className="status-item">
              <dt>Backend API</dt>
              <dd>{health.data.checks.server.toUpperCase()}</dd>
            </div>
            <div className="status-item">
              <dt>PostgreSQL</dt>
              <dd>{health.data.checks.database.toUpperCase()}</dd>
            </div>
          </dl>
        </>
      )}

      {health.state === 'error' && (
        <div className="status-banner status-banner--error">
          <span className="status-dot status-dot--error" />
          <span>Backend unreachable: {health.message}</span>
        </div>
      )}
    </section>
  );
}
