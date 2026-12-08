import { BackendStatusCard } from '../components/BackendStatusCard';
import { UploadPanel } from '../components/UploadPanel';
import { useBackendHealth } from '../hooks/useBackendHealth';

export function HomePage() {
  const { health, refresh } = useBackendHealth();

  return (
    <main className="page-shell">
      <div className="container">
        <header className="hero">
          <span className="brand-pill">Relay Platform</span>
          <h1 className="brand-title">Relay</h1>
          <p className="brand-tagline">Transfer files. Not limitations.</p>
          <p className="brand-summary">
            Temporary file transfers with integrity verification and automatic
            expiration. Upload a file and create a secure, revocable share link.
          </p>
        </header>

        <UploadPanel />
        <BackendStatusCard health={health} onRefresh={refresh} />
      </div>
    </main>
  );
}
