import { useEffect, useState } from 'react';
import { fetchSharedFile } from '../services/shareService';
import type { SharedFileInfo } from '../types/transfer';

function formatBytes(bytes: number): string {
  if (bytes < 1024) return `${bytes} B`;
  if (bytes < 1024 * 1024) return `${(bytes / 1024).toFixed(1)} KB`;
  return `${(bytes / (1024 * 1024)).toFixed(2)} MB`;
}

export function SharedFilePage({ token }: { readonly token: string }) {
  const [file, setFile] = useState<SharedFileInfo | null>(null);
  const [error, setError] = useState('');
  const [loading, setLoading] = useState(true);

  useEffect(() => {
    let active = true;
    setLoading(true);
    setError('');
    setFile(null);
    fetchSharedFile(token).then((value) => { if (active) setFile(value); }).catch((reason: unknown) => {
      if (active) setError(reason instanceof Error ? reason.message : 'This share link is unavailable.');
    }).finally(() => { if (active) setLoading(false); });
    return () => { active = false; };
  }, [token]);

  return (
    <main className="page-shell">
      <div className="container">
        <header className="hero"><span className="brand-pill">Private file share</span><h1 className="brand-title">Relay</h1><p className="brand-tagline">Transfer files. Not limitations.</p></header>
        <section className="upload-placeholder share-card" aria-live="polite">
          {loading && <p>Checking this secure link…</p>}
          {!loading && error && <><h2>This file is unavailable</h2><p className="upload-message upload-message--error">{error}</p><p>Ask the sender for a current link.</p></>}
          {!loading && file && <>
            <div className="upload-icon" aria-hidden="true">↓</div>
            <h2 className="upload-title">A file was shared with you</h2>
            <p className="shared-file-name">{file.file.name}</p>
            <p className="upload-description">{formatBytes(file.file.sizeBytes)} · Link expires {new Date(file.expiresAt).toLocaleString()}</p>
            <a className="upload-button upload-button--primary download-button" href={`/api/share/${encodeURIComponent(token)}`}>Download file</a>
          </>}
        </section>
      </div>
    </main>
  );
}
