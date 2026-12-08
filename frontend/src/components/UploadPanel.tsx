import { useRef, useState, type ChangeEvent } from 'react';
import { uploadFile } from '../services/transferService';
import { createShareLink, listShareLinks, revokeShareLink } from '../services/shareService';
import type { ShareLinkRecord, TransferUploadResult } from '../types/transfer';

export const MAX_UPLOAD_SIZE_BYTES = 100 * 1024 * 1024;

type UploadState = 'idle' | 'uploading' | 'success' | 'error' | 'canceled';

function formatBytes(bytes: number): string {
  if (bytes < 1024) return `${bytes} B`;
  if (bytes < 1024 * 1024) return `${(bytes / 1024).toFixed(1)} KB`;
  return `${(bytes / (1024 * 1024)).toFixed(2)} MB`;
}

function formatDate(value: string): string {
  return new Date(value).toLocaleString();
}

export function UploadPanel() {
  const fileInputRef = useRef<HTMLInputElement>(null);
  const uploadRef = useRef<ReturnType<typeof uploadFile> | null>(null);
  const [file, setFile] = useState<File | null>(null);
  const [state, setState] = useState<UploadState>('idle');
  const [progress, setProgress] = useState(0);
  const [error, setError] = useState('');
  const [result, setResult] = useState<TransferUploadResult | null>(null);
  const [links, setLinks] = useState<readonly ShareLinkRecord[]>([]);
  const [createdUrl, setCreatedUrl] = useState('');
  const [shareBusy, setShareBusy] = useState(false);
  const [shareMessage, setShareMessage] = useState('');

  const chooseFile = (event: ChangeEvent<HTMLInputElement>) => {
    const nextFile = event.currentTarget.files?.[0] ?? null;
    setFile(nextFile);
    setResult(null);
    setLinks([]);
    setCreatedUrl('');
    setShareMessage('');
    setError(nextFile && nextFile.size > MAX_UPLOAD_SIZE_BYTES
      ? 'This file exceeds Relay’s 100 MB upload limit.'
      : '');
    setState(nextFile && nextFile.size > MAX_UPLOAD_SIZE_BYTES ? 'error' : 'idle');
    setProgress(0);
  };

  const startUpload = async () => {
    if (!file || file.size > MAX_UPLOAD_SIZE_BYTES || uploadRef.current) return;
    setError('');
    setResult(null);
    setLinks([]);
    setCreatedUrl('');
    setProgress(0);
    setState('uploading');

    const upload = uploadFile(file, setProgress);
    uploadRef.current = upload;
    try {
      const uploaded = await upload.promise;
      setResult(uploaded);
      setState('success');
    } catch (uploadError) {
      const message = uploadError instanceof Error ? uploadError.message : 'Upload failed. Please try again.';
      setError(message);
      setState(message === 'Upload canceled.' ? 'canceled' : 'error');
    } finally {
      uploadRef.current = null;
    }
  };

  const cancelUpload = () => uploadRef.current?.cancel();

  const createLink = async () => {
    if (!result || shareBusy) return;
    setShareBusy(true);
    setShareMessage('');
    try {
      const link = await createShareLink(result.transferId, result.managementToken);
      setCreatedUrl(link.url);
      setLinks([link]);
    } catch (reason) {
      setShareMessage(reason instanceof Error ? reason.message : 'Could not create a share link.');
    } finally {
      setShareBusy(false);
    }
  };

  const refreshLinks = async () => {
    if (!result) return;
    try { setLinks(await listShareLinks(result.transferId, result.managementToken)); }
    catch (reason) { setShareMessage(reason instanceof Error ? reason.message : 'Could not refresh share status.'); }
  };

  const revokeLink = async (link: ShareLinkRecord) => {
    if (!result || shareBusy) return;
    setShareBusy(true);
    try {
      const updated = await revokeShareLink(result.transferId, link.id, result.managementToken);
      setLinks((current) => current.map((item) => item.id === updated.id ? updated : item));
      setCreatedUrl('');
      setShareMessage('Share link revoked.');
    } catch (reason) { setShareMessage(reason instanceof Error ? reason.message : 'Could not revoke this link.'); }
    finally { setShareBusy(false); }
  };

  return (
    <section className="upload-placeholder upload-panel" aria-label="Upload a file">
      <div className="upload-badge">Temporary file transfer</div>
      <div className="upload-icon" aria-hidden="true">↥</div>
      <h2 className="upload-title">Send a file with Relay</h2>
      <p className="upload-description">
        Choose one file up to 100 MB. Relay streams it to local storage and verifies its SHA-256 integrity.
      </p>

      <input
        ref={fileInputRef}
        className="file-input-hidden"
        type="file"
        onChange={chooseFile}
        aria-label="Choose a file to upload"
      />
      <div className="upload-actions">
        <button type="button" className="upload-button upload-button--active" onClick={() => fileInputRef.current?.click()} disabled={state === 'uploading'}>
          Choose File
        </button>
        <button type="button" className="upload-button upload-button--primary" onClick={() => void startUpload()} disabled={!file || state === 'uploading' || state === 'success' || file.size > MAX_UPLOAD_SIZE_BYTES}>
          {state === 'uploading' ? 'Uploading…' : state === 'success' ? 'Uploaded' : 'Upload file'}
        </button>
        {state === 'uploading' && (
          <button type="button" className="upload-button upload-button--active" onClick={cancelUpload}>
            Cancel
          </button>
        )}
      </div>

      {file && <p className="upload-file-name">Selected: <strong>{file.name}</strong> · {formatBytes(file.size)}</p>}

      {state === 'uploading' && (
        <div className="upload-progress" aria-live="polite">
          <div className="upload-progress-label"><span>Uploading</span><span>{progress}%</span></div>
          <progress max={100} value={progress} aria-label="Upload progress" />
        </div>
      )}

      {state === 'error' && <p className="upload-message upload-message--error" role="alert">{error}</p>}
      {state === 'canceled' && <p className="upload-message" role="status">Upload canceled. The incomplete file was discarded.</p>}
      {result && (
        <div className="upload-result" role="status">
          <h3>Upload verified</h3>
          <dl>
            <div><dt>File</dt><dd>{result.originalName}</dd></div>
            <div><dt>Size</dt><dd>{formatBytes(result.sizeBytes)}</dd></div>
            <div><dt>SHA-256</dt><dd className="upload-hash">{result.sha256}</dd></div>
            <div><dt>Expires</dt><dd>{formatDate(result.expiresAt)}</dd></div>
          </dl>
          <p>Integrity verified. Create a temporary link to share this file securely.</p>
          <div className="share-actions">
            <button type="button" className="upload-button upload-button--primary" onClick={() => void createLink()} disabled={shareBusy || links.some((link) => link.status === 'active')}>
              {shareBusy ? 'Working…' : links.some((link) => link.status === 'active') ? 'Active share link' : 'Create share link'}
            </button>
            {links.length > 0 && <button type="button" className="upload-button upload-button--active" onClick={() => void refreshLinks()} disabled={shareBusy}>Refresh status</button>}
          </div>
          {createdUrl && links.some((link) => link.status === 'active') && <div className="share-link-box">
            <label htmlFor="share-url">Share URL</label>
            <input id="share-url" readOnly value={createdUrl} onFocus={(event) => event.currentTarget.select()} />
            <button type="button" className="upload-button upload-button--active" onClick={() => void navigator.clipboard.writeText(createdUrl).then(() => setShareMessage('Link copied.')).catch(() => setShareMessage('Select and copy the link above.'))}>Copy link</button>
          </div>}
          {links.map((link) => <div className="share-status-row" key={link.id}>
            <span>Link status: <strong>{link.status}</strong> · expires {formatDate(link.expiresAt)}</span>
            {link.status === 'active' && <button type="button" className="upload-button upload-button--active" onClick={() => void revokeLink(link)} disabled={shareBusy}>Revoke</button>}
          </div>)}
          {shareMessage && <p className="upload-message" role="status">{shareMessage}</p>}
        </div>
      )}
    </section>
  );
}
