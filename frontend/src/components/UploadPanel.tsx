import { useEffect, useRef, useState, type ChangeEvent } from 'react';
import { uploadFile } from '../services/transferService';
import { cancelResumableUpload, createUploadRecord, fetchResumableStatus, finalizeResumableUpload,
  initiateResumableUpload, putResumableChunk } from '../services/resumableTransferService';
import { listResumableUploads, removeResumableUpload, saveResumableUpload } from '../services/resumeStore';
import { sha256FileWithChunks } from '../services/sha256';
import { createShareLink, listShareLinks, revokeShareLink } from '../services/shareService';
import type { ResumableUploadRecord, ShareLinkRecord, TransferUploadResult } from '../types/transfer';

const DEFAULT_MAX_ENGINE_UPLOAD_BYTES = 2 * 1024 * 1024 * 1024;
const configuredUploadLimit = Number(import.meta.env.VITE_MAX_ENGINE_UPLOAD_BYTES ?? DEFAULT_MAX_ENGINE_UPLOAD_BYTES);
export const MAX_UPLOAD_SIZE_BYTES = Number.isSafeInteger(configuredUploadLimit) && configuredUploadLimit > 0 &&
  configuredUploadLimit <= DEFAULT_MAX_ENGINE_UPLOAD_BYTES ? configuredUploadLimit : DEFAULT_MAX_ENGINE_UPLOAD_BYTES;

type UploadState = 'idle' | 'hashing' | 'uploading' | 'paused' | 'reconnecting' | 'resuming' | 'verifying' | 'publishing' | 'success' | 'error' | 'canceled';

function formatBytes(bytes: number): string {
  if (bytes < 1024) return `${bytes} B`;
  if (bytes < 1024 * 1024) return `${(bytes / 1024).toFixed(1)} KB`;
  return `${(bytes / (1024 * 1024)).toFixed(2)} MB`;
}

function formatUploadLimit(bytes: number): string {
  const gibibyte = 1024 * 1024 * 1024;
  return bytes % gibibyte === 0 ? `${bytes / gibibyte} GiB` : formatBytes(bytes);
}

function formatDate(value: string): string {
  return new Date(value).toLocaleString();
}

export function UploadPanel() {
  const fileInputRef = useRef<HTMLInputElement>(null);
  const uploadRef = useRef<{ abort: () => void } | null>(null);
  const [file, setFile] = useState<File | null>(null);
  const [state, setState] = useState<UploadState>('idle');
  const [progress, setProgress] = useState(0);
  const [error, setError] = useState('');
  const [result, setResult] = useState<TransferUploadResult | null>(null);
  const [links, setLinks] = useState<readonly ShareLinkRecord[]>([]);
  const [createdUrl, setCreatedUrl] = useState('');
  const [shareBusy, setShareBusy] = useState(false);
  const [shareMessage, setShareMessage] = useState('');
  const [pendingUploads, setPendingUploads] = useState<ResumableUploadRecord[]>([]);
  const [resumeCandidate, setResumeCandidate] = useState<ResumableUploadRecord | null>(null);
  const [acknowledgedBytes, setAcknowledgedBytes] = useState(0);
  const [transmittedBytes, setTransmittedBytes] = useState(0);

  useEffect(() => { void listResumableUploads().then(setPendingUploads).catch(() => setShareMessage('Local resume storage is unavailable. Keep this tab open to finish the upload.')); }, []);
  useEffect(() => () => uploadRef.current?.abort(), []);

  const chooseFile = (event: ChangeEvent<HTMLInputElement>) => {
    const nextFile = event.currentTarget.files?.[0] ?? null;
    setFile(nextFile);
    const matching = nextFile ? pendingUploads.find((record) => record.originalName === nextFile.name &&
      record.sizeBytes === nextFile.size) ?? null : null;
    setResumeCandidate(matching);
    setResult(null);
    setLinks([]);
    setCreatedUrl('');
    setShareMessage('');
    setError(nextFile && nextFile.size > MAX_UPLOAD_SIZE_BYTES
      ? `This file exceeds Relay’s ${formatUploadLimit(MAX_UPLOAD_SIZE_BYTES)} browser upload limit.`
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
    setProgress(0); setAcknowledgedBytes(0); setTransmittedBytes(0);
    if (file.size === 0) {
      setState('uploading');
      const upload = uploadFile(file, (percent) => setProgress(Math.min(99, percent))); uploadRef.current = { abort: upload.cancel };
      try { setResult(await upload.promise); setProgress(100); setState('success'); }
      catch (reason) { setError(reason instanceof Error ? reason.message : 'Empty file upload failed.'); setState('error'); }
      finally { uploadRef.current = null; }
      return;
    }

    const abortController = new AbortController();
    uploadRef.current = abortController;
    let record: ResumableUploadRecord | null = null;
    try {
      setState('hashing');
      const { sha256: digest, chunkDigests } = await sha256FileWithChunks(file, 512 * 1024, undefined, abortController.signal);
      if (resumeCandidate && resumeCandidate.sha256 !== digest) throw new Error('This file does not match the saved upload. Select the original file to resume.');
      record = resumeCandidate ?? createUploadRecord(file, digest);
      if (!resumeCandidate) {
        await saveResumableUpload(record);
        setPendingUploads((current) => [record!, ...current]);
      }
      setState(resumeCandidate ? 'resuming' : 'uploading');
      await initiateResumableUpload(record, file.type || 'application/octet-stream');
      let status = await fetchResumableStatus(record);
      if (status.state === 'READY') { await completeFromReady(record, status); return; }
      let accepted = status.acceptedChunks;
      const chunkBytes = status.chunkSize;
      if (chunkBytes !== 512 * 1024 || accepted < 0 || accepted > status.totalChunks) throw new Error('The server returned invalid resume metadata.');
      setAcknowledgedBytes(Math.min(file.size, accepted * chunkBytes));
      setTransmittedBytes(Math.min(file.size, accepted * chunkBytes));
      setProgress(Math.min(99, Math.floor((Math.min(file.size, accepted * chunkBytes) / file.size) * 100)));
      for (let index = accepted; index < status.totalChunks;) {
        if (abortController.signal.aborted) throw new DOMException('Upload cancelled', 'AbortError');
        setState(index > 0 ? 'resuming' : 'uploading');
        const offset = index * chunkBytes;
        const chunk = file.slice(offset, Math.min(file.size, offset + chunkBytes));
        let advanced = false;
        for (let attempt = 0; attempt < 3 && !advanced; attempt++) {
          try {
            const chunkDigest = chunkDigests[index];
            if (!chunkDigest) throw new Error('The local chunk digest is unavailable.');
            const ack = await putResumableChunk(record, index, chunk, chunkDigest,
              (loaded) => setTransmittedBytes(Math.min(file.size, offset + loaded)), abortController.signal);
            accepted = ack.acceptedChunks;
            advanced = true;
          } catch (reason) {
            if (abortController.signal.aborted) throw reason;
            setState('reconnecting');
            status = await fetchResumableStatus(record);
            if (status.state === 'READY') { await completeFromReady(record, status); return; }
            accepted = status.acceptedChunks;
            if (accepted > index) advanced = true;
            else if (attempt === 2) throw reason;
          }
        }
        if (!advanced || accepted <= index) throw new Error('The server did not advance the durable upload checkpoint.');
        index = accepted;
        const durable = Math.min(file.size, accepted * chunkBytes);
        setAcknowledgedBytes(durable); setTransmittedBytes(durable);
        setProgress(Math.min(99, Math.floor((durable / file.size) * 100)));
      }
      setState('verifying');
      let uploaded: TransferUploadResult | null = null;
      for (let attempt = 0; attempt < 3 && !uploaded; attempt++) {
        try { uploaded = await finalizeResumableUpload(record); }
        catch (reason) {
          status = await fetchResumableStatus(record);
          if (status.state === 'READY') uploaded = resultFromStatus(record, status);
          else if (status.state !== 'PUBLISHING' && attempt === 2) throw reason;
          else if (status.state === 'PUBLISHING') {
            setState('publishing');
            for (let poll = 0; poll < 60; poll++) {
              await new Promise((resolve) => setTimeout(resolve, 1000));
              status = await fetchResumableStatus(record);
              if (status.state === 'READY') { uploaded = resultFromStatus(record, status); break; }
            }
            if (!uploaded) throw new Error('Publication is still pending. Reopen this page to check status.');
          }
        }
      }
      if (!uploaded) throw new Error('The transfer has not reached READY.');
      setResult(uploaded); setState('success'); setProgress(100); setAcknowledgedBytes(file.size); setTransmittedBytes(file.size);
      await removeResumableUpload(record.transferId);
      setPendingUploads((current) => current.filter((item) => item.transferId !== record!.transferId));
    } catch (uploadError) {
      if (uploadError instanceof DOMException && uploadError.name === 'AbortError') {
        if (record) {
          try {
            await cancelResumableUpload(record); await removeResumableUpload(record.transferId);
            setPendingUploads((current) => current.filter((item) => item.transferId !== record!.transferId));
            setState('canceled'); setError('');
          } catch { setState('paused'); setError('Cancellation could not be confirmed. The incomplete transfer remains resumable and will expire automatically.'); }
        } else setState('canceled');
      } else {
        const message = uploadError instanceof Error ? uploadError.message : 'Upload paused after a connection problem.';
        setError(message); setState(record ? 'paused' : 'error');
      }
    } finally {
      uploadRef.current = null;
    }
  };

  function resultFromStatus(record: ResumableUploadRecord, status: { createdAt?: string; expiresAt?: string | null; originalName: string; mimeType: string; sizeBytes: number; sha256: string }): TransferUploadResult {
    return { transferId: record.transferId, fileId: record.fileId, originalName: status.originalName, mimeType: status.mimeType,
      sizeBytes: status.sizeBytes, sha256: status.sha256, createdAt: status.createdAt ?? new Date().toISOString(),
      expiresAt: status.expiresAt ?? new Date().toISOString(), managementToken: record.managementToken };
  }
  async function completeFromReady(record: ResumableUploadRecord, status: Parameters<typeof resultFromStatus>[1]): Promise<void> {
    const ready = resultFromStatus(record, status);
    setResult(ready); setState('success'); setProgress(100); setAcknowledgedBytes(file?.size ?? 0); setTransmittedBytes(file?.size ?? 0);
    await removeResumableUpload(record.transferId);
    setPendingUploads((current) => current.filter((item) => item.transferId !== record.transferId));
  }

  const cancelUpload = () => uploadRef.current?.abort();
  const discardPending = async (record: ResumableUploadRecord) => {
    try {
      await cancelResumableUpload(record);
      await removeResumableUpload(record.transferId);
      setPendingUploads((current) => current.filter((item) => item.transferId !== record.transferId));
      if (resumeCandidate?.transferId === record.transferId) setResumeCandidate(null);
      setShareMessage('Incomplete upload canceled and removed.');
    } catch (reason) { setError(reason instanceof Error ? reason.message : 'Could not confirm upload cancellation.'); setState('paused'); }
  };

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

  const busy = ['hashing', 'uploading', 'reconnecting', 'resuming', 'verifying', 'publishing'].includes(state);
  const stageLabel: Record<UploadState, string> = {
    idle: 'Ready', hashing: 'Verifying selected file', uploading: 'Uploading', paused: 'Paused / disconnected', reconnecting: 'Reconnecting',
    resuming: 'Resuming', verifying: 'Finalizing and verifying', publishing: 'Publishing',
    success: 'Ready', error: 'Failed', canceled: 'Cancelled',
  };

  return (
    <section className="upload-placeholder upload-panel" aria-label="Upload a file">
      <div className="upload-badge">Temporary file transfer</div>
      <div className="upload-icon" aria-hidden="true">↥</div>
      <h2 className="upload-title">Send a file with Relay</h2>
      <p className="upload-description">
        Choose one file up to {formatUploadLimit(MAX_UPLOAD_SIZE_BYTES)}. Relay verifies the file, durably acknowledges resumable chunks, and publishes only after integrity checks.
      </p>

      <input
        ref={fileInputRef}
        className="file-input-hidden"
        type="file"
        onChange={chooseFile}
        aria-label="Choose a file to upload"
      />
      <div className="upload-actions">
        <button type="button" className="upload-button upload-button--active" onClick={() => fileInputRef.current?.click()} disabled={busy}>
          Choose File
        </button>
        <button type="button" className="upload-button upload-button--primary" onClick={() => void startUpload()} disabled={!file || busy || state === 'success' || file.size > MAX_UPLOAD_SIZE_BYTES}>
          {busy ? `${stageLabel[state]}…` : state === 'success' ? 'Uploaded' : resumeCandidate ? 'Resume upload' : 'Upload file'}
        </button>
        {busy && (
          <button type="button" className="upload-button upload-button--active" onClick={cancelUpload}>
            Cancel
          </button>
        )}
      </div>

      {file && <p className="upload-file-name">Selected: <strong>{file.name}</strong> · {formatBytes(file.size)}</p>}

      {['uploading', 'reconnecting', 'resuming', 'verifying', 'publishing'].includes(state) && (
        <div className="upload-progress" aria-live="polite">
          <div className="upload-progress-label"><span>{stageLabel[state]}</span><span>{progress}% acknowledged</span></div>
          <progress max={100} value={progress} aria-label="Upload progress" />
          <small>{formatBytes(acknowledgedBytes)} durably acknowledged · {formatBytes(transmittedBytes)} transmitted</small>
        </div>
      )}

      {state === 'hashing' && <p className="upload-message" role="status">Verifying the selected file in bounded memory…</p>}
      {state === 'error' && <p className="upload-message upload-message--error" role="alert">{error}</p>}
      {state === 'paused' && <p className="upload-message" role="status">{error || 'Upload paused. Select the same file again to resume from the engine’s durable checkpoint.'}</p>}
      {state === 'canceled' && <p className="upload-message" role="status">{error || 'Upload canceled and cleanup confirmed.'}</p>}
      {pendingUploads.length > 0 && !result && (
        <div className="pending-uploads" aria-live="polite">
          <h3>Resumable uploads</h3>
          {pendingUploads.map((item) => <div className="pending-upload-row" key={item.transferId}>
            <span>{item.originalName} · {formatBytes(item.sizeBytes)} · Choose the original file to resume.</span>
            <button type="button" className="upload-button upload-button--active" onClick={() => void discardPending(item)}>Discard</button>
          </div>)}
        </div>
      )}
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
