import type { ResumableUploadRecord } from '../types/transfer';

const DB_NAME = 'relay-upload-resume';
const STORE = 'uploads';

function openDatabase(): Promise<IDBDatabase> {
  return new Promise((resolve, reject) => {
    const opening = indexedDB.open(DB_NAME, 1);
    opening.onupgradeneeded = () => opening.result.createObjectStore(STORE, { keyPath: 'transferId' });
    opening.onsuccess = () => resolve(opening.result);
    opening.onerror = () => reject(opening.error ?? new Error('Could not open local resume storage'));
  });
}

async function withStore<T>(mode: IDBTransactionMode, action: (store: IDBObjectStore) => IDBRequest<T>): Promise<T> {
  const database = await openDatabase();
  try {
    return await new Promise<T>((resolve, reject) => {
      const transaction = database.transaction(STORE, mode);
      const request = action(transaction.objectStore(STORE));
      let result: T | undefined;
      request.onsuccess = () => { result = request.result; };
      request.onerror = () => reject(request.error ?? new Error('Could not update local resume storage'));
      transaction.oncomplete = () => resolve(result as T);
      transaction.onerror = () => reject(transaction.error ?? new Error('Local resume storage transaction failed'));
      transaction.onabort = () => reject(transaction.error ?? new Error('Local resume storage transaction failed'));
    });
  } finally { database.close(); }
}

export const listResumableUploads = (): Promise<ResumableUploadRecord[]> => withStore('readonly', (store) => store.getAll());
export const saveResumableUpload = (record: ResumableUploadRecord): Promise<unknown> => withStore('readwrite', (store) => store.put(record));
export const removeResumableUpload = (transferId: string): Promise<unknown> => withStore('readwrite', (store) => store.delete(transferId));
