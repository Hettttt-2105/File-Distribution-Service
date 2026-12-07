import { useCallback, useEffect, useRef, useState } from 'react';
import { fetchBackendHealth } from '../services/healthService';
import type { BackendHealthStatus } from '../types/health';

export interface UseBackendHealthReturn {
  readonly health: BackendHealthStatus;
  readonly refresh: () => void;
}

export function useBackendHealth(): UseBackendHealthReturn {
  const [health, setHealth] = useState<BackendHealthStatus>({ state: 'loading' });
  const abortControllerRef = useRef<AbortController | null>(null);

  const runCheck = useCallback(async () => {
    abortControllerRef.current?.abort();
    const controller = new AbortController();
    abortControllerRef.current = controller;

    setHealth({ state: 'loading' });

    try {
      const result = await fetchBackendHealth(controller.signal);
      if (result.httpStatus === 200 && result.data.status === 'ok') {
        setHealth({ state: 'healthy', data: result.data });
      } else {
        setHealth({ state: 'degraded', data: result.data });
      }
    } catch (err: unknown) {
      if (err instanceof DOMException && err.name === 'AbortError') {
        return;
      }
      const message =
        err instanceof Error && err.message
          ? err.message
          : 'Unable to reach backend service';
      setHealth({ state: 'error', message });
    }
  }, []);

  useEffect(() => {
    void runCheck();
    return () => {
      abortControllerRef.current?.abort();
    };
  }, [runCheck]);

  const refresh = useCallback(() => {
    void runCheck();
  }, [runCheck]);

  return { health, refresh };
}
