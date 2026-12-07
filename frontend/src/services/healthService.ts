import type { HealthApiResponse } from '../types/health';

const HEALTH_ENDPOINT = '/api/health';

function isHealthApiResponse(payload: unknown): payload is HealthApiResponse {
  if (typeof payload !== 'object' || payload === null) {
    return false;
  }

  const record = payload as Record<string, unknown>;
  const checks = record.checks as Record<string, unknown> | undefined;

  return (
    (record.status === 'ok' || record.status === 'degraded') &&
    typeof record.service === 'string' &&
    typeof record.environment === 'string' &&
    typeof record.uptimeSeconds === 'number' &&
    typeof record.timestamp === 'string' &&
    typeof checks === 'object' &&
    checks !== null &&
    (checks.server === 'up' || checks.server === 'down') &&
    (checks.database === 'up' || checks.database === 'down')
  );
}

function unwrapHealthResponse(payload: unknown): HealthApiResponse | null {
  if (typeof payload !== 'object' || payload === null) return null;
  const envelope = payload as Record<string, unknown>;
  if (envelope.success !== true || typeof envelope.message !== 'string') return null;
  return isHealthApiResponse(envelope.data) ? envelope.data : null;
}

export interface FetchHealthResult {
  readonly httpStatus: number;
  readonly data: HealthApiResponse;
}

export async function fetchBackendHealth(
  signal?: AbortSignal
): Promise<FetchHealthResult> {
  const response = await fetch(HEALTH_ENDPOINT, {
    method: 'GET',
    headers: {
      Accept: 'application/json',
    },
    signal,
  });

  if (response.status !== 200 && response.status !== 503) {
    throw new Error(`Unexpected health check status (${response.status})`);
  }

  let body: unknown;
  try {
    body = await response.json();
  } catch {
    throw new Error('Backend returned an invalid health response');
  }

  const health = unwrapHealthResponse(body);
  if (!health) {
    throw new Error('Backend health payload did not match expected schema');
  }

  return {
    httpStatus: response.status,
    data: health,
  };
}
