export type ServiceCheckState = 'up' | 'down';

export interface HealthApiResponse {
  readonly status: 'ok' | 'degraded';
  readonly service: string;
  readonly environment: string;
  readonly uptimeSeconds: number;
  readonly timestamp: string;
  readonly checks: {
    readonly server: ServiceCheckState;
    readonly database: ServiceCheckState;
  };
}

export type BackendHealthStatus =
  | { readonly state: 'loading' }
  | { readonly state: 'healthy'; readonly data: HealthApiResponse }
  | { readonly state: 'degraded'; readonly data: HealthApiResponse }
  | { readonly state: 'error'; readonly message: string };
