import fs from 'node:fs';
import path from 'node:path';
import dotenv from 'dotenv';
import { z } from 'zod';

export const MAX_ENGINE_UPLOAD_BYTES = 2 * 1024 * 1024 * 1024;

export type NodeEnvironment = 'development' | 'production' | 'test';

const envSchema = z.object({
  NODE_ENV: z.enum(['development', 'production', 'test']).default('development'),
  PORT: z.coerce.number().int().min(1).max(65535).default(5055),
  STORAGE_ROOT: z.string().trim().min(1).default('./storage'),
  // Reserve one exactly representable sentinel byte for Busboy's inclusive fileSize limit.
  MAX_UPLOAD_BYTES: z.coerce.number().int().positive().max(Number.MAX_SAFE_INTEGER - 1).default(104_857_600),
  MAX_ENGINE_UPLOAD_BYTES: z.coerce.number().int().positive().max(MAX_ENGINE_UPLOAD_BYTES).default(MAX_ENGINE_UPLOAD_BYTES),
  UPLOAD_TIMEOUT_MS: z.coerce.number().int().min(1_000).max(3_600_000).default(900_000),
  INCOMPLETE_UPLOAD_TIMEOUT_MS: z.coerce.number().int().min(60_000).max(2_592_000_000).default(86_400_000),
  CLEANUP_INTERVAL_MS: z.coerce.number().int().min(1_000).max(86_400_000).default(300_000),
  RELAY_ENGINE_ENABLED: z.enum(['true', 'false']).default('false').transform((value) => value === 'true'),
  ENGINE_UPLOADS_ENABLED: z.enum(['true', 'false']).default('false').transform((value) => value === 'true'),
  ENGINE_MAX_CONCURRENT_UPLOADS: z.coerce.number().int().min(1).max(3).default(2),
  RELAY_ENGINE_EXECUTABLE: z.string().trim().min(1).optional(),
  RELAY_ENGINE_STORAGE_ROOT: z.string().trim().min(1).optional(),
  FRONTEND_BASE_URL: z.string().url().refine((value) => {
    const protocol = new URL(value).protocol;
    return protocol === 'http:' || protocol === 'https:';
  }, 'must use http:// or https://').default('http://localhost:5173'),
  DATABASE_URL: z.string().trim().min(1).url().refine((value) => {
    const protocol = new URL(value).protocol;
    return protocol === 'postgres:' || protocol === 'postgresql:';
  }, 'must be a PostgreSQL connection URL'),
}).superRefine((value, context) => {
  if (value.INCOMPLETE_UPLOAD_TIMEOUT_MS <= value.UPLOAD_TIMEOUT_MS) {
    context.addIssue({
      code: 'custom',
      path: ['INCOMPLETE_UPLOAD_TIMEOUT_MS'],
      message: 'must be longer than UPLOAD_TIMEOUT_MS so active uploads are not recovered',
    });
  }
  if (value.RELAY_ENGINE_ENABLED && !value.RELAY_ENGINE_EXECUTABLE) {
    context.addIssue({ code: 'custom', path: ['RELAY_ENGINE_EXECUTABLE'], message: 'is required when RELAY_ENGINE_ENABLED=true' });
  }
  if (value.RELAY_ENGINE_ENABLED && !value.RELAY_ENGINE_STORAGE_ROOT) {
    context.addIssue({ code: 'custom', path: ['RELAY_ENGINE_STORAGE_ROOT'], message: 'is required when RELAY_ENGINE_ENABLED=true' });
  }
  if (value.ENGINE_UPLOADS_ENABLED && !value.RELAY_ENGINE_ENABLED) {
    context.addIssue({ code: 'custom', path: ['ENGINE_UPLOADS_ENABLED'], message: 'requires RELAY_ENGINE_ENABLED=true' });
  }
});

export interface EnvConfig {
  readonly nodeEnv: NodeEnvironment;
  readonly port: number;
  readonly databaseUrl: string;
  readonly storageRoot: string;
  readonly maxUploadBytes: number;
  readonly maxEngineUploadBytes: number;
  readonly uploadTimeoutMs: number;
  readonly incompleteUploadTimeoutMs: number;
  readonly cleanupIntervalMs: number;
  readonly frontendBaseUrl: string;
  readonly relayEngineEnabled: boolean;
  readonly engineUploadsEnabled: boolean;
  readonly engineMaxConcurrentUploads: number;
  readonly relayEngineExecutable?: string;
  readonly relayEngineStorageRoot?: string;
}

function loadRootEnv(): void {
  const rootEnvPath = path.resolve(__dirname, '../../../.env');
  if (!fs.existsSync(rootEnvPath)) {
    return;
  }

  const result = dotenv.config({ path: rootEnvPath });
  if (result.error) {
    throw new Error('Failed to load root .env file');
  }
}

export function parseEnvironment(raw: NodeJS.ProcessEnv): EnvConfig {
  const parsed = envSchema.safeParse(raw);
  if (!parsed.success) {
    const issues = parsed.error.issues.map((issue) => {
      const key = issue.path[0] ?? 'environment';
      return `${String(key)} ${issue.message}`;
    });
    throw new Error(`Invalid backend environment configuration: ${issues.join('; ')}`);
  }
  return Object.freeze({
    nodeEnv: parsed.data.NODE_ENV,
    port: parsed.data.PORT,
    databaseUrl: parsed.data.DATABASE_URL,
    storageRoot: parsed.data.STORAGE_ROOT,
    maxUploadBytes: parsed.data.MAX_UPLOAD_BYTES,
    maxEngineUploadBytes: parsed.data.MAX_ENGINE_UPLOAD_BYTES,
    uploadTimeoutMs: parsed.data.UPLOAD_TIMEOUT_MS,
    incompleteUploadTimeoutMs: parsed.data.INCOMPLETE_UPLOAD_TIMEOUT_MS,
    cleanupIntervalMs: parsed.data.CLEANUP_INTERVAL_MS,
    frontendBaseUrl: parsed.data.FRONTEND_BASE_URL.replace(/\/$/, ''),
    relayEngineEnabled: parsed.data.RELAY_ENGINE_ENABLED,
    engineUploadsEnabled: parsed.data.ENGINE_UPLOADS_ENABLED,
    engineMaxConcurrentUploads: parsed.data.ENGINE_MAX_CONCURRENT_UPLOADS,
    relayEngineExecutable: parsed.data.RELAY_ENGINE_EXECUTABLE,
    relayEngineStorageRoot: parsed.data.RELAY_ENGINE_STORAGE_ROOT,
  });
}

loadRootEnv();

export const env = parseEnvironment(process.env);
