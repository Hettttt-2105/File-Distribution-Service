import { describe, expect, it } from 'vitest';
import { parseEnvironment } from '../src/config/env';

describe('backend environment validation', () => {
  it('accepts valid environment settings', () => {
    expect(parseEnvironment({
      NODE_ENV: 'test',
      PORT: '5055',
      DATABASE_URL: 'postgresql://user:pass@localhost:5432/relay',
    })).toMatchObject({ nodeEnv: 'test', port: 5055, maxUploadBytes: 104_857_600, maxEngineUploadBytes: 2_147_483_648 });
  });

  it('keeps Node compatibility uploads separately bounded and allows a lower engine file cap', () => {
    expect(parseEnvironment({ NODE_ENV: 'test', DATABASE_URL: 'postgresql://user:pass@localhost/relay',
      MAX_UPLOAD_BYTES: '104857600', MAX_ENGINE_UPLOAD_BYTES: '536870912' }))
      .toMatchObject({ maxUploadBytes: 104_857_600, maxEngineUploadBytes: 536_870_912 });
    expect(() => parseEnvironment({ NODE_ENV: 'test', DATABASE_URL: 'postgresql://user:pass@localhost/relay',
      MAX_ENGINE_UPLOAD_BYTES: '2147483649' })).toThrow(/MAX_ENGINE_UPLOAD_BYTES/);
  });

  it('rejects missing required database configuration', () => {
    expect(() => parseEnvironment({ NODE_ENV: 'test', PORT: '5055' })).toThrow(/DATABASE_URL/);
  });

  it('rejects an invalid port and unsupported environment', () => {
    expect(() => parseEnvironment({
      NODE_ENV: 'staging',
      PORT: '70000',
      DATABASE_URL: 'postgresql://user:pass@localhost/relay',
    })).toThrow(/NODE_ENV.*PORT/);
  });

  it('requires an engine executable and dedicated storage root when supervision is enabled', () => {
    expect(() => parseEnvironment({
      NODE_ENV: 'test', DATABASE_URL: 'postgresql://user:pass@localhost/relay', RELAY_ENGINE_ENABLED: 'true',
    })).toThrow(/RELAY_ENGINE_EXECUTABLE.*RELAY_ENGINE_STORAGE_ROOT/);
    expect(parseEnvironment({
      NODE_ENV: 'test', DATABASE_URL: 'postgresql://user:pass@localhost/relay',
      RELAY_ENGINE_ENABLED: 'true', RELAY_ENGINE_EXECUTABLE: 'relay-engine.exe',
      RELAY_ENGINE_STORAGE_ROOT: './engine-data',
    }).relayEngineEnabled).toBe(true);
  });

  it('keeps engine uploads disabled by default and requires process supervision when enabled', () => {
    expect(parseEnvironment({ NODE_ENV: 'test', DATABASE_URL: 'postgresql://user:pass@localhost/relay' }).engineUploadsEnabled).toBe(false);
    expect(() => parseEnvironment({ NODE_ENV: 'test', DATABASE_URL: 'postgresql://user:pass@localhost/relay', ENGINE_UPLOADS_ENABLED: 'true' }))
      .toThrow(/ENGINE_UPLOADS_ENABLED/);
  });

  it('bounds concurrent engine upload admission to one through three independent transfers', () => {
    expect(parseEnvironment({ NODE_ENV: 'test', DATABASE_URL: 'postgresql://user:pass@localhost/relay' }).engineMaxConcurrentUploads).toBe(2);
    expect(parseEnvironment({ NODE_ENV: 'test', DATABASE_URL: 'postgresql://user:pass@localhost/relay',
      ENGINE_MAX_CONCURRENT_UPLOADS: '3' }).engineMaxConcurrentUploads).toBe(3);
    expect(() => parseEnvironment({ NODE_ENV: 'test', DATABASE_URL: 'postgresql://user:pass@localhost/relay',
      ENGINE_MAX_CONCURRENT_UPLOADS: '4' })).toThrow(/ENGINE_MAX_CONCURRENT_UPLOADS/);
  });
});
