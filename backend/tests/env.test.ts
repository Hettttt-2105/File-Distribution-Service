import { describe, expect, it } from 'vitest';
import { parseEnvironment } from '../src/config/env';

describe('backend environment validation', () => {
  it('accepts valid environment settings', () => {
    expect(parseEnvironment({
      NODE_ENV: 'test',
      PORT: '5055',
      DATABASE_URL: 'postgresql://user:pass@localhost:5432/relay',
    })).toMatchObject({ nodeEnv: 'test', port: 5055 });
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
});
