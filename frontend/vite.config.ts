import { defineConfig, loadEnv } from 'vite';
import react from '@vitejs/plugin-react';

export default defineConfig(({ mode }) => {
  const localEnv = loadEnv(mode, process.cwd(), 'RELAY_');
  return {
    plugins: [react()],
    server: {
      port: 5173,
      proxy: {
        '/api': {
          target: localEnv.RELAY_BACKEND_URL || 'http://localhost:5055',
          changeOrigin: true,
          // The health route predates the /api prefix; transfer routes already use it.
          rewrite: (path) => (path === '/api/health' ? '/health' : path),
        },
      },
    },
  };
});
