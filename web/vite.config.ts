import { defineConfig } from 'vite';
import react from '@vitejs/plugin-react';

// Local dev: the browser talks only to :5173, Vite forwards to each service.
export default defineConfig({
  plugins: [react()],
  server: {
    port: 5173,
    proxy: {
      '/api/accounts': 'http://localhost:5002',
      '/api/transfers': 'http://localhost:5001',
      '/hubs': { target: 'http://localhost:5003', ws: true, changeOrigin: true },
    },
  },
});
