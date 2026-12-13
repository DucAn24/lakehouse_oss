import { defineConfig } from 'vite'
import react from '@vitejs/plugin-react'

const apiKeyHeaders = process.env.API_KEY ? { 'X-API-Key': process.env.API_KEY } : undefined

export default defineConfig({
  plugins: [react()],
  server: {
    host: '0.0.0.0',
    port: 3002,
    proxy: {
      '/api/auth': {
        target: 'http://fastapi:8000',
        rewrite: (path) => path.replace(/^\/api\/auth/, '/auth'),
        changeOrigin: true,
        headers: apiKeyHeaders,
      },
      '/api/catalog': {
        target: 'http://catalog-api:8000',
        rewrite: (path) => path.replace(/^\/api\/catalog/, ''),
        changeOrigin: true,
        headers: apiKeyHeaders,
      },
      '/api/dashboard': {
        target: 'http://fastapi:8000',
        rewrite: (path) => path.replace(/^\/api\/dashboard/, '/dashboard'),
        changeOrigin: true,
        headers: apiKeyHeaders,
      },
      '/api/chat': {
        target: 'http://fastapi:8000',
        rewrite: (path) => path.replace(/^\/api\/chat/, ''),
        changeOrigin: true,
        headers: apiKeyHeaders,
      },
    },
  },
})
