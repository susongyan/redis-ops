import { defineConfig } from 'vite'
import react from '@vitejs/plugin-react'

export default defineConfig({
  plugins: [react()],
  build: {
    rollupOptions: { output: { manualChunks(id) {
      if (id.includes('/node_modules/react') || id.includes('/node_modules/react-dom')) return 'react'
      if (id.includes('/node_modules/antd') || id.includes('/node_modules/@ant-design')) return 'antd'
    } } }
  },
  server: {
    port: 5173,
    // To develop against another local backend: VITE_PROXY_TARGET=http://localhost:15296 npm run dev
    proxy: { '/api': process.env.VITE_PROXY_TARGET || 'http://localhost:8080', '/actuator': process.env.VITE_PROXY_TARGET || 'http://localhost:8080' }
  }
})
