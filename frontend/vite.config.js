import { defineConfig } from "vite";
import react from "@vitejs/plugin-react";

// 本地页面走查：先在 backend/ 用 venv 拉起 uvicorn（默认 127.0.0.1:8000），
// 再 npm run dev / npm run preview，/api 会被代理到真实后端与真实圆盘。
const apiTarget = process.env.REELRING_API_TARGET || "http://127.0.0.1:8000";

export default defineConfig({
  plugins: [react()],
  server: {
    host: true,
    port: 5173,
    proxy: { "/api": { target: apiTarget, changeOrigin: true } },
  },
  preview: {
    host: true,
    port: 4173,
    proxy: { "/api": { target: apiTarget, changeOrigin: true } },
  },
});
