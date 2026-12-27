import { fileURLToPath, URL } from "node:url";
import vue from "@vitejs/plugin-vue";
import { defineConfig } from "vite";

export default defineConfig({
  plugins: [vue()],
  server: {
    host: "127.0.0.1",
    proxy: {
      "/api": {
        target: process.env.PULSE_BACKEND || "http://127.0.0.1:8080",
        ws: true,
        // Preserve Host and Origin: the API enforces same-origin requests.
        changeOrigin: false,
      },
    },
  },
  build: {
    outDir: fileURLToPath(
      new URL("../internal/web/static/dist", import.meta.url),
    ),
    emptyOutDir: true,
  },
});
