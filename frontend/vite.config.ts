import { defineConfig } from "vite";
import react from "@vitejs/plugin-react";

export default defineConfig({
  plugins: [react()],
  build: {
    outDir: "dist",
    sourcemap: true,
  },
  server: {
    proxy: {
      "/api": "http://127.0.0.1:9680",
      "/health": "http://127.0.0.1:9680",
      "/live": "http://127.0.0.1:9680",
      "/ready": "http://127.0.0.1:9680",
      "/metrics": "http://127.0.0.1:9680"
    }
  }
});
