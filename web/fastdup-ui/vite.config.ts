import { defineConfig } from "vitest/config";
import react from "@vitejs/plugin-react";

export default defineConfig({
  plugins: [react()],
  server: {
    port: 8080,
    strictPort: true,
    proxy: { "/api": "http://127.0.0.1:8444" },
  },
  test: {
    // Reuse workers across files while keeping each jsdom context isolated.
    pool: "vmThreads",
    maxWorkers: 3,
    environment: "jsdom",
    setupFiles: ["./src/test-setup.ts"],
  },
  build: {
    outDir: "dist",
    sourcemap: false,
    rollupOptions: {
      output: {
        manualChunks(id) {
          if (
            id.includes("node_modules/echarts/") ||
            id.includes("node_modules/echarts-for-react/") ||
            id.includes("node_modules/zrender/")
          ) {
            return "charts";
          }
        },
      },
    },
  },
});
