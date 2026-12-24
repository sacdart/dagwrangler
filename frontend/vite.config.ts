import react from "@vitejs/plugin-react";
import { defineConfig } from "vitest/config";

export default defineConfig(({ mode }) => ({
  plugins: [react()],
  define: {
    // Prevent ReferenceError: process is not defined inside Jupyter/VS Code/Colab webviews.
    "process.env.NODE_ENV": JSON.stringify(mode === "development" ? "development" : "production"),
  },
  build: {
    outDir: "../src/dagwrangler/static",
    // Keep src/dagwrangler/static/.gitkeep intact.
    emptyOutDir: false,
    cssCodeSplit: false,
    lib: {
      entry: "src/index.tsx",
      formats: ["es"],
      fileName: () => "widget.js",
    },
    rollupOptions: {
      output: {
        assetFileNames: (assetInfo) => {
          const names = assetInfo.names ?? (assetInfo.name ? [assetInfo.name] : []);
          if (names.some((name) => name.endsWith(".css"))) {
            return "widget.css";
          }
          return "[name][extname]";
        },
      },
    },
  },
  test: {
    environment: "jsdom",
    globals: true,
    setupFiles: "./src/test-setup.ts",
  },
}));
