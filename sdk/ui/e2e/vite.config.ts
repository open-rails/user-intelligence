import path from "node:path";
import { fileURLToPath } from "node:url";
import react from "@vitejs/plugin-react";
import { defineConfig } from "vite";

const here = path.dirname(fileURLToPath(import.meta.url));

// The fixture page, built from the package source.
export default defineConfig({
  root: path.join(here, "app"),
  plugins: [react()],
  build: { outDir: path.join(here, ".app"), emptyOutDir: true },
});
