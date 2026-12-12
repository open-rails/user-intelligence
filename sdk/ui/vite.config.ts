import path from "node:path";
import { fileURLToPath } from "node:url";
import react from "@vitejs/plugin-react";
import { defineConfig } from "vite";
import dts from "vite-plugin-dts";

const root = path.dirname(fileURLToPath(import.meta.url));
const src = (p: string) => path.resolve(root, "src", p);

export const LOCALES = ["en", "de", "es", "ja", "ko", "zh"];

const EXTERNAL = ["react", "react-dom", "@base-ui/react"];

export default defineConfig({
  plugins: [
    react(),
    dts({ include: ["src"], entryRoot: "src", tsconfigPath: path.resolve(root, "tsconfig.json") }),
  ],
  build: {
    lib: {
      entry: {
        index: src("index.ts"),
        client: src("client/index.ts"),
        react: src("react/index.ts"),
        events: src("events.ts"),
        polls: src("polls.ts"),
        funnels: src("funnels.ts"),
        analytics: src("analytics.ts"),
        discovery: src("discovery.ts"),
        ...Object.fromEntries(LOCALES.map((l) => [`locales/${l}`, src(`locales/${l}.ts`)])),
      },
      formats: ["es"],
    },
    sourcemap: true,
    rollupOptions: {
      external: (id) => EXTERNAL.some((dep) => id === dep || id.startsWith(`${dep}/`)),
      output: { preserveModules: true, preserveModulesRoot: "src", entryFileNames: "[name].js" },
    },
  },
});
