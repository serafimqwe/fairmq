import { defineConfig } from "vitest/config";

export default defineConfig({
  test: {
    environment: "node",
    // Valkey starts through Testcontainers in each file's first hook.
    hookTimeout: 120_000,
    coverage: {
      provider: "v8",
      include: ["src/**/*.ts"],
      exclude: ["src/generated/**"],
      // The floor sits at what the suite reaches, so coverage can't silently drop.
      thresholds: { lines: 96, branches: 91 },
    },
  },
});
