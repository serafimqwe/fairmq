import { defineConfig } from "vitest/config";

export default defineConfig({
  test: {
    environment: "node",
    // O Valkey sobe por Testcontainers no primeiro teste do arquivo.
    hookTimeout: 120_000,
  },
});
