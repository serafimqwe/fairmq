import cloudflare from "@cloudflare/oxlint-config";
import { defineConfig } from "oxlint";

/**
 * Cloudflare's shared preset (type safety, promise handling, type-only
 * imports), plus the rules this project adds for maintainability.
 */
export default defineConfig({
  extends: [cloudflare],
  env: cloudflare.env,
  ignorePatterns: [
    ...(cloudflare.ignorePatterns ?? []),
    "dist",
    "src/generated",
    "docs/api",
    "docs/.vitepress/cache",
    "docs/.vitepress/dist",
  ],
  rules: {
    // Small, flat functions.
    complexity: ["error", 15],
    "max-depth": ["error", 4],
    "max-params": ["error", 5],
    "max-nested-callbacks": ["error", 3],
    "max-lines": ["error", { max: 500, skipBlankLines: true, skipComments: true }],
    // Open work goes in an issue; `@nocommit` marks a line that must not be committed.
    "no-warning-comments": ["error", { terms: ["todo", "fixme", "xxx", "hack", "@nocommit"] }],
  },
  overrides: [
    {
      files: ["examples/**", "bench/**", "tools/**"],
      rules: { "no-console": "off" },
    },
    {
      // Readable over defensive: a `JSON.parse(...) as T` in an example is fine.
      files: ["tests/**", "examples/**", "bench/**"],
      rules: {
        "typescript/no-non-null-assertion": "off",
        "typescript/no-unsafe-type-assertion": "off",
        complexity: "off",
        "max-nested-callbacks": "off",
        "max-lines": "off",
      },
    },
  ],
});
