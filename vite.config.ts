import { defineConfig } from "vite-plus";

const ignored = ["**/node_modules/**", "**/dist/**"];

const browserSafeSources = [
  "src/index.ts",
  "src/protocol.ts",
  "src/budget.ts",
  "src/assets.ts",
  "src/assets/cache.ts",
  "src/client.ts",
  "src/client-headless.ts",
  "src/client/**/*.ts",
];

export default defineConfig({
  lint: {
    plugins: ["typescript", "unicorn", "oxc", "import"],
    categories: { correctness: "error", suspicious: "error" },
    rules: {
      "typescript/no-explicit-any": "error",
      "typescript/no-non-null-assertion": "error",
      "no-console": "error",
      "no-underscore-dangle": "off",
    },
    ignorePatterns: ignored,
    overrides: [
      {
        files: browserSafeSources,
        rules: {
          "no-restricted-imports": [
            "error",
            {
              patterns: [
                {
                  group: ["node:*", "bun:*", "@effect/platform-node", "@effect/platform-node/*"],
                  message:
                    "Browser-safe refect entrypoints must stay free of Node modules. Keep them under assets/node or server.",
                },
                {
                  group: ["**/fs-cas", "**/server", "**/server/*", "@effect/sql-*"],
                  message:
                    "Browser-safe refect entrypoints must not reach server or Node-only adapters.",
                },
              ],
            },
          ],
        },
      },
    ],
  },
  fmt: {
    printWidth: 100,
    ignorePatterns: [...ignored, "bun.lock"],
  },
});
