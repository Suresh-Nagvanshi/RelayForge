import { defineConfig } from 'vitest/config';

export default defineConfig({
  test: {
    exclude: [
      '**/node_modules/**',
      'tests/retry.test.ts',
      'tests/rate-limit.test.ts',
    ],
  },
});
