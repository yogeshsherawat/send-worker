import { defineConfig } from 'vitest/config';

export default defineConfig({
  test: {
    // Concurrency tests spawn real worker processes; keep them serial and patient.
    fileParallelism: false,
    hookTimeout: 60_000,
    testTimeout: 120_000,
  },
});
