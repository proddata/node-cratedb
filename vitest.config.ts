import { defineConfig } from 'vitest/config';

export default defineConfig({
  test: {
    hookTimeout: 30000, // Increase hook timeout to 30 seconds
    fileParallelism: false, // Integration suites each start a CrateDB container
    globals: true,
    include: ['tests/**/*.test.ts'],
  },
});
