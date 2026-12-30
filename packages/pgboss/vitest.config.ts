import { defineConfig } from "vitest/config";

// Integration tests against a real Postgres. See tests/global-setup.ts.
export default defineConfig({
	test: {
		include: ["tests/**/*.test.ts"],
		globalSetup: ["tests/global-setup.ts"],
		fileParallelism: false,
		testTimeout: 60_000,
		hookTimeout: 60_000,
	},
});
