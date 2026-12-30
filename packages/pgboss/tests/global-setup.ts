import pg from "pg";

/**
 * These tests need a real Postgres. A missing or unreachable database fails
 * the run: it must never be reported as a pass or a skip.
 */
export default async function setup(): Promise<void> {
	const url = process.env.TEST_DATABASE_URL;
	if (!url) {
		throw new Error(
			"TEST_DATABASE_URL is not set. These integration tests need a real Postgres " +
				"whose user may CREATE DATABASE, e.g. postgresql://postgres:postgres@localhost:5432/postgres",
		);
	}
	const client = new pg.Client({ connectionString: url });
	try {
		await client.connect();
	} catch (error) {
		throw new Error(`Cannot connect to Postgres at TEST_DATABASE_URL: ${error}`);
	}
	await client.end();
}
