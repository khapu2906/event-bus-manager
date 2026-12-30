import { spawn } from "node:child_process";
import { randomUUID } from "node:crypto";
import net from "node:net";
import { fileURLToPath } from "node:url";
import pg from "pg";

async function query(url: string, sql: string) {
	const client = new pg.Client({ connectionString: url });
	await client.connect();
	try {
		return (await client.query(sql)).rows;
	} finally {
		await client.end();
	}
}

/** One empty database per test, so every test also exercises a first-ever start. */
export async function createDatabase() {
	const admin = process.env.TEST_DATABASE_URL!;
	const name = `ebm_test_${randomUUID().replaceAll("-", "")}`;
	await query(admin, `CREATE DATABASE ${name}`);
	const url = new URL(admin);
	url.pathname = `/${name}`;
	return {
		url: url.toString(),
		queues: () =>
			query(
				url.toString(),
				"SELECT name, policy, retry_limit, retry_delay, retry_backoff FROM pgboss.queue WHERE name NOT LIKE '\\_\\_pgboss\\_\\_%' ORDER BY name",
			),
		drop: () => query(admin, `DROP DATABASE IF EXISTS ${name} WITH (FORCE)`),
	};
}

export async function waitFor(condition: () => boolean, timeoutMs = 30_000): Promise<void> {
	const deadline = Date.now() + timeoutMs;
	while (!condition()) {
		if (Date.now() > deadline) throw new Error("Timed out waiting for condition");
		await new Promise((resolve) => setTimeout(resolve, 100));
	}
}

/**
 * A TCP proxy in front of Postgres. cut() drops every connection and refuses new
 * ones, which is what a client sees when the server goes down; restore() undoes it.
 */
export async function createProxy(databaseUrl: string) {
	const target = new URL(databaseUrl);
	const sockets = new Set<net.Socket>();
	const server = net.createServer((client) => {
		const upstream = net.connect(Number(target.port || 5432), target.hostname);
		for (const [socket, peer] of [
			[client, upstream],
			[upstream, client],
		] as const) {
			sockets.add(socket);
			socket.on("error", () => peer.destroy());
			socket.on("close", () => {
				sockets.delete(socket);
				peer.destroy();
			});
			socket.pipe(peer);
		}
	});
	const listen = (port: number) =>
		new Promise<void>((resolve) => server.listen(port, "127.0.0.1", resolve));
	await listen(0);
	const { port } = server.address() as net.AddressInfo;
	const url = new URL(databaseUrl);
	url.hostname = "127.0.0.1";
	url.port = String(port);
	const cut = () =>
		new Promise<void>((resolve) => {
			server.close(() => resolve());
			sockets.forEach((socket) => socket.destroy());
		});
	return { url: url.toString(), cut, restore: () => listen(port) };
}

/** Runs tests/bus-process.mjs (the built package) as a separate Node process. */
export function startProcess(options: Record<string, unknown>) {
	const script = fileURLToPath(new URL("./bus-process.mjs", import.meta.url));
	const child = spawn(process.execPath, [script, JSON.stringify(options)], {
		stdio: ["pipe", "pipe", "pipe"],
	});
	const messages: Array<{ type: string; handler?: string; id?: string; message?: string }> = [];
	let stderr = "";
	let buffer = "";
	child.stdout.on("data", (chunk) => {
		buffer += chunk;
		const lines = buffer.split("\n");
		buffer = lines.pop()!;
		for (const line of lines) {
			if (line.startsWith("{")) messages.push(JSON.parse(line));
		}
	});
	child.stderr.on("data", (chunk) => (stderr += chunk));
	const exited = new Promise<number | null>((resolve) => child.on("exit", resolve));
	return {
		messages,
		exitCode: () => child.exitCode,
		stderr: () => stderr,
		async ready() {
			await waitFor(
				() => messages.some((m) => m.type === "ready") || child.exitCode !== null,
			);
			if (child.exitCode !== null && child.exitCode !== 0) throw new Error(stderr);
		},
		/** Closing stdin asks the process to stop its bus and exit. */
		async stop() {
			child.stdin.end();
			const code = await exited;
			if (code !== 0) throw new Error(`bus process exited with ${code}: ${stderr}`);
		},
		kill: () => child.kill("SIGKILL"),
	};
}
