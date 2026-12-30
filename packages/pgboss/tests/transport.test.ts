import { randomUUID } from "node:crypto";
import { createEvent, defineEvent, resolveCoreConfig } from "@event-bus-manager/core";
import type { DomainEvent, EventBusRole, EventHandler } from "@event-bus-manager/core";
import { afterEach, beforeEach, describe, expect, it } from "vitest";
import { PgBossEventBus } from "../src/index";
import { createDatabase, createProxy, startProcess, waitFor } from "./helpers";

const Ping = defineEvent<{ n: number }>("qa.ping", "v1");

let db: Awaited<ReturnType<typeof createDatabase>>;
let buses: PgBossEventBus[] = [];
let processes: ReturnType<typeof startProcess>[] = [];

beforeEach(async () => {
	db = await createDatabase();
});

afterEach(async () => {
	processes.forEach((p) => p.kill());
	await Promise.all(buses.map((bus) => bus.stop()));
	buses = [];
	processes = [];
	await db.drop();
});

function createBus(role: EventBusRole = "both") {
	const bus = new PgBossEventBus(
		resolveCoreConfig({
			type: "pgboss",
			role,
			connectionString: db.url,
			events: "*",
			workers: "*",
		}),
		{ info: () => {}, warn: () => {}, error: () => {} },
	);
	buses.push(bus);
	return bus;
}

function recorder(handlerName: string, extra: Partial<EventHandler> = {}) {
	const received: DomainEvent[] = [];
	const handler: EventHandler = {
		eventName: Ping.name,
		eventVersion: Ping.version,
		handlerName,
		handle: async (event) => void received.push(event),
		...extra,
	};
	return { handler, received };
}

function launch(options: Record<string, unknown>) {
	const child = startProcess({ url: db.url, ...options });
	processes.push(child);
	return child;
}

const stub = (handlerName: string, eventName = Ping.name, eventVersion = Ping.version) => ({
	eventName,
	eventVersion,
	handlerName,
});

describe("PgBossEventBus against a real Postgres", () => {
	it("publishes and receives an event", async () => {
		const { handler, received } = recorder("Mail");
		const bus = createBus();
		bus.subscribe(handler);
		await bus.start();

		const event = createEvent(Ping, { n: 1 });
		expect(await bus.publish(event)).toEqual([event.id]);

		await waitFor(() => received.length === 1);
		expect(received[0]).toEqual(event);
		expect(received[0]!.occurredAt).toBeInstanceOf(Date);
	});

	it("publishes right after subscribing to an already started bus", async () => {
		const { handler, received } = recorder("Mail");
		const bus = createBus();
		await bus.start();
		bus.subscribe(handler);
		await bus.publish(createEvent(Ping, { n: 1 }));
		await waitFor(() => received.length === 1);
	});

	it("delivers one event to each of two handlers", async () => {
		const mail = recorder("Mail");
		const audit = recorder("Audit");
		const bus = createBus();
		bus.subscribe(mail.handler);
		bus.subscribe(audit.handler);
		await bus.start();

		const event = createEvent(Ping, { n: 1 });
		await bus.publish(event);

		await waitFor(() => mail.received.length === 1 && audit.received.length === 1);
		expect(await db.queues()).toHaveLength(2);
	});

	it("keeps events published before any consumer ever started (separate processes)", async () => {
		const id = randomUUID();
		const handlers = [{ ...stub("Mail"), retry: { maxRetries: 7, retryDelay: 2000 } }];
		const publisher = launch({
			role: "publisher",
			handlers,
			publish: [{ id, name: Ping.name, version: Ping.version, payload: { n: 1 } }],
		});
		await publisher.ready();
		await publisher.stop();
		const afterPublisher = await db.queues();

		const consumer = launch({ role: "consumer", handlers });
		await waitFor(() => consumer.messages.some((m) => m.type === "handled" && m.id === id));
		await consumer.stop();

		expect(afterPublisher).toHaveLength(1);
		expect(afterPublisher[0]).toMatchObject({ policy: "standard", retry_limit: 7, retry_delay: 2 });
		expect(await db.queues()).toEqual(afterPublisher);
	});

	it("applies the consumer's retry policy when a stub publisher created the queue", async () => {
		const publisher = createBus("publisher");
		publisher.registerRemoteHandler(stub("Mail"));
		await publisher.start();
		await publisher.publish(createEvent(Ping, { n: 1 }));

		const { handler, received } = recorder("Mail", { retry: { maxRetries: 9, retryDelay: 3000 } });
		const consumer = createBus("consumer");
		consumer.subscribe(handler);
		await consumer.start();
		await waitFor(() => received.length === 1);
		const expected = { policy: "standard", retry_limit: 9, retry_delay: 3, retry_backoff: false };
		expect((await db.queues())[0]).toMatchObject(expected);

		// A stub publisher starting later must not put the defaults back.
		const late = createBus("publisher");
		late.registerRemoteHandler(stub("Mail"));
		await late.start();
		await late.publish(createEvent(Ping, { n: 2 }));
		await waitFor(() => received.length === 2);
		expect(await db.queues()).toHaveLength(1);
		expect((await db.queues())[0]).toMatchObject(expected);
	});

	it("retries after the handler throws", async () => {
		let attempts = 0;
		const { handler } = recorder("Flaky", {
			retry: { maxRetries: 2, retryDelay: 1000 },
			handle: async () => {
				attempts += 1;
				if (attempts === 1) throw new Error("first attempt fails");
			},
		});
		const bus = createBus();
		bus.subscribe(handler);
		await bus.start();
		await bus.publish(createEvent(Ping, { n: 1 }));
		await waitFor(() => attempts === 2);
	});

	it("starts several processes at once on an empty database", async () => {
		const handlers = [stub("Mail"), stub("Audit")];
		const workers = [1, 2, 3, 4].map(() => launch({ role: "both", handlers }));
		await Promise.all(workers.map((w) => w.ready()));

		const publisher = createBus("publisher");
		handlers.forEach((h) => publisher.registerRemoteHandler(h));
		await publisher.start();
		const ids: string[] = [];
		for (let n = 0; n < 10; n += 1) {
			const event = createEvent(Ping, { n });
			ids.push(event.id);
			await publisher.publish(event);
		}

		const handled = () =>
			workers.flatMap((w) => w.messages.filter((m) => m.type === "handled"));
		await waitFor(() => handled().length >= 20);
		await Promise.all(workers.map((w) => w.stop()));

		const expected = ids.flatMap((id) => [`Audit ${id}`, `Mail ${id}`]).sort();
		expect(handled().map((m) => `${m.handler} ${m.id}`).sort()).toEqual(expected);
		expect(await db.queues()).toHaveLength(2);
	});

	it("survives losing Postgres, reports it and resumes on its own", async () => {
		const proxy = await createProxy(db.url);
		const consumer = launch({ url: proxy.url, role: "consumer", handlers: [stub("Mail")] });
		await consumer.ready();
		const publisher = createBus("publisher");
		publisher.registerRemoteHandler(stub("Mail"));
		await publisher.start();
		const handled = (id: string) =>
			consumer.messages.some((m) => m.type === "handled" && m.id === id);
		const errors = () => consumer.messages.filter((m) => m.type === "error");

		const before = createEvent(Ping, { n: 1 });
		await publisher.publish(before);
		await waitFor(() => handled(before.id));

		await proxy.cut();
		const during = createEvent(Ping, { n: 2 });
		await publisher.publish(during);
		await waitFor(() => errors().length > 0 || consumer.exitCode() !== null, 15_000);
		await new Promise((resolve) => setTimeout(resolve, 5000));
		expect(consumer.exitCode(), consumer.stderr()).toBeNull();
		expect(errors()[0]!.message).toMatch(/^pg-boss error/);
		expect(handled(during.id)).toBe(false);

		await proxy.restore();
		await waitFor(() => handled(during.id));
		const after = createEvent(Ping, { n: 3 });
		await publisher.publish(after);
		await waitFor(() => handled(after.id));
		await consumer.stop();
		await proxy.cut();
	});

	it("retries a subscribe() made while Postgres is unreachable", async () => {
		const proxy = await createProxy(db.url);
		const errors: string[] = [];
		const bus = new PgBossEventBus(
			resolveCoreConfig({
				type: "pgboss",
				connectionString: proxy.url,
				events: "*",
				workers: "*",
			}),
			{ info: () => {}, warn: () => {}, error: (message) => void errors.push(message) },
		);
		buses.push(bus);
		await bus.start();

		await proxy.cut();
		const { handler, received } = recorder("Late");
		bus.subscribe(handler);
		await waitFor(() => errors.some((m) => m.includes("Late")), 15_000);
		await expect(bus.publish(createEvent(Ping, { n: 0 }))).rejects.toThrow();

		await proxy.restore();
		await bus.publish(createEvent(Ping, { n: 1 }));
		await waitFor(() => received.length === 1);
		await bus.stop();
		buses.pop();
		await proxy.cut();
	});

	it("derives distinct, deterministic names even where UTF-8 would not", () => {
		const name = (eventName: string) =>
			(createBus() as unknown as { _queueName(h: object): string })._queueName(stub("h", eventName));
		// Lone surrogates both become U+FFFD when encoded as UTF-8.
		expect(name("\ud800")).not.toBe(name("\ud801"));
		expect(name("a@v1")).toBe(name("a@v1"));
		// Pinned: a change here orphans jobs already stored under the old name.
		expect(name("qa.ping")).toBe("qa.ping/v1/h.0c7a606bea9e0d3e8bbd4262eb67b319");
	});

	it("keeps look-alike, unusual and very long names on their own queues", async () => {
		const long = "x".repeat(3000);
		const names: Array<[string, string, string]> = [
			["a", "v1", "h"],
			["a/v1", "", "h"],
			["a@v1", "", "h"],
			["a_v1", "", "h"],
			["a", "v1--h", "h"],
			["a@v1--h", "", "h"],
			["a@b", "c", "h"],
			["a", "b@c", "h"],
			["đơn hàng 'mới'; drop--", "v 1", "h:*?"],
			[`${long}1`, "v1", "h"],
			[`${long}2`, "v1", "h"],
		];
		const got: string[][] = names.map(() => []);
		const bus = createBus();
		names.forEach(([eventName, eventVersion, handlerName], i) => {
			bus.subscribe({
				eventName,
				eventVersion,
				handlerName,
				handle: async (event) => void got[i]!.push(`${event.name}|${event.version}`),
			});
		});
		await bus.start();

		// core routes by `name@version`, so look-alikes that share that key are
		// delivered to both handlers; queues must still be one per handler.
		const keys = [...new Set(names.map(([n, v]) => `${n}@${v}`))];
		for (const key of keys) {
			const [name, version] = names.find(([n, v]) => `${n}@${v}` === key)!;
			await bus.publish({ id: randomUUID(), name, version, payload: {}, occurredAt: new Date() });
		}
		await waitFor(() => got.every((g) => g.length >= 1));
		await new Promise((resolve) => setTimeout(resolve, 3000));

		expect(got.map((g) => g.length)).toEqual(names.map(() => 1));
		const queues = await db.queues();
		expect(queues).toHaveLength(names.length);
		for (const queue of queues) {
			expect(queue.name).toMatch(/^[A-Za-z0-9_.\-/]+$/);
			expect(queue.name.length).toBeLessThanOrEqual(113);
		}
	});
});
