// A bus in its own Node process. Prints one JSON line per thing that happens.
import { resolveCoreConfig } from "@event-bus-manager/core";
import { PgBossEventBus } from "../dist/index.mjs";

const { url, role, handlers = [], publish = [] } = JSON.parse(process.argv[2]);
const say = (message) => process.stdout.write(`${JSON.stringify(message)}\n`);

const bus = new PgBossEventBus(
	resolveCoreConfig({ type: "pgboss", role, connectionString: url, events: "*", workers: "*" }),
	{
		info: () => {},
		warn: () => {},
		error: (message) => say({ type: "error", message }),
	},
);
for (const handler of handlers) {
	bus.subscribe({
		...handler,
		handle: async (event) => say({ type: "handled", handler: handler.handlerName, id: event.id }),
	});
}
await bus.start();
for (const event of publish) {
	await bus.publish({ ...event, occurredAt: new Date() });
	say({ type: "published", id: event.id });
}
say({ type: "ready" });

process.stdin.resume();
process.stdin.on("end", async () => {
	await bus.stop();
	process.exit(0);
});
