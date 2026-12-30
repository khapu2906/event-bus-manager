# @event-bus-manager/pgboss

Postgres-backed transport for Event Bus Manager using `pg-boss`.

## Installation
```bash
npm install @event-bus-manager/core @event-bus-manager/pgboss pg-boss
```

## Configuration
Requires `connectionString` in the config object or via custom overrides.

## Usage
```ts
import { createEventBus } from '@event-bus-manager/core';
import '@event-bus-manager/pgboss'; // Auto-registers 'pgboss' type

const bus = createEventBus({
  type: 'pgboss',
  connectionString: 'postgresql://user:pass@localhost:5432/db'
});
```

## Retry & concurrency
Bus-level defaults (`EVENT_BUS_MAX_RETRIES`/`EVENT_BUS_RETRY_DELAY`/`EVENT_BUS_CONCURRENCY`, or per-handler `EventHandler.retry`/`EventHandler.concurrency`) are mapped to pg-boss's own queue options on each handler's queue:
- `maxRetries` → `retryLimit` (same semantics — retries *after* the first attempt).
- `retryDelay` (documented in **milliseconds**, core-wide) → pg-boss's `retryDelay` in **seconds** (converted automatically).
- `concurrency` → `localConcurrency` (workers spawned per node for that queue).

The queue's retry settings are (re)applied every time a consumer registers the handler. pg-boss copies them onto a job when the job is published, so a job published **before the handler's consumer first started**, by a publisher that only knows a remote stub (`registerRemoteHandler`), keeps the publisher's bus-level defaults, not the handler's `retry` override.

## Queues
Each handler has its own queue, named `<eventName>/<eventVersion>/<handlerName>.<hash>`:
- characters pg-boss does not accept (anything outside `A-Z a-z 0-9 _ . - /`) become `_`, and the readable part is cut at 80 characters;
- `<hash>` is the first 32 hex digits of the SHA-256 of `JSON.stringify([eventName, eventVersion, handlerName])`, which keeps look-alike names on separate queues.

Renaming an event, version or handler therefore means a new queue.

A queue is created by whichever side needs it first, so events published before any consumer has started are kept until one does (subject to pg-boss's retention period). The publisher's database user needs the right to create pg-boss queues. A publisher also keeps filling the queue of a handler that no longer has a consumer.

## Connection loss
Losing Postgres (restart, failover, network) does not stop the process. pg-boss's errors go to the bus logger's `error`, and workers pick up again by themselves once the database is reachable. While it is not:
- `publish()` rejects; handle it, or publish through an outbox;
- `start()` rejects;
- a `subscribe()` on an already started bus is logged and retried every 2 seconds.

A job that was running when the connection was lost may be delivered again after it expires (pg-boss default: 15 minutes), or end up `failed` if it has no retries left, so keep handlers idempotent.

## Testing
Integration tests need a real Postgres whose user may `CREATE DATABASE`:

```bash
TEST_DATABASE_URL=postgresql://postgres:postgres@localhost:5432/postgres npm run test:integration
```

## Inbox (idempotent handlers)
Pass an `inboxStore` (e.g. `PgInboxStore` from `@event-bus-manager/pg-store`) in the config to guard every handler against duplicate processing on redelivery — no changes needed in `handle()`. See the root README's "Reliability: Outbox & Inbox" section.
