import {
	CoreEventBus,
	DomainEvent,
	EventHandler,
	EventBusConfig,
	EventBusLogger,
	registerEventBus,
} from "@event-bus-manager/core";
import { createHash } from "node:crypto";
import { setTimeout as delay } from "node:timers/promises";
import { PgBoss, type Job } from "pg-boss";

export interface PgBossEventBusConfig extends EventBusConfig {
	connectionString?: string;
}

/** How long to wait before trying again to register a late subscriber. */
const REGISTER_RETRY_MS = 2000;

export class PgBossEventBus extends CoreEventBus {
	private boss: PgBoss;
	/** Queues this instance has already made sure exist. */
	private readonly ensuredQueues = new Map<string, Promise<void>>();

	/** Bumped by stop(), so that pending registration retries give up. */
	private generation = 0;

	constructor(
		protected override config: PgBossEventBusConfig,
		logger?: EventBusLogger,
	) {
		super(config, logger);
		if (!config.connectionString) {
			throw new Error("PgBossEventBus requires config.connectionString");
		}
		this.boss = new PgBoss(config.connectionString);
		// pg-boss reports lost connections and failed polls as "error" events, and
		// Node ends the process if nobody listens. Its pool reconnects and its
		// workers keep polling, so reporting the error is all that is needed.
		this.boss.on("error", (error: Error & { queue?: string }) => {
			const queue = error.queue ? ` (queue ${error.queue})` : "";
			this.logger.error(`pg-boss error${queue}: ${error.message}`);
		});
	}

	/**
	 * pg-boss only accepts [A-Za-z0-9_.\-/] in queue names, so core's
	 * "name@version--handler" cannot be used. The readable part is lossy
	 * ("a@v1" and "a/v1" can look alike); the hash of the three fields is what
	 * keeps queues apart. Changing this function orphans stored jobs.
	 */
	protected override _queueName(
		handler: Pick<EventHandler, "eventName" | "eventVersion" | "handlerName">,
	): string {
		const { eventName, eventVersion, handlerName } = handler;
		const readable = `${eventName}/${eventVersion}/${handlerName}`
			.replace(/[^A-Za-z0-9_.\-/]/g, "_")
			.slice(0, 80);
		const hash = createHash("sha256")
			.update(JSON.stringify([eventName, eventVersion, handlerName]))
			.digest("hex")
			.slice(0, 32);
		return `${readable}.${hash}`;
	}

	async start(): Promise<void> {
		this._log(`PgBossEventBus instance #${this.instanceId} starting...`);
		await this.boss.start();

		if (this.role !== "publisher") {
			for (const handlers of this.handlers.values()) {
				for (const handler of handlers) {
					await this._registerWorker(handler);
				}
			}
		}
		this.started = true;
	}

	async stop(): Promise<void> {
		this.generation += 1;
		await this.boss.stop();
		this.ensuredQueues.clear();
		this.started = false;
	}

	protected async _publishInternal(event: DomainEvent): Promise<string[]> {
		const key = this._eventKey(event.name, event.version);
		const allTargets = this._resolvePublishTargets(key);
		const results = await Promise.all(
			allTargets.map(async (h) => {
				// The consumer may never have started yet; pg-boss rejects
				// send() to a queue that does not exist.
				await this._ensureQueue(h);
				return this.boss.send(this._queueName(h), event, { id: event.id });
			}),
		);
		return results.filter((id): id is string => id !== null);
	}

	protected override _onHandlerSubscribed(
		_key: string,
		handler: EventHandler,
	): void {
		if (this.started) void this._registerLateWorker(handler);
	}

	/**
	 * subscribe() on a running bus has no caller to report a failure to, so log
	 * it and try again until it works or the bus is stopped.
	 */
	private async _registerLateWorker(handler: EventHandler): Promise<void> {
		const generation = this.generation;
		while (generation === this.generation) {
			try {
				await this._registerWorker(handler);
				return;
			} catch (error) {
				this.logger.error(
					`Could not register handler ${handler.handlerName}, will retry: ${error}`,
				);
				await delay(REGISTER_RETRY_MS, undefined, { ref: false });
			}
		}
	}

	/** Same settings for publisher and consumer, whoever creates the queue. */
	private _retryOptions(handler: Pick<EventHandler, "retry">) {
		const policy = this._resolveRetryPolicy(handler);
		return {
			retryLimit: policy.maxRetries,
			// core's retryDelay is documented in milliseconds; pg-boss expects seconds.
			retryDelay: Math.round(policy.retryDelay / 1000),
			retryBackoff: false,
		};
	}

	/**
	 * Creates the handler's queue if it is missing. pg-boss serialises this with
	 * an advisory lock and leaves an existing queue untouched.
	 */
	private _ensureQueue(
		handler: Pick<EventHandler, "eventName" | "eventVersion" | "handlerName" | "retry">,
	): Promise<void> {
		const queueName = this._queueName(handler);
		let ensured = this.ensuredQueues.get(queueName);
		if (!ensured) {
			ensured = this.boss.createQueue(queueName, {
				policy: "standard",
				...this._retryOptions(handler),
			});
			this.ensuredQueues.set(queueName, ensured);
			// Do not cache a failure: the next call must try again.
			ensured.catch(() => this.ensuredQueues.delete(queueName));
		}
		return ensured;
	}

	private async _registerWorker(handler: EventHandler): Promise<void> {
		const queueName = this._queueName(handler);
		await this._ensureQueue(handler);
		// A publisher may have created the queue without this handler's retry
		// override (a remote stub has none), so the consumer's settings win.
		await this.boss.updateQueue(queueName, this._retryOptions(handler));
		await this.boss.work(
			queueName,
			{ localConcurrency: this._resolveConcurrency(handler) },
			async (jobs: Array<Job<DomainEvent>>) => {
				for (const job of jobs) {
					try {
						const event: DomainEvent = {
							...job.data,
							occurredAt: new Date(job.data.occurredAt),
						};
						await this._guardedHandle(event, handler);
					} catch (error) {
						this.logger.error(`Handler ${handler.handlerName} failed: ${error}`);
						throw error;
					}
				}
			},
		);
	}
}

// Tự đăng ký vào Core Registry
registerEventBus(
	"pgboss",
	(config: PgBossEventBusConfig) => new PgBossEventBus(config),
);
