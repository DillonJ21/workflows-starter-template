import { DurableObject } from "cloudflare:workers";

/**
 * WorkflowStatusDO - Durable Object for managing workflow state and WebSocket connections
 *
 * Responsibilities:
 * - Accept and manage WebSocket connections using hibernation API
 * - Track step statuses for a workflow instance
 * - Broadcast updates to all connected clients
 * - Provide RPC method for workflow to update step status
 */
export class WorkflowStatusDO extends DurableObject {
	private stepStatuses: Map<string, string>;
	private currentStep: string | null;
	private workflowStatus: "running" | "completed" | "error";
	private startTimestamps: number[];
	private outstandingStarts: number;

	constructor(ctx: DurableObjectState, env: Env) {
		super(ctx, env);

		this.stepStatuses = new Map();
		this.currentStep = null;
		this.workflowStatus = "running";
		this.startTimestamps = [];
		this.outstandingStarts = 0;

		// Load state from durable storage to survive hibernation/eviction
		ctx.blockConcurrencyWhile(async () => {
			const storedStatuses =
				await ctx.storage.get<Record<string, string>>("stepStatuses");
			const storedCurrent = await ctx.storage.get<string | null>("currentStep");
			const storedWorkflowStatus = await ctx.storage.get<
				"running" | "completed" | "error"
			>("workflowStatus");
			const storedStartTimestamps =
				await ctx.storage.get<number[]>("startTimestamps");
			const storedOutstandingStarts =
				await ctx.storage.get<number>("outstandingStarts");
			this.startTimestamps = storedStartTimestamps ?? [];
			this.outstandingStarts = storedOutstandingStarts ?? 0;

			if (storedStatuses) {
				this.stepStatuses = new Map(Object.entries(storedStatuses));
			} else {
				const steps = [
					"process data",
					"wait 2 seconds",
					"wait for approval",
					"final",
				];
				steps.forEach((s) => this.stepStatuses.set(s, "pending"));
			}

			this.currentStep = storedCurrent ?? null;
			this.workflowStatus = storedWorkflowStatus ?? "running";
		});
	}

	async tryStart(): Promise<
		{ allowed: true } | { allowed: false; reason: string }
	> {
		const now = Date.now();
		this.startTimestamps = this.startTimestamps.filter(
			(timestamp) => timestamp > now - 60_000,
		);

		if (this.startTimestamps.length >= 10) {
			return {
				allowed: false,
				reason: "Workflow start rate limit exceeded",
			};
		}
		if (this.outstandingStarts >= 20) {
			return {
				allowed: false,
				reason: "Maximum outstanding workflows reached",
			};
		}

		this.startTimestamps.push(now);
		this.outstandingStarts += 1;
		await this.ctx.storage.put("startTimestamps", this.startTimestamps);
		await this.ctx.storage.put("outstandingStarts", this.outstandingStarts);
		return { allowed: true };
	}

	async release(): Promise<void> {
		this.outstandingStarts = Math.max(0, this.outstandingStarts - 1);
		await this.ctx.storage.put("outstandingStarts", this.outstandingStarts);
	}

	async fetch(request: Request): Promise<Response> {
		if (request.headers.get("Upgrade") === "websocket") {
			if (this.ctx.getWebSockets().length >= 10) {
				return new Response("Too many WebSocket connections", { status: 503 });
			}

			const pair = new WebSocketPair();
			const [client, server] = Object.values(pair);

			// Use hibernation API - acceptWebSocket allows the DO to hibernate
			this.ctx.acceptWebSocket(server);

			// Send current state immediately upon connection
			server.send(JSON.stringify(this.getStateMessage()));

			return new Response(null, { status: 101, webSocket: client });
		}

		return new Response("Expected WebSocket", { status: 400 });
	}

	/**
	 * RPC method called by the workflow to update step status
	 * This is called via stub.updateStep() from the workflow
	 */
	async updateStep(stepName: string, status: string): Promise<void> {
		this.stepStatuses.set(stepName, status);

		if (status === "running" || status === "waiting") {
			this.currentStep = stepName;
		}

		const allCompleted = Array.from(this.stepStatuses.values()).every(
			(s) => s === "completed",
		);
		if (allCompleted) {
			this.workflowStatus = "completed";
			this.currentStep = null;
		}

		await this.ctx.storage.put(
			"stepStatuses",
			Object.fromEntries(this.stepStatuses),
		);
		await this.ctx.storage.put("currentStep", this.currentStep);
		await this.ctx.storage.put("workflowStatus", this.workflowStatus);

		this.broadcast(this.getStateMessage());
	}

	/**
	 * WebSocket message handler (hibernation API)
	 * Called when a client sends a message
	 */
	async webSocketMessage(_ws: WebSocket, _message: string): Promise<void> {
		// Clients receive state on connection and when workflow status changes.
		// Ignoring client messages prevents repeated state serialization.
	}

	/**
	 * WebSocket close handler (hibernation API)
	 * Called when a client closes the connection
	 */
	async webSocketClose(
		ws: WebSocket,
		code: number,
		reason: string,
		_wasClean: boolean,
	): Promise<void> {
		ws.close(code, reason);
	}

	/**
	 * Broadcast a message to all connected WebSocket clients
	 */
	private broadcast(message: object): void {
		const sockets = this.ctx.getWebSockets();
		const json = JSON.stringify(message);

		for (const socket of sockets) {
			try {
				socket.send(json);
			} catch {
				// Ignore errors for disconnected sockets
			}
		}
	}

	/**
	 * Get the current state as a message object
	 */
	private getStateMessage(): object {
		return {
			type: "workflow_update",
			currentStep: this.currentStep,
			stepStatuses: Object.fromEntries(this.stepStatuses),
			workflowStatus: this.workflowStatus,
			timestamp: Date.now(),
		};
	}
}
