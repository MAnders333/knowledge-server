/**
 * Activation from an excluded working directory (config.jsonc `exclude`).
 *
 * An excluded request gets no activation: its text is not embedded, not logged
 * and not recorded. The fake engine counts calls, so a test fails if any path
 * reaches the engine, and the logger spies catch any path that logs the text.
 */
import {
	type Mock,
	afterEach,
	beforeEach,
	describe,
	expect,
	it,
	mock,
	spyOn,
} from "bun:test";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import type { Hono } from "hono";
import type { ActivationEngine } from "../src/activation/activate";
import { createApp } from "../src/api/server";
import type { ConsolidationEngine } from "../src/consolidation/consolidate";
import { KnowledgeDB } from "../src/db/sqlite/index";
import { ServerStateDB } from "../src/db/state/index";
import { directoryExclusion } from "../src/excluded-directories";
import { logger } from "../src/logger";

const HOST = "127.0.0.1:3179";
const SECRET_QUERY = "Notes for my 1:1 with Dana about her performance review";
const SECRET_PROMPT = `${SECRET_QUERY}, and what she said last week`;
const ALLOWED_QUERY = "How does the churn model handle segment X onboarding";
const MCP_HEADERS = {
	"Content-Type": "application/json",
	Accept: "application/json, text/event-stream",
};

function consolidationStub(): ConsolidationEngine {
	return {
		consolidate: async () => ({ duration: 0 }),
		get isConsolidating() {
			return false;
		},
		tryLock: () => true,
		consolidationOutcome: () => ({
			consecutiveFailures: 0,
			lastError: null,
			lastErrorAt: null,
			lastSuccessAt: null,
		}),
		unlock: () => {},
		close: () => {},
	} as unknown as ConsolidationEngine;
}

/** Parse a JSON-RPC reply sent either as plain JSON or as one SSE message. */
async function readRpc(res: Response): Promise<{ result: unknown }> {
	const text = await res.text();
	if ((res.headers.get("content-type") ?? "").includes("text/event-stream")) {
		const line = text.split("\n").find((l) => l.startsWith("data:"));
		if (!line) throw new Error(`no data line in SSE body: ${text}`);
		return JSON.parse(line.slice("data:".length));
	}
	return JSON.parse(text);
}

describe("API — activation from an excluded directory", () => {
	let tempDir: string;
	let db: KnowledgeDB;
	let serverStateDb: ServerStateDB;
	let activate: Mock<() => Promise<unknown>>;
	let app: Hono;
	/** Every line the logger wrote during the test, at any level. */
	let logged: string[];

	const excludedDir = (): string => join(tempDir, "private");
	const allowedDir = (): string => join(tempDir, "work");

	beforeEach(() => {
		tempDir = mkdtempSync(join(tmpdir(), "ks-api-exclusion-"));
		db = new KnowledgeDB(
			join(tempDir, "test.db"),
			join(tempDir, "opencode-fake.db"),
		);
		serverStateDb = new ServerStateDB(join(tempDir, "state.db"));
		activate = mock(async () => ({ entries: [], query: "", totalActive: 0 }));
		const activation = {
			activate,
			commitInjections: mock(() => {}),
			embeddings: { embed: mock(async () => [0.1, 0.2, 0.3]) },
		} as unknown as ActivationEngine;

		logged = [];
		for (const level of ["log", "debug", "warn", "error"] as const) {
			spyOn(logger, level).mockImplementation((...args: unknown[]) => {
				logged.push(args.map((a) => String(a)).join(" "));
			});
		}

		app = createApp({
			db,
			serverStateDb,
			activation,
			consolidation: consolidationStub(),
			adminToken: "test-admin-token-exclusion",
			isExcludedDirectory: directoryExclusion([excludedDir()]),
		});
	});

	afterEach(async () => {
		mock.restore();
		await db.close();
		await serverStateDb.close();
		rmSync(tempDir, { recursive: true, force: true });
	});

	const postHook = (body: Record<string, unknown>) =>
		app.request("/hooks/claude-code/user-prompt", {
			method: "POST",
			headers: { Host: HOST, "Content-Type": "application/json" },
			body: JSON.stringify(body),
		});

	const getActivate = (query: string, cwdHeader?: string) =>
		app.request(`/activate?q=${encodeURIComponent(query)}`, {
			headers: {
				Host: HOST,
				...(cwdHeader === undefined ? {} : { "x-knowledge-cwd": cwdHeader }),
			},
		});

	const mcpCall = (cwdHeader?: string) =>
		app.request("/mcp", {
			method: "POST",
			headers: {
				Host: HOST,
				...MCP_HEADERS,
				...(cwdHeader === undefined ? {} : { "x-knowledge-cwd": cwdHeader }),
			},
			body: JSON.stringify({
				jsonrpc: "2.0",
				id: 2,
				method: "tools/call",
				params: { name: "activate", arguments: { cues: SECRET_QUERY } },
			}),
		});

	describe("UserPromptSubmit hook", () => {
		it("answers an excluded cwd with an empty output and never activates", async () => {
			const res = await postHook({
				prompt: SECRET_PROMPT,
				cwd: join(excludedDir(), "1on1"),
			});

			expect(res.status).toBe(200);
			expect(await res.json()).toEqual({});
			expect(activate).not.toHaveBeenCalled();
			expect(logged.join("\n")).not.toContain("Dana");
		});

		it("activates a prompt from an allowed cwd", async () => {
			await postHook({ prompt: ALLOWED_QUERY, cwd: allowedDir() });

			expect(activate).toHaveBeenCalledTimes(1);
		});
	});

	describe("GET /activate", () => {
		it("returns an empty result for an excluded cwd, without embedding or logging the query", async () => {
			const res = await getActivate(
				SECRET_QUERY,
				encodeURIComponent(join(excludedDir(), "1on1")),
			);

			expect(res.status).toBe(200);
			const body = (await res.json()) as {
				entries: unknown[];
				context: string;
			};
			expect(body.entries).toEqual([]);
			expect(body.context).toBe("");
			expect(activate).not.toHaveBeenCalled();
			expect(logged.join("\n")).not.toContain("Dana");
		});

		it("activates when the request carries no cwd, since no directory is known", async () => {
			await getActivate(ALLOWED_QUERY);

			expect(activate).toHaveBeenCalledTimes(1);
		});

		it("activates a query from an allowed cwd", async () => {
			await getActivate(ALLOWED_QUERY, encodeURIComponent(allowedDir()));

			expect(activate).toHaveBeenCalledTimes(1);
		});

		it("fails closed when the cwd header cannot be decoded", async () => {
			const res = await getActivate(ALLOWED_QUERY, "%E0%A4%A");

			expect(res.status).toBe(200);
			expect(activate).not.toHaveBeenCalled();
		});
	});

	describe("POST /mcp activate tool", () => {
		it("does not activate a cue from an excluded cwd", async () => {
			const res = await mcpCall(
				encodeURIComponent(join(excludedDir(), "1on1")),
			);
			const reply = (await readRpc(res)) as {
				result: { content: Array<{ text: string }> };
			};

			expect(reply.result.content[0].text).toContain(
				"No relevant knowledge found",
			);
			expect(activate).not.toHaveBeenCalled();
			expect(logged.join("\n")).not.toContain("Dana");
		});

		it("activates a cue from an allowed cwd", async () => {
			await mcpCall(encodeURIComponent(allowedDir()));

			expect(activate).toHaveBeenCalledTimes(1);
		});
	});
});
