/**
 * Tests for PiEpisodeReader.
 *
 * PiEpisodeReader reads pi's JSONL session files
 * (<agentDir>/sessions/--<cwd-encoded>--/<timestamp>_<uuid>.jsonl, format v3).
 * These tests create a minimal fake ~/.pi layout in a temp dir, seed it with
 * JSONL records, and exercise the parsing + segmentation logic without any
 * network calls.
 *
 * Covered:
 *   - resolvePiSessionsDirs — multi-layer discovery (<root>/<layer>/sessions)
 *   - getCandidateSessions / countNewSessions — mtime + timestamp cursor filtering
 *   - getNewEpisodes — no-compaction segmentation
 *   - getNewEpisodes — compaction + branch_summary summary path (inline summaries)
 *   - getNewEpisodes — already-processed range exclusion (processedRanges)
 *   - getNewEpisodes — minSessionMessages filter
 *   - user/assistant extraction (text + thinking; toolCall args skipped)
 *   - toolResult extraction with allowlist (toolName carried directly)
 *   - bashExecution (excludeFromContext + allowlist)
 *   - skipped entry types (custom_message, model_change, label, custom)
 *   - title fallback (session_info name → first user message → sessionId)
 */
import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import {
	appendFileSync,
	mkdirSync,
	mkdtempSync,
	rmSync,
	writeFileSync,
} from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { config } from "../src/config";
import {
	PiEpisodeReader,
	resolvePiSessionsDirs,
} from "../src/daemon/readers/pi";
import {
	SESSION_IDLE_FLUSH_MS,
	takeSkipCount,
} from "../src/daemon/readers/shared";
import { directoryExclusion, noExclusion } from "../src/excluded-directories";

// ── Helpers ───────────────────────────────────────────────────────────────────

/** Make a UTC ISO timestamp offset by `deltaMs` from `base`. */
function ts(base: number, deltaMs = 0): string {
	return new Date(base + deltaMs).toISOString();
}

/** pi session header record. */
function headerRecord(opts: {
	id: string;
	cwd?: string;
	timestamp: string;
}): string {
	return JSON.stringify({
		type: "session",
		version: 3,
		id: opts.id,
		timestamp: opts.timestamp,
		cwd: opts.cwd ?? CWD,
	});
}

let entryCounter = 0;
function eid(): string {
	entryCounter += 1;
	return entryCounter.toString(16).padStart(8, "0");
}

/** pi `message` entry. */
function msgRecord(opts: {
	role: "user" | "assistant" | "toolResult" | "bashExecution";
	timestamp: string;
	content?: string | object[];
	toolName?: string;
	command?: string;
	output?: string;
	excludeFromContext?: boolean;
}): string {
	const message: Record<string, unknown> = { role: opts.role };
	if (opts.content !== undefined) message.content = opts.content;
	if (opts.toolName !== undefined) message.toolName = opts.toolName;
	if (opts.command !== undefined) message.command = opts.command;
	if (opts.output !== undefined) message.output = opts.output;
	if (opts.excludeFromContext !== undefined)
		message.excludeFromContext = opts.excludeFromContext;
	return JSON.stringify({
		type: "message",
		id: eid(),
		parentId: null,
		timestamp: opts.timestamp,
		message,
	});
}

/** pi compaction / branch_summary entry (summary inlined). */
function summaryRecord(opts: {
	type: "compaction" | "branch_summary";
	timestamp: string;
	summary: string;
}): string {
	return JSON.stringify({
		type: opts.type,
		id: eid(),
		parentId: null,
		timestamp: opts.timestamp,
		summary: opts.summary,
		tokensBefore: 50000,
	});
}

/** pi metadata entries that must be skipped. */
function metaRecord(type: string, timestamp: string): string {
	return JSON.stringify({ type, id: eid(), parentId: null, timestamp });
}

// ── Fixtures ──────────────────────────────────────────────────────────────────

const PROJECT_DIR = "--home-user-project--"; // pi-encoded cwd dir name
const SESSION_UUID = "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee";
const SESSION_FILE = `2026-08-04T10-00-00-000Z_${SESSION_UUID}.jsonl`;
const CWD = "/home/user/project";

const BASE = 1_700_000_000_000; // arbitrary fixed unix ms

let tmpDir: string;
let piRoot: string;
let agentSessions: string;
let projectPath: string;
let sessionFilePath: string;
let reader: PiEpisodeReader;

beforeEach(() => {
	entryCounter = 0;
	tmpDir = mkdtempSync(join(tmpdir(), "ks-pi-test-"));
	piRoot = join(tmpDir, ".pi");
	agentSessions = join(piRoot, "agent", "sessions");
	projectPath = join(agentSessions, PROJECT_DIR);
	mkdirSync(projectPath, { recursive: true });
	sessionFilePath = join(projectPath, SESSION_FILE);
	reader = new PiEpisodeReader([agentSessions], "pi", noExclusion);
});

afterEach(() => {
	reader.close();
	rmSync(tmpDir, { recursive: true, force: true });
});

function writeSession(lines: string[]): void {
	writeFileSync(sessionFilePath, `${lines.join("\n")}\n`);
}

/** Four plain messages — enough to pass minSessionMessages (default 4). */
function fourMessages(startDelta = 0): string[] {
	return [
		msgRecord({
			role: "user",
			timestamp: ts(BASE, startDelta),
			content: "hello",
		}),
		msgRecord({
			role: "assistant",
			timestamp: ts(BASE, startDelta + 1000),
			content: [{ type: "text", text: "hi there" }],
		}),
		msgRecord({
			role: "user",
			timestamp: ts(BASE, startDelta + 2000),
			content: "how are you",
		}),
		msgRecord({
			role: "assistant",
			timestamp: ts(BASE, startDelta + 3000),
			content: [{ type: "text", text: "fine" }],
		}),
	];
}

// ── resolvePiSessionsDirs ─────────────────────────────────────────────────────

describe("resolvePiSessionsDirs", () => {
	it("discovers sessions dirs across multiple layers", () => {
		// Add a second layer (work) and a non-layer dir (shared — no sessions inside)
		mkdirSync(join(piRoot, "work", "sessions"), { recursive: true });
		mkdirSync(join(piRoot, "shared"), { recursive: true });

		const dirs = resolvePiSessionsDirs(piRoot);
		expect(dirs).toHaveLength(2);
		expect(dirs).toContain(agentSessions);
		expect(dirs).toContain(join(piRoot, "work", "sessions"));
	});

	it("includes <root>/sessions when the root is itself an agent dir", () => {
		const directRoot = join(tmpDir, "direct-agent");
		mkdirSync(join(directRoot, "sessions"), { recursive: true });

		const dirs = resolvePiSessionsDirs(directRoot);
		expect(dirs).toEqual([join(directRoot, "sessions")]);
	});

	it("returns empty when the root does not exist", () => {
		expect(resolvePiSessionsDirs(join(tmpDir, "nope"))).toEqual([]);
	});
});

// ── getCandidateSessions / countNewSessions ───────────────────────────────────

describe("PiEpisodeReader.getCandidateSessions", () => {
	it("returns the session when entries are newer than the cursor", () => {
		writeSession([
			headerRecord({ id: SESSION_UUID, timestamp: ts(BASE, 0) }),
			...fourMessages(0),
		]);

		const candidates = reader.getCandidateSessions(BASE - 1);
		expect(candidates).toHaveLength(1);
		expect(candidates[0].id).toBe(SESSION_UUID);
		expect(candidates[0].maxMessageTime).toBe(BASE + 3000);
	});

	it("excludes sessions whose entries are all at or before the cursor", () => {
		writeSession([
			headerRecord({ id: SESSION_UUID, timestamp: ts(BASE, 0) }),
			msgRecord({ role: "user", timestamp: ts(BASE, 0), content: "old" }),
			msgRecord({
				role: "assistant",
				timestamp: ts(BASE, 0),
				content: [{ type: "text", text: "old reply" }],
			}),
		]);

		expect(reader.getCandidateSessions(BASE)).toHaveLength(0);
		expect(reader.countNewSessions(BASE)).toBe(0);
	});

	it("orders sessions by maxMessageTime ASC and respects limit", () => {
		const session2Uuid = "11111111-2222-3333-4444-555555555555";
		writeSession([
			headerRecord({ id: SESSION_UUID, timestamp: ts(BASE, 5000) }),
			...fourMessages(5000),
		]);
		writeFileSync(
			join(projectPath, `2026-08-04T09-00-00-000Z_${session2Uuid}.jsonl`),
			`${[
				headerRecord({ id: session2Uuid, timestamp: ts(BASE, 1000) }),
				...fourMessages(1000),
			].join("\n")}\n`,
		);

		const candidates = reader.getCandidateSessions(BASE - 1);
		expect(candidates).toHaveLength(2);
		expect(candidates[0].id).toBe(session2Uuid); // earlier maxMessageTime first
		expect(candidates[1].id).toBe(SESSION_UUID);

		expect(reader.getCandidateSessions(BASE - 1, 1)).toHaveLength(1);
	});
});

// ── getNewEpisodes: no-compaction path ────────────────────────────────────────

describe("PiEpisodeReader.getNewEpisodes (no compaction)", () => {
	it("produces one messages episode with user + assistant content", () => {
		writeSession([
			headerRecord({ id: SESSION_UUID, timestamp: ts(BASE, 0) }),
			...fourMessages(0),
		]);

		const candidates = reader.getCandidateSessions(BASE - 1);
		const episodes = reader.getNewEpisodes(
			candidates.map((c) => c.id),
			new Map(),
		);

		expect(episodes).toHaveLength(1);
		const ep = episodes[0];
		expect(ep.source).toBe("pi");
		expect(ep.sessionId).toBe(SESSION_UUID);
		expect(ep.contentType).toBe("messages");
		expect(ep.projectName).toBe("project"); // last component of cwd
		expect(ep.directory).toBe(CWD);
		expect(ep.content).toContain("user: hello");
		expect(ep.content).toContain("assistant: fine");
		expect(ep.maxMessageTime).toBe(BASE + 3000);
		// start/end IDs are pi entry ids (8-char hex)
		expect(ep.startMessageId).toMatch(/^[0-9a-f]{8}$/);
		expect(ep.endMessageId).toMatch(/^[0-9a-f]{8}$/);
	});

	it("includes assistant thinking parts but skips toolCall arguments", () => {
		writeSession([
			headerRecord({ id: SESSION_UUID, timestamp: ts(BASE, 0) }),
			msgRecord({
				role: "user",
				timestamp: ts(BASE, 0),
				content: "fix the bug",
			}),
			msgRecord({
				role: "assistant",
				timestamp: ts(BASE, 1000),
				content: [
					{ type: "thinking", thinking: "THINKING TRACE" },
					{
						type: "toolCall",
						id: "tc1",
						name: "bash",
						arguments: { command: "rm -rf /" },
					},
					{ type: "text", text: "Done." },
				],
			}),
			msgRecord({ role: "user", timestamp: ts(BASE, 2000), content: "thanks" }),
			msgRecord({
				role: "assistant",
				timestamp: ts(BASE, 3000),
				content: [{ type: "text", text: "welcome" }],
			}),
		]);

		const candidates = reader.getCandidateSessions(BASE - 1);
		const episodes = reader.getNewEpisodes(
			candidates.map((c) => c.id),
			new Map(),
		);

		expect(episodes).toHaveLength(1);
		expect(episodes[0].content).toContain("THINKING TRACE");
		expect(episodes[0].content).not.toContain("rm -rf");
	});

	it("skips metadata entries and custom_message content", () => {
		writeSession([
			headerRecord({ id: SESSION_UUID, timestamp: ts(BASE, 0) }),
			metaRecord("model_change", ts(BASE, 100)),
			metaRecord("thinking_level_change", ts(BASE, 200)),
			metaRecord("label", ts(BASE, 300)),
			metaRecord("custom", ts(BASE, 400)),
			JSON.stringify({
				type: "custom_message",
				id: eid(),
				parentId: null,
				timestamp: ts(BASE, 500),
				customType: "knowledge",
				content: "INJECTED CONTEXT — must not be re-ingested",
				display: false,
			}),
			...fourMessages(1000),
		]);

		const candidates = reader.getCandidateSessions(BASE - 1);
		const episodes = reader.getNewEpisodes(
			candidates.map((c) => c.id),
			new Map(),
		);

		expect(episodes).toHaveLength(1);
		expect(episodes[0].content).not.toContain("INJECTED CONTEXT");
	});

	it("applies the minSessionMessages filter", () => {
		writeSession([
			headerRecord({ id: SESSION_UUID, timestamp: ts(BASE, 0) }),
			msgRecord({ role: "user", timestamp: ts(BASE, 0), content: "hi" }),
			msgRecord({
				role: "assistant",
				timestamp: ts(BASE, 1000),
				content: [{ type: "text", text: "hello" }],
			}),
		]);

		const candidates = reader.getCandidateSessions(BASE - 1);
		expect(candidates).toHaveLength(1); // candidate, but too few messages
		const episodes = reader.getNewEpisodes(
			candidates.map((c) => c.id),
			new Map(),
		);
		expect(episodes).toHaveLength(0);
	});
});

// ── getNewEpisodes: compaction / branch_summary path ──────────────────────────

describe("PiEpisodeReader.getNewEpisodes (summaries)", () => {
	it("turns a compaction entry into a compaction_summary episode plus tail", () => {
		writeSession([
			headerRecord({ id: SESSION_UUID, timestamp: ts(BASE, 0) }),
			...fourMessages(0),
			summaryRecord({
				type: "compaction",
				timestamp: ts(BASE, 4000),
				summary: "COMPACTION SUMMARY: user set up pi config",
			}),
			...fourMessages(5000),
		]);

		const candidates = reader.getCandidateSessions(BASE - 1);
		const episodes = reader.getNewEpisodes(
			candidates.map((c) => c.id),
			new Map(),
		);

		expect(episodes).toHaveLength(2);
		const summary = episodes[0];
		expect(summary.contentType).toBe("compaction_summary");
		expect(summary.content).toBe("COMPACTION SUMMARY: user set up pi config");
		expect(summary.startMessageId).toBe(summary.endMessageId);

		const tail = episodes[1];
		expect(tail.contentType).toBe("messages");
		// Tail contains only post-compaction messages
		expect(tail.content).toContain("user: hello");
		expect(tail.maxMessageTime).toBe(BASE + 8000);
	});

	it("also treats branch_summary entries as summary episodes", () => {
		writeSession([
			headerRecord({ id: SESSION_UUID, timestamp: ts(BASE, 0) }),
			...fourMessages(0),
			summaryRecord({
				type: "branch_summary",
				timestamp: ts(BASE, 4000),
				summary: "BRANCH: explored approach A",
			}),
			summaryRecord({
				type: "compaction",
				timestamp: ts(BASE, 5000),
				summary: "COMPACTION after branch",
			}),
			...fourMessages(6000),
		]);

		const candidates = reader.getCandidateSessions(BASE - 1);
		const episodes = reader.getNewEpisodes(
			candidates.map((c) => c.id),
			new Map(),
		);

		expect(episodes).toHaveLength(3);
		expect(episodes[0].content).toBe("BRANCH: explored approach A");
		expect(episodes[1].content).toBe("COMPACTION after branch");
		expect(episodes[2].contentType).toBe("messages");
	});

	it("omits the tail episode when post-summary messages are below the minimum", () => {
		writeSession([
			headerRecord({ id: SESSION_UUID, timestamp: ts(BASE, 0) }),
			...fourMessages(0),
			summaryRecord({
				type: "compaction",
				timestamp: ts(BASE, 4000),
				summary: "SUMMARY",
			}),
			msgRecord({
				role: "user",
				timestamp: ts(BASE, 5000),
				content: "one more",
			}),
		]);

		const candidates = reader.getCandidateSessions(BASE - 1);
		const episodes = reader.getNewEpisodes(
			candidates.map((c) => c.id),
			new Map(),
		);

		expect(episodes).toHaveLength(1);
		expect(episodes[0].contentType).toBe("compaction_summary");
	});
});

// ── getNewEpisodes: processedRanges exclusion ─────────────────────────────────

describe("PiEpisodeReader.getNewEpisodes (processedRanges)", () => {
	it("excludes episodes whose (start, end) range was already processed", () => {
		writeSession([
			headerRecord({ id: SESSION_UUID, timestamp: ts(BASE, 0) }),
			...fourMessages(0),
		]);

		const first = reader.getNewEpisodes(
			reader.getCandidateSessions(BASE - 1).map((c) => c.id),
			new Map(),
		);
		expect(first).toHaveLength(1);

		const processed = new Map([
			[
				SESSION_UUID,
				[
					{
						source: "pi",
						startMessageId: first[0].startMessageId,
						endMessageId: first[0].endMessageId,
					},
				],
			],
		]);

		const second = reader.getNewEpisodes(
			reader.getCandidateSessions(BASE - 1).map((c) => c.id),
			processed,
		);
		expect(second).toHaveLength(0);
	});
});

// ── Tool outputs ──────────────────────────────────────────────────────────────

describe("PiEpisodeReader tool output extraction", () => {
	it("includes allowlisted toolResult output (toolName carried directly)", () => {
		const originalAllowlist = config.consolidation.includeToolOutputs;
		config.consolidation.includeToolOutputs = ["read"];
		try {
			writeSession([
				headerRecord({ id: SESSION_UUID, timestamp: ts(BASE, 0) }),
				msgRecord({
					role: "user",
					timestamp: ts(BASE, 0),
					content: "read the file",
				}),
				msgRecord({
					role: "toolResult",
					timestamp: ts(BASE, 1000),
					toolName: "read",
					content: [{ type: "text", text: "ALLOWLISTED FILE CONTENT" }],
				}),
				msgRecord({
					role: "toolResult",
					timestamp: ts(BASE, 2000),
					toolName: "other_tool",
					content: [{ type: "text", text: "NOT ALLOWLISTED" }],
				}),
				msgRecord({
					role: "assistant",
					timestamp: ts(BASE, 3000),
					content: [{ type: "text", text: "done reading" }],
				}),
				msgRecord({ role: "user", timestamp: ts(BASE, 4000), content: "ok" }),
			]);

			const candidates = reader.getCandidateSessions(BASE - 1);
			const episodes = reader.getNewEpisodes(
				candidates.map((c) => c.id),
				new Map(),
			);

			expect(episodes).toHaveLength(1);
			expect(episodes[0].content).toContain("[tool: read]");
			expect(episodes[0].content).toContain("ALLOWLISTED FILE CONTENT");
			expect(episodes[0].content).not.toContain("NOT ALLOWLISTED");
		} finally {
			config.consolidation.includeToolOutputs = originalAllowlist;
		}
	});

	it("includes bashExecution when bash is allowlisted, skips excludeFromContext", () => {
		const originalAllowlist = config.consolidation.includeToolOutputs;
		config.consolidation.includeToolOutputs = ["bash"];
		try {
			writeSession([
				headerRecord({ id: SESSION_UUID, timestamp: ts(BASE, 0) }),
				msgRecord({ role: "user", timestamp: ts(BASE, 0), content: "run it" }),
				msgRecord({
					role: "bashExecution",
					timestamp: ts(BASE, 1000),
					command: "ls -la",
					output: "VISIBLE OUTPUT",
				}),
				msgRecord({
					role: "bashExecution",
					timestamp: ts(BASE, 2000),
					command: "cat .env",
					output: "HIDDEN OUTPUT",
					excludeFromContext: true,
				}),
				msgRecord({
					role: "assistant",
					timestamp: ts(BASE, 3000),
					content: [{ type: "text", text: "ran it" }],
				}),
				msgRecord({ role: "user", timestamp: ts(BASE, 4000), content: "ok" }),
			]);

			const candidates = reader.getCandidateSessions(BASE - 1);
			const episodes = reader.getNewEpisodes(
				candidates.map((c) => c.id),
				new Map(),
			);

			expect(episodes).toHaveLength(1);
			expect(episodes[0].content).toContain("$ ls -la");
			expect(episodes[0].content).toContain("VISIBLE OUTPUT");
			expect(episodes[0].content).not.toContain("HIDDEN OUTPUT");
		} finally {
			config.consolidation.includeToolOutputs = originalAllowlist;
		}
	});

	it("labels toolResult output as tool output, not as a user turn", () => {
		const originalAllowlist = config.consolidation.includeToolOutputs;
		config.consolidation.includeToolOutputs = ["read"];
		try {
			writeSession([
				headerRecord({ id: SESSION_UUID, timestamp: ts(BASE, 0) }),
				msgRecord({ role: "user", timestamp: ts(BASE, 0), content: "read it" }),
				msgRecord({
					role: "toolResult",
					timestamp: ts(BASE, 1000),
					toolName: "read",
					content: [{ type: "text", text: "TOOL BODY" }],
				}),
				msgRecord({
					role: "assistant",
					timestamp: ts(BASE, 2000),
					content: [{ type: "text", text: "got it" }],
				}),
				msgRecord({ role: "user", timestamp: ts(BASE, 3000), content: "ok" }),
			]);

			const candidates = reader.getCandidateSessions(BASE - 1);
			const episodes = reader.getNewEpisodes(
				candidates.map((c) => c.id),
				new Map(),
			);
			expect(episodes).toHaveLength(1);
			expect(episodes[0].content).toContain(
				"tool output (third-party text): [tool: read]\nTOOL BODY",
			);
			expect(episodes[0].content).not.toContain("user: [tool: read]");
		} finally {
			config.consolidation.includeToolOutputs = originalAllowlist;
		}
	});
});

// ── Title fallback ────────────────────────────────────────────────────────────

describe("PiEpisodeReader session title", () => {
	it("prefers session_info name over first message preview", () => {
		writeSession([
			headerRecord({ id: SESSION_UUID, timestamp: ts(BASE, 0) }),
			...fourMessages(0),
			JSON.stringify({
				type: "session_info",
				id: eid(),
				parentId: null,
				timestamp: ts(BASE, 5000),
				name: "Set up pi knowledge integration",
			}),
		]);

		const candidates = reader.getCandidateSessions(BASE - 1);
		const episodes = reader.getNewEpisodes(
			candidates.map((c) => c.id),
			new Map(),
		);
		expect(episodes[0].sessionTitle).toBe("Set up pi knowledge integration");
	});

	it("falls back to a truncated first user message", () => {
		writeSession([
			headerRecord({ id: SESSION_UUID, timestamp: ts(BASE, 0) }),
			...fourMessages(0),
		]);

		const candidates = reader.getCandidateSessions(BASE - 1);
		const episodes = reader.getNewEpisodes(
			candidates.map((c) => c.id),
			new Map(),
		);
		expect(episodes[0].sessionTitle).toBe("hello");
	});
});

// ── Injected knowledge guard ──────────────────────────────────────────────────

const INJECTED_BLOCK = [
	"<addrl-activated-knowledge>",
	"## Recalled Knowledge (from prior sessions)",
	"- [fact] Deploys go out on Thursdays",
	"</addrl-activated-knowledge>",
].join("\n");

describe("PiEpisodeReader — injected knowledge guard", () => {
	/** Session whose first message is `first`, then four plain messages; returns the episodes. */
	function extractWithFirst(first: {
		role: "user" | "assistant";
		text: string;
	}) {
		writeSession([
			headerRecord({ id: SESSION_UUID, timestamp: ts(BASE, 0) }),
			msgRecord({
				role: first.role,
				timestamp: ts(BASE, 1000),
				content:
					first.role === "user"
						? first.text
						: [{ type: "text", text: first.text }],
			}),
			msgRecord({
				role: "user",
				timestamp: ts(BASE, 2000),
				content: "question one",
			}),
			msgRecord({
				role: "assistant",
				timestamp: ts(BASE, 3000),
				content: [{ type: "text", text: "answer one" }],
			}),
			msgRecord({
				role: "user",
				timestamp: ts(BASE, 4000),
				content: "question two",
			}),
			msgRecord({
				role: "assistant",
				timestamp: ts(BASE, 5000),
				content: [{ type: "text", text: "answer two" }],
			}),
		]);
		const candidates = reader.getCandidateSessions(BASE - 1);
		return reader.getNewEpisodes(
			candidates.map((c) => c.id),
			new Map(),
		);
	}

	it("removes the injected block from a user message and keeps the rest", () => {
		const episodes = extractWithFirst({
			role: "user",
			text: `Context follows.\n${INJECTED_BLOCK}`,
		});
		expect(episodes).toHaveLength(1);
		expect(episodes[0].content).not.toContain("addrl-activated-knowledge");
		expect(episodes[0].content).not.toContain("Deploys go out on Thursdays");
		expect(episodes[0].content).toContain("question one");
	});

	it("keeps an assistant message that only quotes the injected tag", () => {
		const episodes = extractWithFirst({
			role: "assistant",
			text: "The block opens with <addrl-activated-knowledge> and closes with </addrl-activated-knowledge>.",
		});
		expect(episodes).toHaveLength(1);
		expect(episodes[0].content).not.toContain("addrl-activated-knowledge");
		expect(episodes[0].content).toContain("question one");
	});

	it("removes an injected block past 60K characters and keeps the text before it", () => {
		const episodes = extractWithFirst({
			role: "user",
			text: `${"x".repeat(60_000)}\n${INJECTED_BLOCK}`,
		});
		expect(episodes).toHaveLength(1);
		expect(episodes[0].content).not.toContain("addrl-activated-knowledge");
		expect(episodes[0].content).not.toContain("Deploys go out on Thursdays");
		expect(episodes[0].content).toContain("xxxx");
		expect(episodes[0].content).toContain("question one");
	});

	it("removes an injected block past 60K characters and keeps the text before it", () => {
		const episodes = extractWithFirst({
			role: "assistant",
			text: `${"x".repeat(60_000)}\n${INJECTED_BLOCK}`,
		});
		expect(episodes).toHaveLength(1);
		expect(episodes[0].content).not.toContain("addrl-activated-knowledge");
		expect(episodes[0].content).not.toContain("Deploys go out on Thursdays");
		expect(episodes[0].content).toContain("xxxx");
		expect(episodes[0].content).toContain("question one");
	});

	it("keeps ordinary messages unchanged", () => {
		const episodes = extractWithFirst({
			role: "user",
			text: "plain first message",
		});
		expect(episodes).toHaveLength(1);
		expect(episodes[0].content).toContain("  user: plain first message");
		expect(episodes[0].content).toContain("  assistant: answer one");
	});
});

// ── ARC-07: chunk growth, tail hold-back, poison pills ───────────────────────

/** Entry id of a JSONL line built by msgRecord / headerRecord. */
function idOf(line: string): string {
	const record: unknown = JSON.parse(line);
	if (
		typeof record === "object" &&
		record !== null &&
		"id" in record &&
		typeof record.id === "string"
	) {
		return record.id;
	}
	throw new Error(`fixture line has no string id: ${line}`);
}

/** `count` plain messages numbered from `first`: user on even turns, assistant on odd. */
function turnMessages(first: number, count: number, startMs: number): string[] {
	const lines: string[] = [];
	for (let i = 0; i < count; i++) {
		const n = first + i;
		const timestamp = ts(startMs, i * 1000);
		lines.push(
			n % 2 === 0
				? msgRecord({ role: "user", timestamp, content: `turn ${n}` })
				: msgRecord({
						role: "assistant",
						timestamp,
						content: [{ type: "text", text: `turn ${n}` }],
					}),
		);
	}
	return lines;
}

/** getNewEpisodes over the fixture session's candidates. */
function episodesNow(
	r: PiEpisodeReader,
	processed: Map<
		string,
		Array<{ source: string; startMessageId: string; endMessageId: string }>
	> = new Map(),
) {
	return r.getNewEpisodes(
		r.getCandidateSessions(BASE - 1).map((c) => c.id),
		processed,
	);
}

/** processedRanges for the fixture session, one range per produced episode. */
function rangesFrom(
	episodes: Array<{ startMessageId: string; endMessageId: string }>,
) {
	return new Map([
		[
			SESSION_UUID,
			episodes.map((ep) => ({
				source: "pi",
				startMessageId: ep.startMessageId,
				endMessageId: ep.endMessageId,
			})),
		],
	]);
}

describe("PiEpisodeReader — chunk growth (ARC-07)", () => {
	it("emits only the appended tail, and nothing when unchanged", () => {
		const k = config.consolidation.minSessionMessages;
		writeSession([
			headerRecord({ id: SESSION_UUID, timestamp: ts(BASE, 0) }),
			...turnMessages(0, 4, BASE),
		]);

		const first = episodesNow(reader);
		expect(first).toHaveLength(1);

		const added = turnMessages(4, k, BASE + 10_000);
		appendFileSync(sessionFilePath, `${added.join("\n")}\n`);
		const second = episodesNow(reader, rangesFrom(first));
		expect(second).toHaveLength(1);
		expect(second[0].startMessageId).toBe(idOf(added[0]));
		expect(second[0].endMessageId).toBe(idOf(added[k - 1]));
		expect(second[0].content.split("turn ").length - 1).toBe(k);
		expect(second[0].content).not.toContain("turn 0");

		expect(episodesNow(reader, rangesFrom([...first, ...second]))).toEqual([]);
	});
});

describe("PiEpisodeReader — tail hold-back (ARC-07)", () => {
	it("holds back a small tail while the session is active", () => {
		const now = Date.now();
		writeSession([
			headerRecord({ id: SESSION_UUID, timestamp: ts(now, -7_200_000) }),
			...turnMessages(0, 4, now - 7_200_000),
		]);
		const first = episodesNow(reader);
		expect(first).toHaveLength(1);

		appendFileSync(
			sessionFilePath,
			`${turnMessages(4, 2, now - 1_000).join("\n")}\n`,
		);
		expect(episodesNow(reader, rangesFrom(first))).toEqual([]);
	});

	it("flushes a small tail once the session is idle", () => {
		const now = Date.now();
		writeSession([
			headerRecord({ id: SESSION_UUID, timestamp: ts(now, -7_200_000) }),
			...turnMessages(0, 4, now - 7_200_000),
		]);
		const first = episodesNow(reader);

		appendFileSync(
			sessionFilePath,
			`${turnMessages(4, 2, now - SESSION_IDLE_FLUSH_MS - 60_000).join("\n")}\n`,
		);
		const flushed = episodesNow(reader, rangesFrom(first));
		expect(flushed).toHaveLength(1);
		expect(flushed[0].content).toContain("turn 5");
	});
});

describe("PiEpisodeReader — poison pills (ARC-07)", () => {
	it("skips null, non-object and malformed lines without dropping other sessions", () => {
		takeSkipCount("pi");
		const healthyId = "11111111-2222-3333-4444-555555555555";
		writeSession([
			headerRecord({ id: SESSION_UUID, timestamp: ts(BASE, 0) }),
			"null",
			...fourMessages(0),
			"42",
			"{not json",
		]);
		writeFileSync(
			join(projectPath, `2026-08-04T09-00-00-000Z_${healthyId}.jsonl`),
			`${[
				headerRecord({ id: healthyId, timestamp: ts(BASE, 1000) }),
				...fourMessages(1000),
			].join("\n")}\n`,
		);

		const episodes = episodesNow(reader);
		expect(episodes.map((ep) => ep.sessionId).sort()).toEqual(
			[SESSION_UUID, healthyId].sort(),
		);
		expect(takeSkipCount("pi")).toBeGreaterThan(0);
	});

	it("counts an unreadable session file as a skip and keeps the others", () => {
		takeSkipCount("pi");
		// Listed as *.jsonl and stat-able, but reading it as a file fails.
		mkdirSync(join(projectPath, "2026-08-04T08-00-00-000Z_broken.jsonl"));
		writeSession([
			headerRecord({ id: SESSION_UUID, timestamp: ts(BASE, 0) }),
			...fourMessages(0),
		]);

		const episodes = episodesNow(reader);
		expect(episodes.map((ep) => ep.sessionId)).toEqual([SESSION_UUID]);
		expect(takeSkipCount("pi")).toBeGreaterThan(0);
	});
});

describe("PiEpisodeReader — directory exclusion", () => {
	const PRIVATE = "/home/user/private";

	it("skips a session whose header cwd is excluded, for candidates and episodes", () => {
		writeSession([
			headerRecord({
				id: SESSION_UUID,
				cwd: `${PRIVATE}/1on1`,
				timestamp: ts(BASE),
			}),
			...fourMessages(),
		]);
		const excluded = new PiEpisodeReader(
			[agentSessions],
			"pi",
			directoryExclusion([PRIVATE]),
		);

		expect(excluded.getCandidateSessions(0)).toEqual([]);
		expect(excluded.getNewEpisodes([SESSION_UUID], new Map())).toEqual([]);
		excluded.close();
	});

	it("keeps a session whose cwd lies outside the excluded directory", () => {
		writeSession([
			headerRecord({ id: SESSION_UUID, cwd: CWD, timestamp: ts(BASE) }),
			...fourMessages(),
		]);
		const kept = new PiEpisodeReader(
			[agentSessions],
			"pi",
			directoryExclusion([PRIVATE]),
		);

		expect(kept.getCandidateSessions(0).map((c) => c.id)).toEqual([
			SESSION_UUID,
		]);
		kept.close();
	});
});
