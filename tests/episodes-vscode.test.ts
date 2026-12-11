/**
 * Tests for VSCodeEpisodeReader.
 *
 * VSCode stores each chat session as an individual JSON file under
 * <dataDir>/User/workspaceStorage/<hash>/chatSessions/*.json
 * These tests create a minimal fake VSCode data directory in a temp dir,
 * seed it with session JSON files, and exercise the reader's segmentation
 * + extraction logic without any filesystem access beyond the temp dir.
 *
 * Covered:
 *   - getCandidateSessions / countNewSessions — lastMessageDate cursor filtering
 *   - getNewEpisodes — basic user + assistant message extraction
 *   - getNewEpisodes — response part kind filtering (metadata parts skipped)
 *   - getNewEpisodes — markdownContent and markdownVuln kinds included
 *   - getNewEpisodes — sessions with isEmpty=true skipped
 *   - getNewEpisodes — sessions with missing sessionId skipped
 *   - getNewEpisodes — sessions with lastMessageDate=0 skipped
 *   - getNewEpisodes — sessions with no text content skipped
 *   - getNewEpisodes — processedRanges exclusion
 *   - getNewEpisodes — minSessionMessages filter
 *   - getNewEpisodes — projectName derived from workspace.json folder URI
 *   - getNewEpisodes — ordering by lastMessageDate ASC
 *   - getNewEpisodes — limit parameter
 *   - Malformed JSON session files skipped gracefully
 *   - ARC-07: tail-only growth, hold-back, poison pills
 *   - resolveVSCodeDataDir() — env var branch
 */
import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { config } from "../src/config";
import { takeSkipCount } from "../src/daemon/readers/shared";
import {
	VSCodeEpisodeReader,
	resolveVSCodeDataDir,
	resolveWorkspaceFolder,
} from "../src/daemon/readers/vscode";
import { directoryExclusion, noExclusion } from "../src/excluded-directories";
import type { ProcessedRange } from "../src/types";

// ── Helpers ────────────────────────────────────────────────────────────────────

const BASE = 1_700_000_000_000; // fixed unix ms base for all timestamps

/** Build the standard VSCode directory structure under a fresh temp dir. */
function setupDataDir(): {
	tmpDir: string;
	dataDir: string;
	wsDir: string;
	chatDir: string;
} {
	const tmpDir = mkdtempSync(join(tmpdir(), "ks-vscode-test-"));
	const dataDir = join(tmpDir, "vscode-data");
	const wsDir = join(dataDir, "User", "workspaceStorage", "abc123hash");
	const chatDir = join(wsDir, "chatSessions");
	mkdirSync(chatDir, { recursive: true });
	return { tmpDir, dataDir, wsDir, chatDir };
}

/** Write workspace.json mapping the workspace hash to a fake project path. */
function writeWorkspaceJson(dir: string, folderPath: string): void {
	writeFileSync(
		join(dir, "workspace.json"),
		JSON.stringify({ folder: `file://${folderPath}` }),
	);
}

/** Build a minimal valid VSCode session JSON object. */
function makeSession(opts: {
	sessionId?: string;
	customTitle?: string;
	creationDate?: number;
	lastMessageDate?: number;
	isEmpty?: boolean;
	requests?: Array<{
		requestId?: string;
		messageText?: string;
		timestamp?: number;
		response?: Array<{ kind?: string; value?: string }>;
	}>;
}): object {
	return {
		version: 1,
		sessionId: opts.sessionId ?? "session-uuid-1234",
		customTitle: opts.customTitle,
		creationDate: opts.creationDate ?? BASE,
		lastMessageDate: opts.lastMessageDate ?? BASE + 10_000,
		isEmpty: opts.isEmpty,
		requests: (opts.requests ?? []).map((r, i) => ({
			requestId: r.requestId ?? `req-${i}`,
			timestamp: r.timestamp ?? BASE + i * 1000,
			message:
				r.messageText !== undefined ? { text: r.messageText } : undefined,
			response: r.response,
		})),
	};
}

/** Write a session JSON file into the given chatDir. */
function writeSession(
	chatDir: string,
	filename: string,
	session: object,
): string {
	const path = join(chatDir, filename);
	writeFileSync(path, JSON.stringify(session));
	return path;
}

// ── getCandidateSessions / countNewSessions ────────────────────────────────────

describe("VSCodeEpisodeReader.getCandidateSessions", () => {
	let tmpDir: string;
	let dataDir: string;
	let chatDir: string;

	beforeEach(() => {
		({ tmpDir, dataDir, chatDir } = setupDataDir());
	});

	afterEach(() => {
		rmSync(tmpDir, { recursive: true, force: true });
	});

	it("returns a session newer than the cursor", () => {
		writeSession(
			chatDir,
			"s1.json",
			makeSession({
				sessionId: "session-1",
				lastMessageDate: BASE + 5000,
				requests: [
					{ messageText: "hello", response: [{ value: "hi" }] },
					{ messageText: "bye", response: [{ value: "ok" }] },
				],
			}),
		);

		const reader = new VSCodeEpisodeReader(dataDir, noExclusion);
		const candidates = reader.getCandidateSessions(BASE);
		expect(candidates).toHaveLength(1);
		expect(candidates[0].id).toBe("session-1");
		expect(candidates[0].maxMessageTime).toBe(BASE + 5000);
		reader.close();
	});

	it("excludes sessions at or before the cursor", () => {
		writeSession(
			chatDir,
			"s1.json",
			makeSession({
				sessionId: "session-1",
				lastMessageDate: BASE,
				requests: [{ messageText: "old", response: [{ value: "reply" }] }],
			}),
		);

		const reader = new VSCodeEpisodeReader(dataDir, noExclusion);
		// cursor is exactly at lastMessageDate — must be excluded (strictly greater than)
		expect(reader.getCandidateSessions(BASE)).toHaveLength(0);
		reader.close();
	});

	it("returns sessions ordered by lastMessageDate ASC", () => {
		writeSession(
			chatDir,
			"s1.json",
			makeSession({
				sessionId: "session-earlier",
				lastMessageDate: BASE + 2000,
				requests: [
					{ messageText: "a", response: [{ value: "b" }] },
					{ messageText: "c", response: [{ value: "d" }] },
				],
			}),
		);
		writeSession(
			chatDir,
			"s2.json",
			makeSession({
				sessionId: "session-later",
				lastMessageDate: BASE + 10_000,
				requests: [
					{ messageText: "e", response: [{ value: "f" }] },
					{ messageText: "g", response: [{ value: "h" }] },
				],
			}),
		);

		const reader = new VSCodeEpisodeReader(dataDir, noExclusion);
		const candidates = reader.getCandidateSessions(BASE - 1);
		expect(candidates).toHaveLength(2);
		expect(candidates[0].id).toBe("session-earlier");
		expect(candidates[1].id).toBe("session-later");
		reader.close();
	});

	it("respects the limit parameter", () => {
		for (let i = 1; i <= 3; i++) {
			writeSession(
				chatDir,
				`s${i}.json`,
				makeSession({
					sessionId: `session-${i}`,
					lastMessageDate: BASE + i * 1000,
					requests: [
						{ messageText: "hi", response: [{ value: "hey" }] },
						{ messageText: "bye", response: [{ value: "ok" }] },
					],
				}),
			);
		}

		const reader = new VSCodeEpisodeReader(dataDir, noExclusion);
		const candidates = reader.getCandidateSessions(BASE - 1, 2);
		expect(candidates).toHaveLength(2);
		reader.close();
	});
});

describe("VSCodeEpisodeReader.countNewSessions", () => {
	let tmpDir: string;
	let dataDir: string;
	let chatDir: string;

	beforeEach(() => {
		({ tmpDir, dataDir, chatDir } = setupDataDir());
	});

	afterEach(() => {
		rmSync(tmpDir, { recursive: true, force: true });
	});

	it("returns the correct count", () => {
		writeSession(
			chatDir,
			"s1.json",
			makeSession({
				sessionId: "session-1",
				lastMessageDate: BASE + 5000,
				requests: [{ messageText: "hello", response: [{ value: "hi" }] }],
			}),
		);

		const reader = new VSCodeEpisodeReader(dataDir, noExclusion);
		expect(reader.countNewSessions(BASE)).toBe(1);
		// lastMessageDate (BASE+5000) is not strictly greater than BASE+5000 — excluded
		expect(reader.countNewSessions(BASE + 5000)).toBe(0);
		reader.close();
	});
});

// ── getNewEpisodes — basic extraction ─────────────────────────────────────────

describe("VSCodeEpisodeReader.getNewEpisodes — basic extraction", () => {
	let tmpDir: string;
	let dataDir: string;
	let wsDir: string;
	let chatDir: string;

	beforeEach(() => {
		({ tmpDir, dataDir, wsDir, chatDir } = setupDataDir());
	});

	afterEach(() => {
		rmSync(tmpDir, { recursive: true, force: true });
	});

	it("produces one episode with correct user and assistant content", () => {
		writeSession(
			chatDir,
			"s1.json",
			makeSession({
				sessionId: "session-1",
				customTitle: "My Test Chat",
				requests: [
					{
						messageText: "What is 2+2?",
						response: [{ value: "It is 4." }],
					},
					{
						messageText: "And 3+3?",
						response: [{ value: "It is 6." }],
					},
				],
			}),
		);

		const reader = new VSCodeEpisodeReader(dataDir, noExclusion);
		const candidates = reader.getCandidateSessions(0);
		const episodes = reader.getNewEpisodes([candidates[0].id], new Map());

		expect(episodes).toHaveLength(1);
		expect(episodes[0].sessionId).toBe("session-1");
		expect(episodes[0].sessionTitle).toBe("My Test Chat");
		expect(episodes[0].contentType).toBe("messages");
		expect(episodes[0].content).toContain("What is 2+2");
		expect(episodes[0].content).toContain("It is 4");
		expect(episodes[0].content).toContain("And 3+3");
		expect(episodes[0].content).toContain("It is 6");
		reader.close();
	});

	it("falls back to sessionId-based title when customTitle is absent", () => {
		writeSession(
			chatDir,
			"s1.json",
			makeSession({
				sessionId: "abcd1234-5678-0000-0000-000000000000",
				requests: [
					{ messageText: "hi", response: [{ value: "hey" }] },
					{ messageText: "bye", response: [{ value: "ok" }] },
				],
			}),
		);

		const reader = new VSCodeEpisodeReader(dataDir, noExclusion);
		const candidates = reader.getCandidateSessions(0);
		const episodes = reader.getNewEpisodes([candidates[0].id], new Map());
		expect(episodes[0].sessionTitle).toContain("abcd1234");
		reader.close();
	});

	it("derives projectName from workspace.json folder URI", () => {
		writeWorkspaceJson(wsDir, "/Users/alice/my-project");
		writeSession(
			chatDir,
			"s1.json",
			makeSession({
				sessionId: "session-1",
				requests: [
					{ messageText: "hi", response: [{ value: "hey" }] },
					{ messageText: "bye", response: [{ value: "ok" }] },
				],
			}),
		);

		const reader = new VSCodeEpisodeReader(dataDir, noExclusion);
		const candidates = reader.getCandidateSessions(0);
		const episodes = reader.getNewEpisodes([candidates[0].id], new Map());
		expect(episodes[0].projectName).toBe("my-project");
		expect(episodes[0].directory).toBe("/Users/alice/my-project");
		reader.close();
	});

	it("sets startMessageId to requestId and endMessageId to requestId-response", () => {
		// extractMessages produces messageIds as:
		//   user turn:      requestId
		//   assistant turn: `${requestId}-response`
		// The last chunk's endMessageId is therefore the last assistant messageId.
		writeSession(
			chatDir,
			"s1.json",
			makeSession({
				sessionId: "session-1",
				requests: [
					{
						requestId: "req-aaa",
						messageText: "first",
						response: [{ value: "reply1" }],
					},
					{
						requestId: "req-bbb",
						messageText: "second",
						response: [{ value: "reply2" }],
					},
				],
			}),
		);

		const reader = new VSCodeEpisodeReader(dataDir, noExclusion);
		const candidates = reader.getCandidateSessions(0);
		const episodes = reader.getNewEpisodes([candidates[0].id], new Map());
		expect(episodes[0].startMessageId).toBe("req-aaa");
		expect(episodes[0].endMessageId).toBe("req-bbb-response");
		reader.close();
	});
});

// ── getNewEpisodes — response part kind filtering ─────────────────────────────

describe("VSCodeEpisodeReader.getNewEpisodes — response part kind filtering", () => {
	let tmpDir: string;
	let dataDir: string;
	let chatDir: string;

	beforeEach(() => {
		({ tmpDir, dataDir, chatDir } = setupDataDir());
	});

	afterEach(() => {
		rmSync(tmpDir, { recursive: true, force: true });
	});

	it("includes parts with no kind (plain text)", () => {
		writeSession(
			chatDir,
			"s1.json",
			makeSession({
				sessionId: "session-1",
				requests: [
					{
						messageText: "summarise",
						response: [{ value: "Here is the summary." }],
					},
					{ messageText: "thanks", response: [{ value: "welcome" }] },
				],
			}),
		);

		const reader = new VSCodeEpisodeReader(dataDir, noExclusion);
		const candidates = reader.getCandidateSessions(0);
		const episodes = reader.getNewEpisodes([candidates[0].id], new Map());
		expect(episodes[0].content).toContain("Here is the summary");
		reader.close();
	});

	it("includes parts with kind=markdownContent", () => {
		writeSession(
			chatDir,
			"s1.json",
			makeSession({
				sessionId: "session-1",
				requests: [
					{
						messageText: "explain",
						response: [
							{ kind: "markdownContent", value: "Markdown explanation." },
						],
					},
					{ messageText: "ok", response: [{ value: "done" }] },
				],
			}),
		);

		const reader = new VSCodeEpisodeReader(dataDir, noExclusion);
		const candidates = reader.getCandidateSessions(0);
		const episodes = reader.getNewEpisodes([candidates[0].id], new Map());
		expect(episodes[0].content).toContain("Markdown explanation");
		reader.close();
	});

	it("includes parts with kind=markdownVuln", () => {
		writeSession(
			chatDir,
			"s1.json",
			makeSession({
				sessionId: "session-1",
				requests: [
					{
						messageText: "check security",
						response: [{ kind: "markdownVuln", value: "Vulnerability found." }],
					},
					{ messageText: "ok", response: [{ value: "noted" }] },
				],
			}),
		);

		const reader = new VSCodeEpisodeReader(dataDir, noExclusion);
		const candidates = reader.getCandidateSessions(0);
		const episodes = reader.getNewEpisodes([candidates[0].id], new Map());
		expect(episodes[0].content).toContain("Vulnerability found");
		reader.close();
	});

	it("skips metadata parts (toolInvocationSerialized, codeblockUri, textEditGroup, inlineReference, undoStop)", () => {
		writeSession(
			chatDir,
			"s1.json",
			makeSession({
				sessionId: "session-1",
				requests: [
					{
						messageText: "run tool",
						response: [
							{
								kind: "toolInvocationSerialized",
								value: '{"tool":"bash","input":"ls"}',
							},
							{ kind: "codeblockUri", value: "/some/file.ts" },
							{ kind: "textEditGroup", value: "edit data" },
							{ kind: "inlineReference", value: "ref data" },
							{ kind: "undoStop", value: "" },
							{ value: "Tool completed successfully." }, // no kind — should be included
						],
					},
					{ messageText: "done", response: [{ value: "all good" }] },
				],
			}),
		);

		const reader = new VSCodeEpisodeReader(dataDir, noExclusion);
		const candidates = reader.getCandidateSessions(0);
		const episodes = reader.getNewEpisodes([candidates[0].id], new Map());
		expect(episodes[0].content).toContain("Tool completed successfully");
		// All metadata part values must be absent
		expect(episodes[0].content).not.toContain("toolInvocationSerialized");
		expect(episodes[0].content).not.toContain("/some/file.ts");
		expect(episodes[0].content).not.toContain("edit data");
		expect(episodes[0].content).not.toContain("ref data");
		reader.close();
	});
});

// ── getNewEpisodes — session-level skip conditions ────────────────────────────

describe("VSCodeEpisodeReader.getNewEpisodes — session skip conditions", () => {
	let tmpDir: string;
	let dataDir: string;
	let chatDir: string;

	beforeEach(() => {
		({ tmpDir, dataDir, chatDir } = setupDataDir());
	});

	afterEach(() => {
		rmSync(tmpDir, { recursive: true, force: true });
	});

	it("skips sessions with isEmpty=true", () => {
		writeSession(
			chatDir,
			"s1.json",
			makeSession({
				sessionId: "session-1",
				isEmpty: true,
				requests: [{ messageText: "hello", response: [{ value: "hi" }] }],
			}),
		);

		const reader = new VSCodeEpisodeReader(dataDir, noExclusion);
		expect(reader.getCandidateSessions(0)).toHaveLength(0);
		reader.close();
	});

	it("skips sessions with missing sessionId", () => {
		writeSession(chatDir, "s1.json", {
			creationDate: BASE,
			lastMessageDate: BASE + 5000,
			requests: [
				{
					requestId: "req-1",
					message: { text: "hello" },
					response: [{ value: "hi" }],
				},
			],
		});

		const reader = new VSCodeEpisodeReader(dataDir, noExclusion);
		expect(reader.getCandidateSessions(0)).toHaveLength(0);
		reader.close();
	});

	it("skips sessions with lastMessageDate=0", () => {
		writeSession(chatDir, "s1.json", {
			sessionId: "session-1",
			creationDate: 0,
			lastMessageDate: 0,
			requests: [{ requestId: "r1", message: { text: "hi" }, response: [] }],
		});

		const reader = new VSCodeEpisodeReader(dataDir, noExclusion);
		expect(reader.getCandidateSessions(0)).toHaveLength(0);
		reader.close();
	});

	it("skips sessions where all requests have empty message text", () => {
		writeSession(
			chatDir,
			"s1.json",
			makeSession({
				sessionId: "session-1",
				requests: [
					{
						messageText: "",
						response: [{ value: "response with no user text" }],
					},
				],
			}),
		);

		const reader = new VSCodeEpisodeReader(dataDir, noExclusion);
		expect(reader.getCandidateSessions(0)).toHaveLength(0);
		reader.close();
	});

	it("skips malformed JSON session files gracefully", () => {
		writeFileSync(join(chatDir, "bad.json"), "{not valid json");
		// Also write one valid session so we can verify the reader still works
		writeSession(
			chatDir,
			"good.json",
			makeSession({
				sessionId: "session-good",
				requests: [
					{ messageText: "hello", response: [{ value: "hi" }] },
					{ messageText: "bye", response: [{ value: "ok" }] },
				],
			}),
		);

		const reader = new VSCodeEpisodeReader(dataDir, noExclusion);
		const candidates = reader.getCandidateSessions(0);
		expect(candidates).toHaveLength(1);
		expect(candidates[0].id).toBe("session-good");
		reader.close();
	});

	it("skips sessions with empty requests array", () => {
		writeSession(chatDir, "s1.json", {
			sessionId: "session-1",
			creationDate: BASE,
			lastMessageDate: BASE + 5000,
			requests: [],
		});

		const reader = new VSCodeEpisodeReader(dataDir, noExclusion);
		expect(reader.getCandidateSessions(0)).toHaveLength(0);
		reader.close();
	});
});

// ── getNewEpisodes — minSessionMessages filter ────────────────────────────────

describe("VSCodeEpisodeReader.getNewEpisodes — minSessionMessages filter", () => {
	let tmpDir: string;
	let dataDir: string;
	let chatDir: string;

	beforeEach(() => {
		({ tmpDir, dataDir, chatDir } = setupDataDir());
	});

	afterEach(() => {
		rmSync(tmpDir, { recursive: true, force: true });
	});

	it("skips sessions that produce fewer messages than minSessionMessages", () => {
		// 1 request → 2 messages (1 user + 1 assistant), always below any threshold >= 3.
		// config.consolidation.minSessionMessages is frozen at process startup
		// (reflects CONSOLIDATION_MIN_MESSAGES env var, default 4 in config.ts).
		// Fail loudly if it's ever set below 3 — the 2-message session we construct
		// wouldn't reliably be "below threshold" in that case.
		const threshold = config.consolidation.minSessionMessages;
		expect(threshold).toBeGreaterThanOrEqual(3);
		const requestCount = 1;
		const requests = Array.from({ length: requestCount }, (_, i) => ({
			messageText: `msg ${i}`,
			response: [{ value: `reply ${i}` }],
		}));

		writeSession(
			chatDir,
			"s1.json",
			makeSession({ sessionId: "session-short", requests }),
		);

		const reader = new VSCodeEpisodeReader(dataDir, noExclusion);
		const candidates = reader.getCandidateSessions(0);
		const episodes = reader.getNewEpisodes([candidates[0].id], new Map());
		expect(episodes).toHaveLength(0);
		reader.close();
	});
});

// ── getNewEpisodes — processedRanges exclusion ────────────────────────────────

describe("VSCodeEpisodeReader.getNewEpisodes — processedRanges exclusion", () => {
	let tmpDir: string;
	let dataDir: string;
	let chatDir: string;

	beforeEach(() => {
		({ tmpDir, dataDir, chatDir } = setupDataDir());
	});

	afterEach(() => {
		rmSync(tmpDir, { recursive: true, force: true });
	});

	it("skips episodes whose (startMessageId, endMessageId) are already processed", () => {
		writeSession(
			chatDir,
			"s1.json",
			makeSession({
				sessionId: "session-1",
				requests: [
					{
						requestId: "r1",
						messageText: "start",
						response: [{ value: "reply1" }],
					},
					{
						requestId: "r2",
						messageText: "continue",
						response: [{ value: "reply2" }],
					},
				],
			}),
		);

		const reader = new VSCodeEpisodeReader(dataDir, noExclusion);
		const candidates = reader.getCandidateSessions(0);

		// First call: get the episode range
		const episodes = reader.getNewEpisodes([candidates[0].id], new Map());
		expect(episodes).toHaveLength(1);

		// Second call: mark that range as processed
		const processedRanges = new Map([
			[
				"session-1",
				[
					{
						startMessageId: episodes[0].startMessageId,
						endMessageId: episodes[0].endMessageId,
					},
				],
			],
		]);
		const episodes2 = reader.getNewEpisodes(
			[candidates[0].id],
			processedRanges,
		);
		expect(episodes2).toHaveLength(0);
		reader.close();
	});
});

// ── Edge cases ────────────────────────────────────────────────────────────────

describe("VSCodeEpisodeReader — edge cases", () => {
	let tmpDir: string;
	let dataDir: string;
	let chatDir: string;

	beforeEach(() => {
		({ tmpDir, dataDir, chatDir } = setupDataDir());
	});

	afterEach(() => {
		rmSync(tmpDir, { recursive: true, force: true });
	});

	it("returns no sessions when workspaceStorage directory does not exist", () => {
		// dataDir exists but has no User/workspaceStorage
		const emptyDataDir = mkdtempSync(join(tmpdir(), "ks-vscode-empty-"));
		try {
			const reader = new VSCodeEpisodeReader(emptyDataDir, noExclusion);
			expect(reader.getCandidateSessions(0)).toHaveLength(0);
			expect(reader.countNewSessions(0)).toBe(0);
			reader.close();
		} finally {
			rmSync(emptyDataDir, { recursive: true, force: true });
		}
	});

	it("handles workspace directory with no chatSessions subdirectory", () => {
		// wsDir exists but no chatSessions/ inside it
		rmSync(chatDir, { recursive: true, force: true });

		const reader = new VSCodeEpisodeReader(dataDir, noExclusion);
		expect(reader.getCandidateSessions(0)).toHaveLength(0);
		reader.close();
	});

	it("sessions across multiple workspace directories are all discovered", () => {
		// Create a second workspace directory with distinct lastMessageDate
		// to avoid non-deterministic ordering on equal timestamps.
		const wsDir2 = join(dataDir, "User", "workspaceStorage", "def456hash");
		const chatDir2 = join(wsDir2, "chatSessions");
		mkdirSync(chatDir2, { recursive: true });

		writeSession(
			chatDir,
			"s1.json",
			makeSession({
				sessionId: "session-ws1",
				lastMessageDate: BASE + 1000,
				requests: [
					{ messageText: "from ws1", response: [{ value: "reply1" }] },
					{ messageText: "more ws1", response: [{ value: "reply2" }] },
				],
			}),
		);
		writeSession(
			chatDir2,
			"s2.json",
			makeSession({
				sessionId: "session-ws2",
				lastMessageDate: BASE + 2000,
				requests: [
					{ messageText: "from ws2", response: [{ value: "reply3" }] },
					{ messageText: "more ws2", response: [{ value: "reply4" }] },
				],
			}),
		);

		const reader = new VSCodeEpisodeReader(dataDir, noExclusion);
		const candidates = reader.getCandidateSessions(0);
		expect(candidates).toHaveLength(2);
		const ids = candidates.map((c) => c.id);
		expect(ids).toContain("session-ws1");
		expect(ids).toContain("session-ws2");
		reader.close();
	});
});

// ── resolveWorkspaceFolder ────────────────────────────────────────────────────

describe("resolveWorkspaceFolder", () => {
	it("resolves a local file:// URI", () => {
		expect(resolveWorkspaceFolder("file:///Users/x/Documents/project")).toBe(
			"/Users/x/Documents/project",
		);
	});

	it("decodes percent-encoded characters in file:// URIs", () => {
		expect(
			resolveWorkspaceFolder("file:///Users/dennis%20paul/Documents/project"),
		).toBe("/Users/dennis paul/Documents/project");
	});

	it("resolves an SSH Remote vscode-remote:// URI to the remote pathname", () => {
		expect(
			resolveWorkspaceFolder(
				"vscode-remote://ssh-remote%2B192.168.0.6/home/dpaul/openclaw",
			),
		).toBe("/home/dpaul/openclaw");
	});

	it("resolves a Dev Container URI to the host machine's project path", () => {
		// Encode {"hostPath":"/Users/x/Documents/iu-dwh"} as hex
		const payload = Buffer.from(
			JSON.stringify({ hostPath: "/Users/x/Documents/iu-dwh" }),
		).toString("hex");
		const uri = `vscode-remote://dev-container%2B${encodeURIComponent(payload)}/opt/app`;
		expect(resolveWorkspaceFolder(uri)).toBe("/Users/x/Documents/iu-dwh");
	});

	it("returns empty string for a Dev Container URI when hex decoding fails", () => {
		// Malformed hex payload — should return "" not the container-internal path
		const uri = "vscode-remote://dev-container%2Bnotvalidhex/opt/app";
		expect(resolveWorkspaceFolder(uri)).toBe("");
	});

	it("returns empty string for a Dev Container URI when JSON has no hostPath", () => {
		const payload = Buffer.from(JSON.stringify({ other: "field" })).toString(
			"hex",
		);
		const uri = `vscode-remote://dev-container%2B${encodeURIComponent(payload)}/opt/app`;
		expect(resolveWorkspaceFolder(uri)).toBe("");
	});

	it("returns empty string for an unknown scheme", () => {
		expect(resolveWorkspaceFolder("customscheme://some/path")).toBe("");
	});

	it("returns empty string for a vscode-remote:// URI that fails URL parsing", () => {
		expect(resolveWorkspaceFolder("vscode-remote://")).toBe("");
	});
});

// ── resolveVSCodeDataDir — env var branch ─────────────────────────────────────

describe("resolveVSCodeDataDir", () => {
	it("returns null when VSCODE_DATA_DIR points to a non-existent directory", () => {
		const original = process.env.VSCODE_DATA_DIR;
		process.env.VSCODE_DATA_DIR = "/nonexistent/vscode/data";
		try {
			expect(resolveVSCodeDataDir()).toBeNull();
		} finally {
			if (original === undefined) {
				Reflect.deleteProperty(process.env, "VSCODE_DATA_DIR");
			} else {
				process.env.VSCODE_DATA_DIR = original;
			}
		}
	});

	it("returns the path when VSCODE_DATA_DIR points to a valid VSCode data directory", () => {
		// resolveVSCodeDataDir checks for User/workspaceStorage inside the given path
		const dir = mkdtempSync(join(tmpdir(), "ks-vscode-dir-"));
		mkdirSync(join(dir, "User", "workspaceStorage"), { recursive: true });
		const original = process.env.VSCODE_DATA_DIR;
		process.env.VSCODE_DATA_DIR = dir;
		try {
			expect(resolveVSCodeDataDir()).toBe(dir);
		} finally {
			if (original === undefined) {
				Reflect.deleteProperty(process.env, "VSCODE_DATA_DIR");
			} else {
				process.env.VSCODE_DATA_DIR = original;
			}
			rmSync(dir, { recursive: true, force: true });
		}
	});
});

// ── Injected knowledge guard ──────────────────────────────────────────────────

describe("VSCodeEpisodeReader — injected knowledge guard", () => {
	let tmpDir: string;
	let dataDir: string;
	let chatDir: string;

	beforeEach(() => {
		({ tmpDir, dataDir, chatDir } = setupDataDir());
	});

	afterEach(() => {
		rmSync(tmpDir, { recursive: true, force: true });
	});

	const INJECTED_BLOCK = [
		"<addrl-activated-knowledge>",
		"## Recalled Knowledge (from prior sessions)",
		"- [fact] Deploys go out on Thursdays",
		"</addrl-activated-knowledge>",
	].join("\n");

	function extractRequests(
		requests: Array<{
			messageText?: string;
			response?: Array<{ value: string }>;
		}>,
	) {
		writeSession(
			chatDir,
			"s1.json",
			makeSession({ sessionId: "session-1", requests }),
		);
		const reader = new VSCodeEpisodeReader(dataDir, noExclusion);
		const candidates = reader.getCandidateSessions(0);
		const episodes = reader.getNewEpisodes([candidates[0].id], new Map());
		reader.close();
		return episodes;
	}

	/** Three requests: the first carries the given user and reply text, the rest are plain. */
	function extractWithFirst(first: { userText?: string; replyText?: string }) {
		return extractRequests([
			{
				messageText: first.userText ?? "question zero",
				response: [{ value: first.replyText ?? "reply zero" }],
			},
			{ messageText: "question one", response: [{ value: "answer one" }] },
			{ messageText: "question two", response: [{ value: "answer two" }] },
		]);
	}

	it("drops a user request that carries the injected block", () => {
		const episodes = extractWithFirst({
			userText: `Context follows.\n${INJECTED_BLOCK}`,
		});
		expect(episodes).toHaveLength(1);
		expect(episodes[0].content).not.toContain("addrl-activated-knowledge");
		expect(episodes[0].content).not.toContain("Deploys go out on Thursdays");
		expect(episodes[0].content).toContain("question one");
	});

	it("drops an assistant response that quotes the injected tag", () => {
		const episodes = extractWithFirst({
			replyText:
				"The block opens with <addrl-activated-knowledge> and closes with </addrl-activated-knowledge>.",
		});
		expect(episodes).toHaveLength(1);
		expect(episodes[0].content).not.toContain("addrl-activated-knowledge");
		expect(episodes[0].content).toContain("question one");
	});

	it("removes an injected block past 60K characters and keeps the text before it", () => {
		const episodes = extractWithFirst({
			userText: `${"x".repeat(60_000)}\n${INJECTED_BLOCK}`,
		});
		expect(episodes).toHaveLength(1);
		expect(episodes[0].content).not.toContain("addrl-activated-knowledge");
		expect(episodes[0].content).not.toContain("Deploys go out on Thursdays");
		expect(episodes[0].content).toContain("xxxx");
		expect(episodes[0].content).toContain("question one");
	});

	it("removes an injected block past 60K characters and keeps the text before it", () => {
		const episodes = extractWithFirst({
			replyText: `${"x".repeat(60_000)}\n${INJECTED_BLOCK}`,
		});
		expect(episodes).toHaveLength(1);
		expect(episodes[0].content).not.toContain("addrl-activated-knowledge");
		expect(episodes[0].content).not.toContain("Deploys go out on Thursdays");
		expect(episodes[0].content).toContain("xxxx");
		expect(episodes[0].content).toContain("question one");
	});

	it("keeps ordinary requests unchanged", () => {
		const episodes = extractWithFirst({});
		expect(episodes).toHaveLength(1);
		expect(episodes[0].content).toContain("user: question zero");
		expect(episodes[0].content).toContain("assistant: reply zero");
	});
});

// ── ARC-07: growth, hold-back, and poison pills ───────────────────────────────

type Req = {
	requestId: string;
	messageText: string;
	timestamp: number;
	response: Array<{ value: string }>;
};

/** Request `i` in the shape makeSession accepts; its text is unique and assertable. */
function req(i: number, timestamp: number = BASE + i * 1000): Req {
	return {
		requestId: `req-${i}`,
		messageText: `Q${i}tok`,
		timestamp,
		response: [{ value: `A${i}tok` }],
	};
}

/** Request `i` in the on-disk shape (`message.text`), for hand-written files. */
function rawReq(i: number) {
	return {
		requestId: `req-${i}`,
		timestamp: BASE + i * 1000,
		message: { text: `Q${i}tok` },
		response: [{ value: `A${i}tok` }],
	};
}

/** Indexes in [from, to). */
function indexes(from: number, to: number): number[] {
	return Array.from({ length: to - from }, (_, j) => from + j);
}

/** Fresh reader over `dataDir`; episodes for every candidate session. */
function episodesNow(
	dataDir: string,
	processed = new Map<string, ProcessedRange[]>(),
) {
	const reader = new VSCodeEpisodeReader(dataDir, noExclusion);
	try {
		const ids = reader.getCandidateSessions(0).map((c) => c.id);
		return reader.getNewEpisodes(ids, processed);
	} finally {
		reader.close();
	}
}

function rangesOf(
	episodes: Array<{ startMessageId: string; endMessageId: string }>,
): ProcessedRange[] {
	return episodes.map((e) => ({
		source: "vscode",
		startMessageId: e.startMessageId,
		endMessageId: e.endMessageId,
	}));
}

/** Number of occurrences of `needle` across the episodes' content. */
function occurrences(
	episodes: Array<{ content: string }>,
	needle: string,
): number {
	return episodes.reduce((n, e) => n + (e.content.split(needle).length - 1), 0);
}

describe("VSCodeEpisodeReader — growth re-emits only the new tail", () => {
	let tmpDir: string;
	let dataDir: string;
	let chatDir: string;

	beforeEach(() => {
		({ tmpDir, dataDir, chatDir } = setupDataDir());
	});

	afterEach(() => {
		rmSync(tmpDir, { recursive: true, force: true });
	});

	it("emits exactly the new messages once, then nothing", () => {
		const min = config.consolidation.minSessionMessages;
		const n = Math.ceil(min / 2); // two messages per request
		const k = Math.ceil(min / 2);
		writeSession(
			chatDir,
			"s1.json",
			makeSession({
				sessionId: "session-grow",
				lastMessageDate: BASE + 10_000,
				requests: indexes(0, n).map((i) => req(i)),
			}),
		);
		const first = episodesNow(dataDir);
		expect(first).toHaveLength(1);
		expect(first[0].endMessageId).toBe(`req-${n - 1}-response`);

		writeSession(
			chatDir,
			"s1.json",
			makeSession({
				sessionId: "session-grow",
				lastMessageDate: BASE + 20_000,
				requests: indexes(0, n + k).map((i) => req(i)),
			}),
		);
		const second = episodesNow(
			dataDir,
			new Map([["session-grow", rangesOf(first)]]),
		);
		expect(second).toHaveLength(1);
		expect(second[0].startMessageId).toBe(`req-${n}`);
		expect(second[0].endMessageId).toBe(`req-${n + k - 1}-response`);
		for (const i of indexes(n, n + k)) {
			expect(occurrences(second, `Q${i}tok`)).toBe(1);
			expect(occurrences(second, `A${i}tok`)).toBe(1);
		}
		for (const i of indexes(0, n)) {
			expect(occurrences(second, `Q${i}tok`)).toBe(0);
		}

		const all = [...rangesOf(first), ...rangesOf(second)];
		expect(episodesNow(dataDir, new Map([["session-grow", all]]))).toHaveLength(
			0,
		);
	});

	it("holds back a tail below minSessionMessages while the session is active", () => {
		const min = config.consolidation.minSessionMessages;
		expect(min).toBeGreaterThan(2);
		const n = Math.ceil(min / 2);
		const now = Date.now();
		const processed = new Map([
			[
				"session-live",
				[
					{
						source: "vscode",
						startMessageId: "req-0",
						endMessageId: `req-${n - 1}-response`,
					},
				],
			],
		]);
		writeSession(
			chatDir,
			"s1.json",
			makeSession({
				sessionId: "session-live",
				lastMessageDate: now - 1000,
				requests: indexes(0, n + 1).map((i) => req(i, now - 1000)),
			}),
		);
		expect(episodesNow(dataDir, processed)).toHaveLength(0);
	});

	it("flushes the same tail once the session is idle", () => {
		const min = config.consolidation.minSessionMessages;
		const n = Math.ceil(min / 2);
		const processed = new Map([
			[
				"session-live",
				[
					{
						source: "vscode",
						startMessageId: "req-0",
						endMessageId: `req-${n - 1}-response`,
					},
				],
			],
		]);
		writeSession(
			chatDir,
			"s1.json",
			makeSession({
				sessionId: "session-live",
				lastMessageDate: BASE + 10_000,
				requests: indexes(0, n + 1).map((i) => req(i)),
			}),
		);
		const flushed = episodesNow(dataDir, processed);
		expect(flushed).toHaveLength(1);
		expect(flushed[0].startMessageId).toBe(`req-${n}`);
		expect(flushed[0].endMessageId).toBe(`req-${n}-response`);
	});
});

describe("VSCodeEpisodeReader — poison pills (ARC-07)", () => {
	let tmpDir: string;
	let dataDir: string;
	let chatDir: string;

	beforeEach(() => {
		({ tmpDir, dataDir, chatDir } = setupDataDir());
	});

	afterEach(() => {
		rmSync(tmpDir, { recursive: true, force: true });
	});

	it("skips null, non-object, and malformed session files without throwing", () => {
		writeFileSync(join(chatDir, "null.json"), "null");
		writeFileSync(join(chatDir, "array.json"), "[1,2]");
		writeFileSync(join(chatDir, "broken.json"), "{not valid json");
		writeFileSync(
			join(chatDir, "requests-object.json"),
			JSON.stringify({
				sessionId: "session-obj",
				creationDate: BASE,
				lastMessageDate: BASE + 10_000,
				requests: { 0: rawReq(0) },
			}),
		);
		writeFileSync(
			join(chatDir, "poison.json"),
			JSON.stringify({
				sessionId: "session-poison",
				creationDate: BASE,
				lastMessageDate: BASE + 10_000,
				requests: [
					null,
					7,
					{ requestId: "req-bad", message: { text: 42 }, response: [] },
					rawReq(0),
					rawReq(1),
				],
			}),
		);
		writeSession(
			chatDir,
			"good.json",
			makeSession({ sessionId: "session-good", requests: [req(0), req(1)] }),
		);

		takeSkipCount("vscode");
		const reader = new VSCodeEpisodeReader(dataDir, noExclusion);
		const ids = reader
			.getCandidateSessions(0)
			.map((c) => c.id)
			.sort();
		reader.close();
		expect(ids).toEqual(["session-good", "session-poison"]);

		const episodes = episodesNow(dataDir);
		expect(episodes.some((e) => e.sessionId === "session-good")).toBe(true);
		const poison = episodes.filter((e) => e.sessionId === "session-poison");
		expect(poison).toHaveLength(1);
		expect(occurrences(poison, "Q0tok")).toBe(1);
		expect(occurrences(poison, "Q1tok")).toBe(1);
		expect(takeSkipCount("vscode")).toBeGreaterThan(0);
	});

	it("skips an unreadable session file and still produces episodes for the others", () => {
		// A directory named *.json: readFileSync throws EISDIR.
		mkdirSync(join(chatDir, "unreadable.json"));
		writeSession(
			chatDir,
			"good.json",
			makeSession({ sessionId: "session-good", requests: [req(0), req(1)] }),
		);

		takeSkipCount("vscode");
		const episodes = episodesNow(dataDir);
		expect(episodes.map((e) => e.sessionId)).toEqual(["session-good"]);
		expect(takeSkipCount("vscode")).toBeGreaterThan(0);
	});
});

describe("resolveWorkspaceFolder — bare % (ARC-07)", () => {
	it("keeps a bare % in a file:// folder instead of throwing", () => {
		expect(() =>
			resolveWorkspaceFolder("file:///Users/x/100%/project"),
		).not.toThrow();
		expect(resolveWorkspaceFolder("file:///Users/x/100%/project")).toBe(
			"/Users/x/100%/project",
		);
	});
});

describe("VSCodeEpisodeReader — directory exclusion", () => {
	/** One chat session with four requests, so the workspace has readable content. */
	function writeChat(chatDir: string): void {
		writeSession(
			chatDir,
			"session-1.json",
			makeSession({
				requests: [0, 1, 2, 3].map((i) => ({
					messageText: `question ${i}`,
					response: [{ kind: "markdown", value: `answer ${i}` }],
				})),
			}),
		);
	}

	it("skips a single-folder workspace whose folder is excluded", () => {
		const { tmpDir, dataDir, wsDir, chatDir } = setupDataDir();
		try {
			writeWorkspaceJson(wsDir, join(tmpDir, "private"));
			writeChat(chatDir);
			const reader = new VSCodeEpisodeReader(
				dataDir,
				directoryExclusion([join(tmpDir, "private")]),
			);

			expect(reader.getCandidateSessions(0)).toEqual([]);
			reader.close();
		} finally {
			rmSync(tmpDir, { recursive: true, force: true });
		}
	});

	it("skips a multi-root workspace when any one of its folders is excluded", () => {
		const { tmpDir, dataDir, wsDir, chatDir } = setupDataDir();
		try {
			const workspaceFile = join(tmpDir, "team.code-workspace");
			// A .code-workspace file is JSONC: comments and trailing commas are allowed.
			writeFileSync(
				workspaceFile,
				`{
					// one shared folder and one private one
					"folders": [{ "path": "app" }, { "path": "private" },],
				}`,
			);
			writeFileSync(
				join(wsDir, "workspace.json"),
				JSON.stringify({ workspace: `file://${workspaceFile}` }),
			);
			writeChat(chatDir);
			const reader = new VSCodeEpisodeReader(
				dataDir,
				directoryExclusion([join(tmpDir, "private")]),
			);

			expect(reader.getCandidateSessions(0)).toEqual([]);
			reader.close();
		} finally {
			rmSync(tmpDir, { recursive: true, force: true });
		}
	});

	it("keeps a multi-root workspace whose folders all lie outside the excluded directory", () => {
		const { tmpDir, dataDir, wsDir, chatDir } = setupDataDir();
		try {
			const workspaceFile = join(tmpDir, "team.code-workspace");
			writeFileSync(
				workspaceFile,
				JSON.stringify({ folders: [{ path: "app" }, { path: "lib" }] }),
			);
			writeFileSync(
				join(wsDir, "workspace.json"),
				JSON.stringify({ workspace: `file://${workspaceFile}` }),
			);
			writeChat(chatDir);
			const reader = new VSCodeEpisodeReader(
				dataDir,
				directoryExclusion([join(tmpDir, "private")]),
			);

			expect(reader.getCandidateSessions(0)).toHaveLength(1);
			reader.close();
		} finally {
			rmSync(tmpDir, { recursive: true, force: true });
		}
	});

	it("fails closed when a multi-root workspace file cannot be read", () => {
		const { tmpDir, dataDir, wsDir, chatDir } = setupDataDir();
		try {
			writeFileSync(
				join(wsDir, "workspace.json"),
				JSON.stringify({
					workspace: `file://${join(tmpDir, "missing.code-workspace")}`,
				}),
			);
			writeChat(chatDir);
			const reader = new VSCodeEpisodeReader(dataDir, noExclusion);

			expect(reader.getCandidateSessions(0)).toEqual([]);
			reader.close();
		} finally {
			rmSync(tmpDir, { recursive: true, force: true });
		}
	});
});

describe("VSCodeEpisodeReader — unreadable workspace.json", () => {
	it("skips a workspace whose workspace.json is corrupt, and counts the skip", () => {
		const { tmpDir, dataDir, wsDir, chatDir } = setupDataDir();
		try {
			writeFileSync(join(wsDir, "workspace.json"), "{ not json");
			writeSession(
				chatDir,
				"session-1.json",
				makeSession({
					requests: [0, 1, 2, 3].map((i) => ({
						messageText: `question ${i}`,
						response: [{ kind: "markdown", value: `answer ${i}` }],
					})),
				}),
			);
			const reader = new VSCodeEpisodeReader(dataDir, noExclusion);

			takeSkipCount(reader.source);
			expect(reader.getCandidateSessions(0)).toEqual([]);
			expect(takeSkipCount(reader.source)).toBeGreaterThan(0);
			reader.close();
		} finally {
			rmSync(tmpDir, { recursive: true, force: true });
		}
	});
});
