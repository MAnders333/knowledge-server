/**
 * Tests for the episode uploader daemon.
 *
 * Tests cover:
 * - pending_episodes DB operations (insert, fetch, delete)
 * - daemon_cursor operations (get, update, local-only semantics)
 * - EpisodeUploader core logic (upload, cursor advance, dedup)
 * - PendingEpisodesReader (prepare, getCandidateSessions, getNewEpisodes, afterConsolidated)
 */
import { afterEach, beforeEach, describe, expect, it, mock } from "bun:test";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { PendingEpisodesReader } from "../src/consolidation/readers/pending";
import { EpisodeUploader } from "../src/daemon/uploader";
import { DaemonDB } from "../src/db/daemon/index";
import { PENDING_EPISODE_MAX_ATTEMPTS } from "../src/db/interface";
import { KnowledgeDB } from "../src/db/sqlite/index";
import { ServerStateDB } from "../src/db/state/index";
import { directoryExclusion, noExclusion } from "../src/excluded-directories";
import type { IEpisodeReader, PendingEpisode } from "../src/types";

// ── helpers ──────────────────────────────────────────────────────────────────

function makePendingEpisode(
	overrides: Partial<PendingEpisode> = {},
): PendingEpisode {
	const now = Date.now();
	return {
		id: "ep-test-1",
		userId: "alice",
		source: "opencode",
		sessionId: "session-abc",
		startMessageId: "msg-start",
		endMessageId: "msg-end",
		sessionTitle: "Test Session",
		projectName: "my-project",
		directory: "/home/alice/work/project",
		content: "User asked about TypeScript types.",
		contentType: "messages",
		timeCreated: now - 5000,
		maxMessageTime: now,
		approxTokens: 100,
		uploadedAt: now,
		...overrides,
	};
}

function makeMockReader(
	source: string,
	sessions: Array<{ id: string; maxMessageTime: number }>,
	episodes: import("../src/types").Episode[],
): IEpisodeReader {
	return {
		source,
		getCandidateSessions: () => sessions,
		countNewSessions: () => sessions.length,
		getNewEpisodes: () => episodes,
		close: () => {},
	};
}

// ── setup ─────────────────────────────────────────────────────────────────────

let tempDir: string;
let db: ServerStateDB;
let daemonDb: DaemonDB;

beforeEach(() => {
	tempDir = mkdtempSync(join(tmpdir(), "ks-daemon-test-"));
	db = new ServerStateDB(join(tempDir, "state.db"));
	daemonDb = new DaemonDB(join(tempDir, "daemon.db"));
});

afterEach(async () => {
	mock.restore();
	await db.close();
	daemonDb.close();
	rmSync(tempDir, { recursive: true, force: true });
});

// ── pending_episodes DB operations ────────────────────────────────────────────

describe("pending_episodes DB operations", () => {
	it("inserts and retrieves pending episodes", async () => {
		const ep = makePendingEpisode();
		await db.insertPendingEpisode(ep);

		const rows = await db.getPendingEpisodes(0);
		expect(rows).toHaveLength(1);
		expect(rows[0].id).toBe("ep-test-1");
		expect(rows[0].userId).toBe("alice");
		expect(rows[0].content).toBe("User asked about TypeScript types.");
	});

	it("returns all episodes regardless of source or userId", async () => {
		await db.insertPendingEpisode(
			makePendingEpisode({ id: "ep-1", source: "opencode", userId: "alice" }),
		);
		await db.insertPendingEpisode(
			makePendingEpisode({
				id: "ep-2",
				source: "claude-code",
				userId: "alice",
			}),
		);
		await db.insertPendingEpisode(
			makePendingEpisode({ id: "ep-3", source: "opencode", userId: "bob" }),
		);

		const all = await db.getPendingEpisodes(0);
		expect(all).toHaveLength(3);
	});

	it("filters by afterMaxMessageTime", async () => {
		const now = Date.now();
		await db.insertPendingEpisode(
			makePendingEpisode({
				id: "old",
				startMessageId: "msg-old",
				maxMessageTime: now - 10000,
			}),
		);
		await db.insertPendingEpisode(
			makePendingEpisode({
				id: "new",
				startMessageId: "msg-new",
				maxMessageTime: now,
			}),
		);

		const rows = await db.getPendingEpisodes(now - 5000);
		expect(rows).toHaveLength(1);
		expect(rows[0].id).toBe("new");
	});

	it("is idempotent — duplicate inserts are ignored", async () => {
		const ep = makePendingEpisode();
		await db.insertPendingEpisode(ep);
		await db.insertPendingEpisode(ep); // same id

		const rows = await db.getPendingEpisodes(0);
		expect(rows).toHaveLength(1);
	});

	it("deletes episodes by id", async () => {
		await db.insertPendingEpisode(
			makePendingEpisode({ id: "ep-1", startMessageId: "msg-ep-1" }),
		);
		await db.insertPendingEpisode(
			makePendingEpisode({ id: "ep-2", startMessageId: "msg-ep-2" }),
		);

		await db.deletePendingEpisodes(["ep-1"]);

		const rows = await db.getPendingEpisodes(0);
		expect(rows).toHaveLength(1);
		expect(rows[0].id).toBe("ep-2");
	});

	it("deletePendingEpisodes is a no-op on empty array", async () => {
		await db.insertPendingEpisode(makePendingEpisode());
		await db.deletePendingEpisodes([]);
		const rows = await db.getPendingEpisodes(0);
		expect(rows).toHaveLength(1);
	});
});

// ── daemon_cursor ─────────────────────────────────────────────────────────────

describe("daemon_cursor operations", () => {
	it("returns zero-state cursor for unknown source", async () => {
		const cursor = await daemonDb.getDaemonCursor("opencode");
		expect(cursor.source).toBe("opencode");
		expect(cursor.lastMessageTimeCreated).toBe(0);
		expect(cursor.lastUploadedAt).toBe(0);
	});

	it("updates and retrieves cursor", async () => {
		await daemonDb.updateDaemonCursor("opencode", {
			lastMessageTimeCreated: 12345,
			lastUploadedAt: 67890,
		});
		const cursor = await daemonDb.getDaemonCursor("opencode");
		expect(cursor.lastMessageTimeCreated).toBe(12345);
		expect(cursor.lastUploadedAt).toBe(67890);
	});

	it("cursors are independent per source", async () => {
		await daemonDb.updateDaemonCursor("opencode", {
			lastMessageTimeCreated: 1000,
		});
		await daemonDb.updateDaemonCursor("claude-code", {
			lastMessageTimeCreated: 9999,
		});

		const oc = await daemonDb.getDaemonCursor("opencode");
		const cc = await daemonDb.getDaemonCursor("claude-code");
		expect(oc.lastMessageTimeCreated).toBe(1000);
		expect(cc.lastMessageTimeCreated).toBe(9999);
	});
});

// ── EpisodeUploader ───────────────────────────────────────────────────────────

describe("EpisodeUploader.upload", () => {
	it("uploads episodes to pending_episodes and advances daemon cursor", async () => {
		const now = Date.now();
		const reader = makeMockReader(
			"opencode",
			[{ id: "session-1", maxMessageTime: now }],
			[
				{
					source: "opencode",
					sessionId: "session-1",
					startMessageId: "msg-a",
					endMessageId: "msg-b",
					sessionTitle: "Test",
					projectName: "project",
					directory: "/home/alice/work",
					timeCreated: now - 1000,
					maxMessageTime: now,
					content: "session content",
					contentType: "messages",
					approxTokens: 50,
				},
			],
		);

		const uploader = new EpisodeUploader([reader], db, daemonDb, "alice");
		const result = await uploader.upload();

		expect(result.episodesUploaded).toBe(1);
		expect(result.sessionsProcessed).toBe(1);

		const pending = await db.getPendingEpisodes(0);
		expect(pending).toHaveLength(1);
		expect(pending[0].sessionId).toBe("session-1");
		expect(pending[0].userId).toBe("alice");

		const cursor = await daemonDb.getDaemonCursor("opencode");
		expect(cursor.lastMessageTimeCreated).toBeGreaterThan(0);
	});

	it("getUploadedEpisodeRanges includes pending_episodes so daemon skips already-staged ranges", async () => {
		// Verifies that getUploadedEpisodeRanges (daemon path) returns ranges from pending_episodes,
		// not just consolidated_episode. This is the mechanism that replaced the old
		// pendingSet check in uploader.ts — readers use processedRanges for overlap
		// detection, so pending rows must appear there.
		const now = Date.now();
		await db.insertPendingEpisode(
			makePendingEpisode({
				id: "pre-existing",
				source: "opencode",
				userId: "alice",
				sessionId: "session-dedup",
				startMessageId: "msg-a",
				endMessageId: "msg-b",
				maxMessageTime: now,
			}),
		);

		const ranges = await db.getUploadedEpisodeRanges(["session-dedup"]);
		const sessionRanges = ranges.get("session-dedup");
		expect(sessionRanges).toBeDefined();
		expect(sessionRanges).toHaveLength(1);
		expect(sessionRanges?.[0].source).toBe("opencode");
		expect(sessionRanges?.[0].startMessageId).toBe("msg-a");
		expect(sessionRanges?.[0].endMessageId).toBe("msg-b");

		// Confirm it still returns consolidated_episode ranges too
		await db.recordEpisode(
			"opencode",
			"session-consolidated",
			"msg-x",
			"msg-y",
			"messages",
			1,
		);
		const ranges2 = await db.getUploadedEpisodeRanges(["session-consolidated"]);
		expect(ranges2.get("session-consolidated")).toHaveLength(1);
	});

	// ── Starvation fix tests (Dennis Paul, PR #68) ───────────────────────────

	it("cursorAdvanced is true when episodes are uploaded", async () => {
		const now = Date.now();
		const oldCursor = now - 50000;
		await daemonDb.updateDaemonCursor("opencode", {
			lastMessageTimeCreated: oldCursor,
		});

		const reader = makeMockReader(
			"opencode",
			[{ id: "s1", maxMessageTime: oldCursor + 1000 }],
			[
				{
					source: "opencode",
					sessionId: "s1",
					startMessageId: "msg-a",
					endMessageId: "msg-b",
					sessionTitle: "Test",
					projectName: "proj",
					directory: "/tmp",
					timeCreated: oldCursor,
					maxMessageTime: oldCursor + 1000,
					content: "content",
					contentType: "messages",
					approxTokens: 50,
				},
			],
		);

		const uploader = new EpisodeUploader([reader], db, daemonDb, "alice");
		const result = await uploader.upload();

		expect(result.episodesUploaded).toBe(1);
		expect(result.cursorAdvanced).toBe(true);
	});

	it("cursorAdvanced is false when no sessions exist", async () => {
		// No candidate sessions — cursor stays at 0, cursorAdvanced must be false.
		const reader = makeMockReader("opencode", [], []);
		const uploader = new EpisodeUploader([reader], db, daemonDb, "alice");
		const result = await uploader.upload();

		expect(result.episodesUploaded).toBe(0);
		expect(result.cursorAdvanced).toBe(false);
	});

	it("advances cursor past ineligible sessions when batch is full (starvation fix)", async () => {
		// Reproduces the starvation bug: when all candidate sessions produce no
		// episodes (e.g. below minSessionMessages), the old cursor logic never
		// advanced — re-fetching the same batch on every daemon cycle forever.
		// Fix: when all sessions are examined with no insert failures and
		// uploadedCount === 0, advance cursor past the entire batch.
		const now = Date.now();
		const oldCursor = now - 100000;
		await daemonDb.updateDaemonCursor("opencode", {
			lastMessageTimeCreated: oldCursor,
		});

		// 50 sessions that all produce 0 episodes (reader returns empty array).
		// 50 === config.consolidation.maxSessionsPerRun default, so hitBatchLimit=true.
		const sessions = Array.from({ length: 50 }, (_, i) => ({
			id: `empty-session-${i}`,
			maxMessageTime: oldCursor + 1000 * (i + 1),
		}));

		const reader = makeMockReader("opencode", sessions, []);
		const uploader = new EpisodeUploader([reader], db, daemonDb, "alice");
		const result = await uploader.upload();

		expect(result.episodesUploaded).toBe(0);
		expect(result.cursorAdvanced).toBe(true);

		const cursor = await daemonDb.getDaemonCursor("opencode");
		// With hitBatchLimit=true, cursor caps at lastSession.maxMessageTime - 1
		// to avoid skipping sessions that share the boundary timestamp.
		const expectedCursor = sessions[sessions.length - 1].maxMessageTime - 1;
		expect(cursor.lastMessageTimeCreated).toBe(expectedCursor);
	});

	it("advances cursor to lastSession.maxMessageTime when batch is not full and zero episodes", async () => {
		// When fewer sessions than the batch limit are returned, cursor advances
		// to lastSession.maxMessageTime (no -1 cap needed — no boundary risk).
		const now = Date.now();
		const oldCursor = now - 100000;
		await daemonDb.updateDaemonCursor("opencode", {
			lastMessageTimeCreated: oldCursor,
		});

		const sessions = [
			{ id: "s1", maxMessageTime: oldCursor + 1000 },
			{ id: "s2", maxMessageTime: oldCursor + 2000 },
			{ id: "s3", maxMessageTime: oldCursor + 3000 },
		];

		const reader = makeMockReader("opencode", sessions, []);
		const uploader = new EpisodeUploader([reader], db, daemonDb, "alice");
		const result = await uploader.upload();

		expect(result.episodesUploaded).toBe(0);
		expect(result.cursorAdvanced).toBe(true);

		const cursor = await daemonDb.getDaemonCursor("opencode");
		expect(cursor.lastMessageTimeCreated).toBe(
			sessions[sessions.length - 1].maxMessageTime,
		);
	});

	it("does not advance cursor when an insert failure occurs before any upload", async () => {
		// Case 3: insert failure on the first episode → cursor stays at old value
		// so the failed episode is retried on the next run.
		const now = Date.now();
		const oldCursor = now - 50000;
		await daemonDb.updateDaemonCursor("opencode", {
			lastMessageTimeCreated: oldCursor,
		});

		// Override insertPendingEpisode to always throw.
		const originalInsert = db.insertPendingEpisode.bind(db);
		db.insertPendingEpisode = async () => {
			throw new Error("DB insert failed");
		};

		const reader = makeMockReader(
			"opencode",
			[{ id: "s1", maxMessageTime: oldCursor + 1000 }],
			[
				{
					source: "opencode",
					sessionId: "s1",
					startMessageId: "msg-a",
					endMessageId: "msg-b",
					sessionTitle: "Test",
					projectName: "proj",
					directory: "/tmp",
					timeCreated: oldCursor,
					maxMessageTime: oldCursor + 1000,
					content: "content",
					contentType: "messages",
					approxTokens: 50,
				},
			],
		);

		const uploader = new EpisodeUploader([reader], db, daemonDb, "alice");
		const result = await uploader.upload();

		// Restore original method.
		db.insertPendingEpisode = originalInsert;

		expect(result.episodesUploaded).toBe(0);
		expect(result.cursorAdvanced).toBe(false);

		const cursor = await daemonDb.getDaemonCursor("opencode");
		expect(cursor.lastMessageTimeCreated).toBe(oldCursor);
	});

	it("skips a failed reader and continues with others", async () => {
		const now = Date.now();
		const failingReader: IEpisodeReader = {
			source: "opencode",
			getCandidateSessions: () => {
				throw new Error("DB read failed");
			},
			countNewSessions: () => 0,
			getNewEpisodes: () => [],
			close: () => {},
		};
		const workingReader = makeMockReader(
			"claude-code",
			[{ id: "session-cc-1", maxMessageTime: now }],
			[
				{
					source: "claude-code",
					sessionId: "session-cc-1",
					startMessageId: "msg-x",
					endMessageId: "msg-y",
					sessionTitle: "CC Session",
					projectName: "project",
					directory: "/home/alice",
					timeCreated: now - 1000,
					maxMessageTime: now,
					content: "claude content",
					contentType: "messages",
					approxTokens: 30,
				},
			],
		);

		const uploader = new EpisodeUploader(
			[failingReader, workingReader],
			db,
			daemonDb,
			"alice",
		);
		const result = await uploader.upload();

		// opencode failed but claude-code succeeded
		expect(result.episodesUploaded).toBe(1);
		const pending = await db.getPendingEpisodes(0);
		expect(pending).toHaveLength(1);
		expect(pending[0].source).toBe("claude-code");
	});
});

// ── PendingEpisodesReader ─────────────────────────────────────────────────────

describe("PendingEpisodesReader", () => {
	it("prepare loads candidates and getNewEpisodes returns episodes", async () => {
		const now = Date.now();
		await db.insertPendingEpisode(
			makePendingEpisode({
				id: "ep-r1",
				source: "opencode",
				userId: "alice",
				sessionId: "session-r1",
				maxMessageTime: now,
			}),
		);

		const reader = new PendingEpisodesReader(db, noExclusion);
		await reader.prepare(0);

		const candidates = reader.getCandidateSessions(0);
		expect(candidates).toHaveLength(1);
		expect(candidates[0].id).toBe("session-r1");

		const episodes = reader.getNewEpisodes(["session-r1"], new Map());
		expect(episodes).toHaveLength(1);
		expect(episodes[0].sessionId).toBe("session-r1");
		expect(episodes[0].source).toBe("opencode");
	});

	it("source name is 'pending'", () => {
		const reader = new PendingEpisodesReader(db, noExclusion);
		expect(reader.source).toBe("pending");
	});

	it("getNewEpisodes excludes already-processed ranges", async () => {
		const now = Date.now();
		await db.insertPendingEpisode(
			makePendingEpisode({
				id: "ep-proc",
				source: "opencode",
				userId: "alice",
				sessionId: "session-p1",
				startMessageId: "msg-start",
				endMessageId: "msg-end",
				maxMessageTime: now,
			}),
		);

		const reader = new PendingEpisodesReader(db, noExclusion);
		await reader.prepare(0);

		// Mark as already processed — must include source for the match
		const processedRanges = new Map([
			[
				"session-p1",
				[
					{
						source: "opencode",
						startMessageId: "msg-start",
						endMessageId: "msg-end",
					},
				],
			],
		]);

		const episodes = reader.getNewEpisodes(["session-p1"], processedRanges);
		expect(episodes).toHaveLength(0);
	});

	it("getNewEpisodes does NOT exclude ranges from a different source", async () => {
		const now = Date.now();
		await db.insertPendingEpisode(
			makePendingEpisode({
				id: "ep-src",
				source: "opencode",
				userId: "alice",
				sessionId: "session-s1",
				startMessageId: "msg-start",
				endMessageId: "msg-end",
				maxMessageTime: now,
			}),
		);

		const reader = new PendingEpisodesReader(db, noExclusion);
		await reader.prepare(0);

		// Processed range is for a different source — should not suppress opencode episode
		const processedRanges = new Map([
			[
				"session-s1",
				[
					{
						source: "claude-code",
						startMessageId: "msg-start",
						endMessageId: "msg-end",
					},
				],
			],
		]);

		const episodes = reader.getNewEpisodes(["session-s1"], processedRanges);
		expect(episodes).toHaveLength(1);
	});

	it("afterConsolidated deletes processed rows from pending_episodes", async () => {
		const now = Date.now();
		await db.insertPendingEpisode(
			makePendingEpisode({
				id: "ep-del-1",
				source: "opencode",
				userId: "alice",
				sessionId: "session-del-1",
				maxMessageTime: now,
			}),
		);
		await db.insertPendingEpisode(
			makePendingEpisode({
				id: "ep-del-2",
				source: "opencode",
				userId: "alice",
				sessionId: "session-del-2",
				maxMessageTime: now,
			}),
		);

		const reader = new PendingEpisodesReader(db, noExclusion);
		await reader.prepare(0);

		await reader.afterConsolidated({
			completed: [
				{
					source: "opencode",
					sessionId: "session-del-1",
					startMessageId: "msg-start",
					endMessageId: "msg-end",
				},
			],
			failed: [],
		});

		const remaining = await db.getPendingEpisodes(0);
		expect(remaining).toHaveLength(1);
		expect(remaining[0].id).toBe("ep-del-2");
	});

	it("countNewSessions returns 1 (conservative) before prepare() is called", () => {
		const reader = new PendingEpisodesReader(db, noExclusion);
		// prepare() not called — should signal "there may be pending episodes"
		expect(reader.countNewSessions(0)).toBe(1);
	});

	it("countNewSessions returns 0 after prepare() when table is empty", async () => {
		const reader = new PendingEpisodesReader(db, noExclusion);
		await reader.prepare(0); // table is empty
		// After prepare(), genuinely empty result must return 0, not 1
		expect(reader.countNewSessions(0)).toBe(0);
	});

	it("countNewSessions returns correct count after prepare() with episodes", async () => {
		const now = Date.now();
		await db.insertPendingEpisode(
			makePendingEpisode({
				id: "ep-cnt-1",
				source: "opencode",
				userId: "alice",
				sessionId: "s1",
				maxMessageTime: now,
			}),
		);
		await db.insertPendingEpisode(
			makePendingEpisode({
				id: "ep-cnt-2",
				source: "opencode",
				userId: "alice",
				sessionId: "s2",
				maxMessageTime: now + 1,
			}),
		);

		const reader = new PendingEpisodesReader(db, noExclusion);
		await reader.prepare(0);
		expect(reader.countNewSessions(0)).toBe(2);
		// Filtered by cursor
		expect(reader.countNewSessions(now)).toBe(1);
	});
});

describe("PendingEpisodesReader — directory exclusion", () => {
	it("deletes staged rows from an excluded directory and never consolidates them", async () => {
		const now = Date.now();
		await db.insertPendingEpisode(
			makePendingEpisode({
				id: "ep-private",
				sessionId: "s-private",
				directory: "/home/alice/private/1on1",
				maxMessageTime: now,
			}),
		);
		await db.insertPendingEpisode(
			makePendingEpisode({
				id: "ep-work",
				sessionId: "s-work",
				directory: "/home/alice/work/project",
				maxMessageTime: now + 1,
			}),
		);

		const reader = new PendingEpisodesReader(
			db,
			directoryExclusion(["/home/alice/private"]),
		);
		await reader.prepare(0);

		expect(reader.getCandidateSessions(0).map((s) => s.id)).toEqual(["s-work"]);
		const episodes = reader.getNewEpisodes(["s-private", "s-work"], new Map());
		expect(episodes.map((e) => e.sessionId)).toEqual(["s-work"]);
		// The excluded row is gone from the staging table, not merely skipped.
		expect((await db.getPendingEpisodes(0)).map((r) => r.id)).toEqual([
			"ep-work",
		]);
	});

	it("keeps a row whose directory only shares a name prefix with an excluded one", async () => {
		await db.insertPendingEpisode(
			makePendingEpisode({
				id: "ep-notes",
				sessionId: "s-notes",
				directory: "/home/alice/private-notes",
			}),
		);

		const reader = new PendingEpisodesReader(
			db,
			directoryExclusion(["/home/alice/private"]),
		);
		await reader.prepare(0);

		expect(reader.getCandidateSessions(0).map((s) => s.id)).toEqual([
			"s-notes",
		]);
	});
});

describe("PendingEpisodesReader — exclusion sweep", () => {
	const PRIVATE = "/home/alice/private";

	it("drops a dead-lettered staged row from an excluded directory", async () => {
		await db.insertPendingEpisode(
			makePendingEpisode({
				id: "ep-dead",
				sessionId: "s-dead",
				directory: `${PRIVATE}/1on1`,
			}),
		);
		for (let i = 0; i < PENDING_EPISODE_MAX_ATTEMPTS; i++) {
			await db.recordPendingEpisodeFailures(["ep-dead"], "boom");
		}
		// Dead-lettered rows are hidden from the paged read, so only the sweep can remove them.
		expect(await db.countDeadLetteredEpisodes()).toBe(1);

		const reader = new PendingEpisodesReader(db, directoryExclusion([PRIVATE]));
		await reader.prepare(0);

		expect(await db.countDeadLetteredEpisodes()).toBe(0);
		expect(await db.stagedDirectories()).toEqual([]);
	});

	it("drops excluded rows that sit beyond a full first page of healthy rows", async () => {
		const now = Date.now();
		// More healthy rows than one page (2000), so the excluded rows are past the first page.
		for (let i = 0; i < 2000; i++) {
			await db.insertPendingEpisode(
				makePendingEpisode({
					id: `ep-work-${i}`,
					sessionId: `s-work-${i}`,
					startMessageId: `m${i}`,
					endMessageId: `m${i}`,
					directory: "/home/alice/work/project",
					maxMessageTime: now + i,
				}),
			);
		}
		for (let i = 0; i < 3; i++) {
			await db.insertPendingEpisode(
				makePendingEpisode({
					id: `ep-private-${i}`,
					sessionId: `s-private-${i}`,
					startMessageId: `p${i}`,
					endMessageId: `p${i}`,
					directory: `${PRIVATE}/1on1`,
					maxMessageTime: now + 5000 + i,
				}),
			);
		}

		const reader = new PendingEpisodesReader(db, directoryExclusion([PRIVATE]));
		await reader.prepare(0);

		const candidates = reader.getCandidateSessions(0, 5000);
		expect(candidates).toHaveLength(2000);
		expect(candidates.some((c) => c.id.startsWith("s-private"))).toBe(false);
		expect(await db.getPendingEpisodes(0, 5000)).toHaveLength(2000);
	});
});
