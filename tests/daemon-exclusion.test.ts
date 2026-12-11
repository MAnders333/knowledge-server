/**
 * `exclude` wiring in the daemon binary. The daemon reads config.jsonc itself and
 * passes the matcher to every reader: a session from an excluded directory must
 * never reach the staging table, while a session from an allowed one does.
 *
 * The daemon runs as a real process against a temp HOME, with only the Claude Code
 * source enabled.
 */
import { Database } from "bun:sqlite";
import { describe, expect, it } from "bun:test";
import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";

const ENTRY = new URL("../src/daemon/index.ts", import.meta.url).pathname;

/** Four Claude Code message records (enough for minSessionMessages) in one session. */
function claudeSession(
	sessionId: string,
	cwd: string,
	startMs: number,
): string {
	const lines = [0, 1, 2, 3].map((i) => {
		const role = i % 2 === 0 ? "user" : "assistant";
		return JSON.stringify({
			type: role,
			uuid: `${sessionId}-m${i}`,
			parentUuid: null,
			timestamp: new Date(startMs + i * 1000).toISOString(),
			sessionId,
			cwd,
			slug: `slug-${sessionId.slice(0, 4)}`,
			message: { role, content: `message ${i}` },
		});
	});
	return `${lines.join("\n")}\n`;
}

describe("knowledge-daemon — config exclude", () => {
	it("never stages a Claude Code session from an excluded directory", async () => {
		const home = mkdtempSync(join(tmpdir(), "ks-daemon-exclude-"));
		try {
			const privateDir = join(home, "private", "1on1");
			const workDir = join(home, "work", "project");
			const projects = join(home, ".claude", "projects");
			const startMs = Date.now() - 60_000;

			const privateProject = join(projects, "-private-1on1");
			const workProject = join(projects, "-work-project");
			mkdirSync(privateProject, { recursive: true });
			mkdirSync(workProject, { recursive: true });
			writeFileSync(
				join(privateProject, "11111111-1111-1111-1111-111111111111.jsonl"),
				claudeSession(
					"11111111-1111-1111-1111-111111111111",
					privateDir,
					startMs,
				),
			);
			writeFileSync(
				join(workProject, "22222222-2222-2222-2222-222222222222.jsonl"),
				claudeSession("22222222-2222-2222-2222-222222222222", workDir, startMs),
			);

			const configDir = join(home, ".config", "knowledge-server");
			mkdirSync(configDir, { recursive: true });
			writeFileSync(
				join(configDir, "config.jsonc"),
				JSON.stringify({
					stores: [{ id: "main", kind: "sqlite", writable: true }],
					exclude: [join(home, "private")],
				}),
			);

			const proc = Bun.spawn(["bun", ENTRY, "--once"], {
				env: {
					...process.env,
					HOME: home,
					CLAUDE_DB_PATH: join(home, ".claude"),
					OPENCODE_ENABLED: "false",
					CODEX_ENABLED: "false",
					CURSOR_ENABLED: "false",
					VSCODE_ENABLED: "false",
					LOCAL_FILES_ENABLED: "false",
					PI_ENABLED: "false",
					OMP_ENABLED: "false",
					INITIAL_LOOKBACK_DAYS: "0",
					STATE_DB_URI: "",
					KNOWLEDGE_DAEMON_LOG_PATH: "",
				},
				stdout: "pipe",
				stderr: "pipe",
			});
			// A safety deadline that kills a stuck child process; it is not a wait for the daemon.
			const timer = setTimeout(() => proc.kill(), 60_000);
			const [exitCode] = await Promise.all([
				proc.exited,
				new Response(proc.stdout).text(),
				new Response(proc.stderr).text(),
			]);
			clearTimeout(timer);
			expect(exitCode).toBe(0);

			const stateDb = new Database(
				join(home, ".local", "share", "knowledge-server", "state.db"),
				{ readonly: true },
			);
			try {
				const staged = stateDb
					.query<{ directory: string }, []>(
						"SELECT DISTINCT directory FROM pending_episodes",
					)
					.all()
					.map((row) => row.directory);
				expect(staged).toEqual([workDir]);
			} finally {
				stateDb.close();
			}
		} finally {
			rmSync(home, { recursive: true, force: true });
		}
	}, 90_000);
});
