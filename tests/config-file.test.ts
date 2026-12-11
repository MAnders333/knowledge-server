import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import {
	DEFAULT_CONFIG,
	defaultSqlitePath,
	loadConfigFile,
	resolveLegacyKnowledgeDbPath,
	resolvePostgresUri,
	resolveServerAddress,
	resolveSqlitePath,
} from "../src/config-file";
import { homeDir } from "../src/home";

describe("loadConfigFile", () => {
	let tempDir: string;
	let configPath: string;

	beforeEach(() => {
		tempDir = mkdtempSync(join(tmpdir(), "ks-config-test-"));
		configPath = join(tempDir, "config.jsonc");
	});

	afterEach(() => {
		rmSync(tempDir, { recursive: true, force: true });
	});

	// ── File presence ──────────────────────────────────────────────────────────

	it("returns null when config file does not exist", () => {
		const result = loadConfigFile(join(tempDir, "nonexistent.jsonc"));
		expect(result).toBeNull();
	});

	// ── Happy paths ────────────────────────────────────────────────────────────

	it("parses a minimal sqlite config", () => {
		writeFileSync(
			configPath,
			JSON.stringify({
				stores: [{ id: "main", kind: "sqlite", writable: true }],
			}),
		);
		const config = loadConfigFile(configPath);
		expect(config).not.toBeNull();
		expect(config.stores).toHaveLength(1);
		expect(config.stores[0].id).toBe("main");
		expect(config.stores[0].kind).toBe("sqlite");
		expect(config.stores[0].writable).toBe(true);
	});

	it("parses a postgres config with uri", () => {
		writeFileSync(
			configPath,
			JSON.stringify({
				stores: [
					{
						id: "team",
						kind: "postgres",
						uri: "postgres://user:pass@host:5432/db",
						writable: true,
					},
				],
			}),
		);
		const config = loadConfigFile(configPath);
		expect(config.stores[0].uri).toBe("postgres://user:pass@host:5432/db");
	});

	it("parses a multi-store config", () => {
		writeFileSync(
			configPath,
			JSON.stringify({
				stores: [
					{ id: "personal", kind: "sqlite", writable: true },
					{
						id: "work",
						kind: "postgres",
						uri: "postgres://host/db",
						writable: false,
					},
				],
			}),
		);
		const config = loadConfigFile(configPath);
		expect(config.stores).toHaveLength(2);
		expect(config.stores[0].writable).toBe(true);
		expect(config.stores[1].writable).toBe(false);
	});

	it("strips // line comments", () => {
		writeFileSync(
			configPath,
			`{
  // this is a comment
  "stores": [
    { "id": "main", "kind": "sqlite", "writable": true } // inline comment
  ]
}`,
		);
		const config = loadConfigFile(configPath);
		expect(config.stores[0].id).toBe("main");
	});

	it("strips /* block comments */", () => {
		writeFileSync(
			configPath,
			`{
  /* block comment */
  "stores": [{ "id": "main", "kind": "sqlite", "writable": true }]
}`,
		);
		const config = loadConfigFile(configPath);
		expect(config.stores[0].id).toBe("main");
	});

	it("does not strip // inside string values", () => {
		writeFileSync(
			configPath,
			`{
  "stores": [{
    "id": "main",
    "kind": "postgres",
    "uri": "postgres://user:pass@host/db",
    "writable": true
  }]
}`,
		);
		const config = loadConfigFile(configPath);
		expect(config.stores[0].uri).toBe("postgres://user:pass@host/db");
	});

	it("throws on unterminated block comment", () => {
		writeFileSync(configPath, "{ /* unterminated");
		expect(() => loadConfigFile(configPath)).toThrow(
			/Unterminated block comment/,
		);
	});

	// ── Validation errors ──────────────────────────────────────────────────────

	it("throws when file is not valid JSON", () => {
		writeFileSync(configPath, "{ not valid json }");
		expect(() => loadConfigFile(configPath)).toThrow(/Failed to parse/);
	});

	it("throws when stores is missing", () => {
		writeFileSync(configPath, JSON.stringify({}));
		expect(() => loadConfigFile(configPath)).toThrow(
			/missing required field "stores"/,
		);
	});

	it("throws when stores is empty", () => {
		writeFileSync(configPath, JSON.stringify({ stores: [] }));
		expect(() => loadConfigFile(configPath)).toThrow(/at least one store/);
	});

	it("throws on duplicate store ids", () => {
		writeFileSync(
			configPath,
			JSON.stringify({
				stores: [
					{ id: "main", kind: "sqlite", writable: true },
					{ id: "main", kind: "sqlite", writable: false },
				],
			}),
		);
		expect(() => loadConfigFile(configPath)).toThrow(/duplicate ids:.*main/);
	});

	it("throws when no writable store", () => {
		writeFileSync(
			configPath,
			JSON.stringify({
				stores: [{ id: "main", kind: "sqlite", writable: false }],
			}),
		);
		expect(() => loadConfigFile(configPath)).toThrow(
			/at least one store.*writable/,
		);
	});

	it("allows multiple writable stores when domains are configured", () => {
		writeFileSync(
			configPath,
			JSON.stringify({
				stores: [
					{ id: "personal", kind: "sqlite", writable: true },
					{ id: "work", kind: "sqlite", writable: true },
				],
				domains: [
					{ id: "personal", description: "Personal", store: "personal" },
					{ id: "work", description: "Work", store: "work" },
				],
			}),
		);
		// Should not throw — multiple writable stores are valid when domains are configured
		const config = loadConfigFile(configPath);
		expect(config.stores).toHaveLength(2);
		expect(config.domains).toHaveLength(2);
	});

	it("throws when multiple writable stores and no domains", () => {
		writeFileSync(
			configPath,
			JSON.stringify({
				stores: [
					{ id: "a", kind: "sqlite", writable: true },
					{ id: "b", kind: "sqlite", writable: true },
				],
			}),
		);
		expect(() => loadConfigFile(configPath)).toThrow(
			/2 writable stores.*no "domains"/,
		);
	});

	it("throws on invalid store id characters", () => {
		writeFileSync(
			configPath,
			JSON.stringify({
				stores: [{ id: "My Store!", kind: "sqlite", writable: true }],
			}),
		);
		expect(() => loadConfigFile(configPath)).toThrow(/invalid/i);
	});

	it("throws on unknown store kind", () => {
		writeFileSync(
			configPath,
			JSON.stringify({
				stores: [{ id: "main", kind: "mysql", writable: true }],
			}),
		);
		expect(() => loadConfigFile(configPath)).toThrow(/"kind" must be/);
	});

	it("throws when writable is not boolean", () => {
		writeFileSync(
			configPath,
			JSON.stringify({
				stores: [{ id: "main", kind: "sqlite", writable: "yes" }],
			}),
		);
		expect(() => loadConfigFile(configPath)).toThrow(
			/"writable" must be a boolean/,
		);
	});
});

describe("resolveSqlitePath", () => {
	it("uses path from config if provided", () => {
		const result = resolveSqlitePath({
			id: "main",
			kind: "sqlite",
			writable: true,
			path: "/custom/path.db",
		});
		expect(result).toBe("/custom/path.db");
	});

	it("falls back to defaultSqlitePath() if path is omitted", () => {
		const result = resolveSqlitePath({
			id: "main",
			kind: "sqlite",
			writable: true,
		});
		expect(result).toBe(defaultSqlitePath());
	});
});

describe("resolvePostgresUri", () => {
	const envKey = "STORE_WORK_URI";

	afterEach(() => {
		delete process.env[envKey];
	});

	it("uses env var when set (takes precedence over config)", () => {
		process.env[envKey] = "postgres://from-env/db";
		const result = resolvePostgresUri({
			id: "work",
			kind: "postgres",
			writable: false,
			uri: "postgres://from-config/db",
		});
		expect(result).toBe("postgres://from-env/db");
	});

	it("falls back to uri field in config when env var is absent", () => {
		const result = resolvePostgresUri({
			id: "work",
			kind: "postgres",
			writable: false,
			uri: "postgres://from-config/db",
		});
		expect(result).toBe("postgres://from-config/db");
	});

	it("throws when neither env var nor uri is set", () => {
		expect(() =>
			resolvePostgresUri({ id: "work", kind: "postgres", writable: false }),
		).toThrow(/STORE_WORK_URI/);
	});

	it("normalises hyphens in id to underscores for env key", () => {
		const hyphenEnvKey = "STORE_MY_STORE_URI";
		process.env[hyphenEnvKey] = "postgres://hyphen/db";
		const result = resolvePostgresUri({
			id: "my-store",
			kind: "postgres",
			writable: false,
		});
		expect(result).toBe("postgres://hyphen/db");
		delete process.env[hyphenEnvKey];
	});
});

describe("loadConfigFile — domain and project validation", () => {
	let tempDir: string;
	let configPath: string;

	beforeEach(() => {
		tempDir = mkdtempSync(join(tmpdir(), "ks-domain-config-test-"));
		configPath = join(tempDir, "config.jsonc");
	});

	afterEach(() => {
		rmSync(tempDir, { recursive: true, force: true });
	});

	it("parses domains and projects", () => {
		// Both domains point to the same writable store — valid in single-store setups.
		// The domain id is a logical category; the store id is the physical backend.
		writeFileSync(
			configPath,
			JSON.stringify({
				stores: [{ id: "main", kind: "sqlite", writable: true }],
				domains: [
					{ id: "personal", description: "Personal workflows", store: "main" },
					{ id: "work", description: "Team knowledge", store: "main" },
				],
				projects: [{ path: "~/work/project", default_domain: "work" }],
			}),
		);
		const config = loadConfigFile(configPath);
		expect(config.domains).toHaveLength(2);
		expect(config.domains[0].id).toBe("personal");
		expect(config.domains[1].store).toBe("main");
		expect(config.projects).toHaveLength(1);
		expect(config.projects[0].default_domain).toBe("work");
	});

	it("defaults to empty domains and projects when omitted", () => {
		writeFileSync(
			configPath,
			JSON.stringify({
				stores: [{ id: "main", kind: "sqlite", writable: true }],
			}),
		);
		const config = loadConfigFile(configPath);
		expect(config.domains).toHaveLength(0);
		expect(config.projects).toHaveLength(0);
	});

	it("expands ~ in project paths", () => {
		writeFileSync(
			configPath,
			JSON.stringify({
				stores: [{ id: "main", kind: "sqlite", writable: true }],
				domains: [{ id: "personal", description: "desc", store: "main" }],
				projects: [{ path: "~/personal", default_domain: "personal" }],
			}),
		);
		const config = loadConfigFile(configPath);
		expect(config.projects[0].path).not.toContain("~");
		expect(config.projects[0].path).toContain(homeDir());
	});

	it("throws when domain references a read-only store", () => {
		writeFileSync(
			configPath,
			JSON.stringify({
				stores: [
					{ id: "primary", kind: "sqlite", writable: true },
					{ id: "readonly", kind: "sqlite", writable: false },
				],
				domains: [
					// This should fail — domains must target writable stores
					{ id: "work", description: "Team knowledge", store: "readonly" },
				],
			}),
		);
		expect(() => loadConfigFile(configPath)).toThrow(
			/read-only store "readonly"/,
		);
	});

	it("throws when domain references unknown store", () => {
		writeFileSync(
			configPath,
			JSON.stringify({
				stores: [{ id: "main", kind: "sqlite", writable: true }],
				domains: [{ id: "work", description: "desc", store: "nonexistent" }],
			}),
		);
		expect(() => loadConfigFile(configPath)).toThrow(
			/unknown store "nonexistent"/,
		);
	});

	it("throws on duplicate domain ids", () => {
		writeFileSync(
			configPath,
			JSON.stringify({
				stores: [{ id: "main", kind: "sqlite", writable: true }],
				domains: [
					{ id: "personal", description: "d1", store: "main" },
					{ id: "personal", description: "d2", store: "main" },
				],
			}),
		);
		expect(() => loadConfigFile(configPath)).toThrow(
			/duplicate ids:.*personal/,
		);
	});

	it("throws when project references unknown domain", () => {
		writeFileSync(
			configPath,
			JSON.stringify({
				stores: [{ id: "main", kind: "sqlite", writable: true }],
				domains: [{ id: "personal", description: "desc", store: "main" }],
				projects: [{ path: "~/work", default_domain: "nonexistent" }],
			}),
		);
		expect(() => loadConfigFile(configPath)).toThrow(
			/unknown domain "nonexistent"/,
		);
	});

	it("allows projects with no domains defined (domain validation skipped)", () => {
		// Projects with no domains configured — default_domain validation is skipped
		// since there are no domains to validate against.
		writeFileSync(
			configPath,
			JSON.stringify({
				stores: [{ id: "main", kind: "sqlite", writable: true }],
				projects: [{ path: "~/work", default_domain: "anything" }],
			}),
		);
		// Should not throw — no domains to validate against
		expect(() => loadConfigFile(configPath)).not.toThrow();
	});

	// ── Deployment settings (port, host, daemonAutoSpawn) ──────────────────────

	it("uses default port/host/daemonAutoSpawn when not specified", () => {
		writeFileSync(
			configPath,
			JSON.stringify({
				stores: [{ id: "main", kind: "sqlite", writable: true }],
			}),
		);
		const cfg = loadConfigFile(configPath);
		expect(cfg.port).toBe(3179);
		expect(cfg.host).toBe("127.0.0.1");
		expect(cfg.daemonAutoSpawn).toBe(true);
	});

	it("reads port, host, daemonAutoSpawn from config file", () => {
		writeFileSync(
			configPath,
			JSON.stringify({
				stores: [{ id: "main", kind: "sqlite", writable: true }],
				port: 4000,
				host: "0.0.0.0",
				daemonAutoSpawn: false,
			}),
		);
		const cfg = loadConfigFile(configPath);
		expect(cfg.port).toBe(4000);
		expect(cfg.host).toBe("0.0.0.0");
		expect(cfg.daemonAutoSpawn).toBe(false);
	});

	it("rejects non-integer port", () => {
		writeFileSync(
			configPath,
			JSON.stringify({
				stores: [{ id: "main", kind: "sqlite", writable: true }],
				port: "3179",
			}),
		);
		expect(() => loadConfigFile(configPath)).toThrow(
			/"port" must be an integer/,
		);
	});

	it("rejects out-of-range port", () => {
		writeFileSync(
			configPath,
			JSON.stringify({
				stores: [{ id: "main", kind: "sqlite", writable: true }],
				port: 99999,
			}),
		);
		expect(() => loadConfigFile(configPath)).toThrow(
			/"port" must be an integer/,
		);
	});

	it("rejects non-boolean daemonAutoSpawn", () => {
		writeFileSync(
			configPath,
			JSON.stringify({
				stores: [{ id: "main", kind: "sqlite", writable: true }],
				daemonAutoSpawn: "false",
			}),
		);
		expect(() => loadConfigFile(configPath)).toThrow(
			/"daemonAutoSpawn" must be a boolean/,
		);
	});

	it("env vars take precedence over config file values for port/host/daemonAutoSpawn", () => {
		writeFileSync(
			configPath,
			JSON.stringify({
				stores: [{ id: "main", kind: "sqlite", writable: true }],
				port: 4000,
				host: "0.0.0.0",
				daemonAutoSpawn: false,
			}),
		);
		// Save and set env vars
		const savedPort = process.env.KNOWLEDGE_PORT;
		const savedHost = process.env.KNOWLEDGE_HOST;
		const savedDaemon = process.env.DAEMON_AUTO_SPAWN;
		try {
			process.env.KNOWLEDGE_PORT = "5000";
			process.env.KNOWLEDGE_HOST = "127.0.0.1";
			process.env.DAEMON_AUTO_SPAWN = "true";
			const cfg = loadConfigFile(configPath);
			expect(cfg.port).toBe(5000);
			expect(cfg.host).toBe("127.0.0.1");
			expect(cfg.daemonAutoSpawn).toBe(true);
		} finally {
			// Restore original env state. Must use Reflect.deleteProperty (not
			// `= undefined`) when the var wasn't originally set — assigning
			// undefined coerces to the string "undefined" in process.env.
			if (savedPort === undefined)
				Reflect.deleteProperty(process.env, "KNOWLEDGE_PORT");
			else process.env.KNOWLEDGE_PORT = savedPort;
			if (savedHost === undefined)
				Reflect.deleteProperty(process.env, "KNOWLEDGE_HOST");
			else process.env.KNOWLEDGE_HOST = savedHost;
			if (savedDaemon === undefined)
				Reflect.deleteProperty(process.env, "DAEMON_AUTO_SPAWN");
			else process.env.DAEMON_AUTO_SPAWN = savedDaemon;
		}
	});
});

describe("config path and server address resolution", () => {
	let tempDir: string;
	let configPath: string;

	beforeEach(() => {
		tempDir = mkdtempSync(join(tmpdir(), "ks-config-paths-"));
		configPath = join(tempDir, "config.jsonc");
	});

	afterEach(() => {
		rmSync(tempDir, { recursive: true, force: true });
	});

	it("expands a leading ~ in sqlite store and stateDb paths", () => {
		writeFileSync(
			configPath,
			JSON.stringify({
				stores: [
					{ id: "main", kind: "sqlite", writable: true, path: "~/kb/work.db" },
				],
				stateDb: { kind: "sqlite", path: "~/kb/state.db" },
			}),
		);
		const cfg = loadConfigFile(configPath);
		expect(cfg?.stores[0].path).toBe(join(homeDir(), "kb", "work.db"));
		expect(cfg?.stateDb.path).toBe(join(homeDir(), "kb", "state.db"));
	});

	it("resolveServerAddress returns the port and host from config.jsonc", () => {
		writeFileSync(
			configPath,
			JSON.stringify({
				stores: [{ id: "main", kind: "sqlite", writable: true }],
				port: 4000,
				host: "127.0.0.1",
			}),
		);
		expect(resolveServerAddress(configPath)).toEqual({
			host: "127.0.0.1",
			port: 4000,
		});
	});

	it("resolveServerAddress falls back to the default port when no config file exists", () => {
		expect(resolveServerAddress(join(tempDir, "missing.jsonc"))).toEqual({
			host: "127.0.0.1",
			port: 3179,
		});
	});

	it("resolveLegacyKnowledgeDbPath returns the first sqlite store's resolved path", () => {
		const legacy = resolveLegacyKnowledgeDbPath({
			...DEFAULT_CONFIG,
			stores: [
				{ id: "pg", kind: "postgres", writable: false, uri: "postgres://x" },
				{ id: "main", kind: "sqlite", writable: true, path: "/data/k.db" },
			],
		});
		expect(legacy).toBe("/data/k.db");
	});

	it("resolveLegacyKnowledgeDbPath is undefined when no sqlite store is configured", () => {
		expect(
			resolveLegacyKnowledgeDbPath({
				...DEFAULT_CONFIG,
				stores: [
					{ id: "pg", kind: "postgres", writable: true, uri: "postgres://x" },
				],
			}),
		).toBeUndefined();
	});
});

describe("loadConfigFile — exclude", () => {
	let tempDir: string;
	let configPath: string;

	beforeEach(() => {
		tempDir = mkdtempSync(join(tmpdir(), "ks-exclude-config-test-"));
		configPath = join(tempDir, "config.jsonc");
	});

	afterEach(() => {
		rmSync(tempDir, { recursive: true, force: true });
	});

	const withExclude = (exclude: unknown) => {
		writeFileSync(
			configPath,
			JSON.stringify({
				stores: [{ id: "main", kind: "sqlite", writable: true }],
				exclude,
			}),
		);
		return loadConfigFile(configPath);
	};

	it("defaults to no excluded directories", () => {
		writeFileSync(
			configPath,
			JSON.stringify({
				stores: [{ id: "main", kind: "sqlite", writable: true }],
			}),
		);
		expect(loadConfigFile(configPath)?.exclude).toEqual([]);
	});

	it("keeps absolute paths and expands ~ to the home directory", () => {
		const config = withExclude(["/srv/private", "~/work/1on1"]);
		expect(config?.exclude).toEqual(["/srv/private", `${homeDir()}/work/1on1`]);
	});

	it("accepts an exclude next to projects; exclusion is not checked against domains", () => {
		writeFileSync(
			configPath,
			JSON.stringify({
				stores: [{ id: "main", kind: "sqlite", writable: true }],
				domains: [{ id: "work", description: "Work", store: "main" }],
				projects: [{ path: "/srv/private", default_domain: "work" }],
				exclude: ["/srv/private"],
			}),
		);
		const config = loadConfigFile(configPath);
		expect(config?.exclude).toEqual(["/srv/private"]);
		expect(config?.projects).toHaveLength(1);
	});

	it("rejects a value that is not an array", () => {
		expect(() => withExclude("~/private")).toThrow(
			`config.jsonc "exclude" must be an array`,
		);
	});

	it("names the index of a non-string entry", () => {
		expect(() => withExclude(["/srv/a", 42])).toThrow(
			"config.jsonc exclude[1] must be a string",
		);
	});

	it("names the index of an empty entry", () => {
		expect(() => withExclude(["/srv/a", ""])).toThrow(
			"config.jsonc exclude[1] must be a non-empty path",
		);
	});

	it("rejects a whitespace-only entry", () => {
		expect(() => withExclude(["   "])).toThrow(
			"config.jsonc exclude[0] must be a non-empty path",
		);
	});

	it("rejects a relative path, which would never match a session directory", () => {
		expect(() => withExclude(["work/private"])).toThrow(
			"config.jsonc exclude[0] must be an absolute path or start with ~",
		);
	});
});
