import { existsSync, readFileSync } from "node:fs";
import { hostname } from "node:os";
import { dirname, isAbsolute, join } from "node:path";
import { parseFlag } from "./env-flag.js";
import { defaultDataDir, homeDir } from "./home.js";

/**
 * Store configuration — one entry per knowledge database.
 */
export interface StoreConfig {
	/** Unique identifier for this store — referenced by domain config (future). */
	id: string;
	/** Storage backend. */
	kind: "sqlite" | "postgres";
	/**
	 * Whether this store accepts consolidation writes.
	 * At least one store must be writable. Multiple writable stores are allowed
	 * when domains are configured — each domain must target a writable store.
	 * Read-only stores are used for activation reads only.
	 */
	writable: boolean;
	/**
	 * SQLite only: path to the .db file.
	 * Defaults to ~/.local/share/knowledge-server/knowledge.db
	 */
	path?: string;
	/**
	 * Postgres only: connection URI (postgres://user:pass@host:5432/dbname).
	 * Can also be set via the STORE_<ID>_URI environment variable, which
	 * takes precedence over this field.
	 */
	uri?: string;
}

/**
 * Domain configuration — a semantic category of knowledge.
 *
 * Each domain maps to exactly one store (by store id) and has a description
 * that the LLM uses to classify knowledge entries during consolidation.
 */
export interface DomainConfig {
	/** Unique domain identifier — used in routing and as a tag on entries. */
	id: string;
	/**
	 * Human-readable description of what belongs in this domain.
	 * Injected into the LLM extraction prompt to guide classification.
	 * Example: "Personal preferences, individual workflows, user-specific setups"
	 */
	description: string;
	/** ID of the store that receives consolidation writes for this domain. */
	store: string;
}

/**
 * Project configuration — maps a local directory path to a default domain.
 *
 * When a session's working directory matches a project path prefix, that
 * project's default_domain is used as the prior for LLM classification.
 * This is a hint, not a hard constraint — the LLM may still classify an
 * individual entry differently (e.g. a personal preference found in a work project).
 */
export interface ProjectConfig {
	/**
	 * Absolute path prefix (~ is expanded to the home directory).
	 * Sessions whose working directory starts with this path match this project.
	 */
	path: string;
	/** Domain id to use as the default for sessions in this project. */
	default_domain: string;
}

/**
 * Parsed and validated config.jsonc file.
 */
/**
 * Configuration for the server state database (pending_episodes staging table,
 * consolidated_episode idempotency log, consolidation_state counters).
 *
 * Default: local SQLite (state.db). Set kind: "postgres" to use a remote
 * Postgres instance — this enables a fully remote/cloud consolidation server
 * where the daemon on each developer machine writes episodes to shared Postgres
 * and the server consolidates from there.
 *
 * Note: daemon_cursor always stays in daemon.db (local SQLite) regardless of
 * this setting — it is per-machine and never shared.
 */
interface StateDbConfig {
	kind: "sqlite" | "postgres";
	/** SQLite only: path to state.db. Defaults to ~/.local/share/knowledge-server/state.db */
	path?: string;
	/** Postgres only: connection URI. Also settable via STATE_DB_URI env var. */
	uri?: string;
}

export interface KnowledgeServerConfig {
	stores: StoreConfig[];
	domains: DomainConfig[];
	projects: ProjectConfig[];
	/**
	 * Absolute directory prefixes (~ is expanded) whose sessions are never read,
	 * uploaded or consolidated. A session is excluded when its working directory
	 * equals a prefix or lies below it. Exclusion is not routing: it is checked
	 * before projects are consulted, so a project entry cannot bring a session back.
	 */
	exclude: string[];
	/**
	 * State database configuration (pending_episodes, consolidated_episode, etc.).
	 * Defaults to local SQLite when not set.
	 */
	stateDb: StateDbConfig;
	/**
	 * Stable identifier for this user/machine in a shared DB setup.
	 *
	 * Resolution order:
	 *   1. KNOWLEDGE_USER_ID environment variable
	 *   2. userId field in config.jsonc
	 *   3. OS hostname (os.hostname())
	 *   4. "default" (fallback)
	 */
	userId: string;
	/**
	 * HTTP port the server listens on.
	 * Resolution order: KNOWLEDGE_PORT env var → config.jsonc port → 3179
	 */
	port: number;
	/**
	 * HTTP bind address.
	 * Resolution order: KNOWLEDGE_HOST env var → config.jsonc host → "127.0.0.1"
	 */
	host: string;
	/**
	 * Whether the server auto-spawns knowledge-daemon on startup.
	 * Resolution order: DAEMON_AUTO_SPAWN env var → config.jsonc daemonAutoSpawn → true
	 */
	daemonAutoSpawn: boolean;
}

// ── Shared helpers ────────────────────────────────────────────────────────────

/**
 * Parse a KNOWLEDGE_PORT env var string into a valid port number.
 * Returns `fallback` when the value is absent or invalid, and emits a
 * console.warn when it is present but invalid so the user knows it's ignored.
 */
function parsePortEnvVar(raw: string | undefined, fallback: number): number {
	if (!raw) return fallback;
	const n = Number.parseInt(raw, 10);
	if (!Number.isNaN(n) && n >= 1 && n <= 65535) return n;
	console.warn(
		`[config] KNOWLEDGE_PORT "${raw}" is not a valid port (1–65535) — ignoring, using ${fallback}`,
	);
	return fallback;
}

// ── Paths ─────────────────────────────────────────────────────────────────────

/** Default config.jsonc location. */
export function defaultConfigPath(home: string = homeDir()): string {
	return join(home, ".config", "knowledge-server", "config.jsonc");
}

/** Default knowledge.db: the SQLite store used when none is configured. */
export function defaultSqlitePath(home: string = homeDir()): string {
	return join(defaultDataDir(home), "knowledge.db");
}

/**
 * Directory that holds state.db, the default knowledge.db, the lockfiles
 * (daemon.lock, consolidate.lock), the daemon status file and daemon.log.
 * Follows `stateDb.path` from config.jsonc, else the default location.
 */
export function resolveDataDir(configPath = defaultConfigPath()): string {
	let stateDbPath: string | undefined;
	try {
		stateDbPath = loadConfigFile(configPath)?.stateDb.path;
	} catch {
		// A malformed config is reported by the component that needs it.
	}
	return dirname(stateDbPath ?? defaultSqlitePath());
}

/** Expand a leading `~` (alone or as `~/…`) to the home directory. */
function expandHome(p: string): string {
	return p.replace(/^~(?=$|\/)/, homeDir());
}

// ── JSONC strip-comments ──────────────────────────────────────────────────────

/**
 * Strip // line comments and /* block comments from a JSONC string.
 * Handles comments inside strings correctly (does not strip them).
 */
function stripJsoncComments(jsonc: string): string {
	let result = "";
	let i = 0;
	let inString = false;

	while (i < jsonc.length) {
		const ch = jsonc[i];

		if (inString) {
			result += ch;
			if (ch === "\\" && i + 1 < jsonc.length) {
				// Escaped character inside string — include both chars, skip stripping logic
				result += jsonc[i + 1];
				i += 2;
				continue;
			}
			if (ch === '"') inString = false;
			i++;
			continue;
		}

		if (ch === '"') {
			inString = true;
			result += ch;
			i++;
			continue;
		}

		// Line comment
		if (ch === "/" && jsonc[i + 1] === "/") {
			while (i < jsonc.length && jsonc[i] !== "\n") i++;
			continue;
		}

		// Block comment
		if (ch === "/" && jsonc[i + 1] === "*") {
			const start = i;
			i += 2;
			while (i < jsonc.length && !(jsonc[i] === "*" && jsonc[i + 1] === "/")) {
				i++;
			}
			if (i >= jsonc.length) {
				throw new Error(
					`Unterminated block comment in config file starting at position ${start}`,
				);
			}
			i += 2; // skip closing */
			continue;
		}

		result += ch;
		i++;
	}

	return result;
}

// ── Loader ────────────────────────────────────────────────────────────────────

/**
 * Load and parse the config.jsonc file.
 *
 * Returns null if the file does not exist (caller falls back to defaults).
 * Throws a descriptive error if the file exists but is invalid.
 *
 * @param configPath Override path — used in tests and by migrate-config.
 */
export function loadConfigFile(
	configPath = defaultConfigPath(),
): KnowledgeServerConfig | null {
	if (!existsSync(configPath)) {
		return null;
	}

	let raw: string;
	try {
		raw = readFileSync(configPath, "utf8");
	} catch (e) {
		throw new Error(
			`Failed to read config file at ${configPath}: ${e instanceof Error ? e.message : String(e)}`,
		);
	}

	let parsed: unknown;
	try {
		parsed = JSON.parse(stripJsoncComments(raw));
	} catch (e) {
		throw new Error(
			`Failed to parse config file at ${configPath}: ${e instanceof Error ? e.message : String(e)}`,
		);
	}

	return validateConfigFile(parsed, configPath);
}

// ── Validator ─────────────────────────────────────────────────────────────────

function validateConfigFile(
	raw: unknown,
	configPath: string,
): KnowledgeServerConfig {
	if (typeof raw !== "object" || raw === null || Array.isArray(raw)) {
		throw new Error(`config.jsonc must be a JSON object (got ${typeof raw})`);
	}

	const obj = raw as Record<string, unknown>;

	// stores
	if (!("stores" in obj)) {
		throw new Error(
			`config.jsonc at ${configPath} is missing required field "stores"`,
		);
	}
	if (!Array.isArray(obj.stores)) {
		throw new Error(`config.jsonc "stores" must be an array`);
	}
	if (obj.stores.length === 0) {
		throw new Error(`config.jsonc "stores" must contain at least one store`);
	}

	const stores: StoreConfig[] = obj.stores.map((s, i) => validateStore(s, i));

	// Duplicate store IDs would silently clobber each other in StoreRegistry's Map.
	const ids = stores.map((s) => s.id);
	const dupes = ids.filter((id, i) => ids.indexOf(id) !== i);
	if (dupes.length > 0) {
		throw new Error(
			`config.jsonc "stores" contains duplicate ids: ${[...new Set(dupes)].join(", ")}`,
		);
	}

	// At least one writable store required.
	// Multiple writable stores are allowed — but require domain routing to be
	// configured so the engine knows which store each entry belongs to.
	const writableStores = stores.filter((s) => s.writable);
	if (writableStores.length === 0) {
		throw new Error(
			`config.jsonc "stores" must have at least one store with "writable": true`,
		);
	}

	// domains — optional, defaults to empty (single-store mode)
	const domains: DomainConfig[] = [];
	if ("domains" in obj) {
		if (!Array.isArray(obj.domains)) {
			throw new Error(`config.jsonc "domains" must be an array`);
		}
		const storeIds = new Set(stores.map((s) => s.id));
		const writableStoreIds = new Set(
			stores.filter((s) => s.writable).map((s) => s.id),
		);
		for (let i = 0; i < obj.domains.length; i++) {
			domains.push(
				validateDomain(obj.domains[i], i, storeIds, writableStoreIds),
			);
		}
		// Validate no duplicate domain ids
		const domainIds = domains.map((d) => d.id);
		const domainDupes = domainIds.filter(
			(id, i) => domainIds.indexOf(id) !== i,
		);
		if (domainDupes.length > 0) {
			throw new Error(
				`config.jsonc "domains" contains duplicate ids: ${[...new Set(domainDupes)].join(", ")}`,
			);
		}
	}

	// If more than one writable store exists, domains must be configured.
	// Without domains, the engine has no way to decide which writable store
	// a given entry belongs to — consolidation routing would be ambiguous.
	if (writableStores.length > 1 && domains.length === 0) {
		throw new Error(
			`config.jsonc has ${writableStores.length} writable stores but no "domains" configured. Domains are required when multiple writable stores exist so the engine knows where to route each entry. Writable store ids: ${writableStores.map((s) => s.id).join(", ")}`,
		);
	}

	// Warn about writable stores not covered by any domain (likely a config mistake).
	// Not a hard error — a writable store could intentionally be a fallback target.
	if (domains.length > 0) {
		const coveredStoreIds = new Set(domains.map((d) => d.store));
		const uncoveredWritable = writableStores.filter(
			(s) => !coveredStoreIds.has(s.id),
		);
		if (uncoveredWritable.length > 0) {
			// Log at config parse time — logger may not be available here, so use console.warn.
			console.warn(
				`[config] Warning: writable store(s) not targeted by any domain: ${uncoveredWritable.map((s) => s.id).join(", ")}. These stores will only receive entries via the fallback domain path.`,
			);
		}
	}

	// projects — optional, defaults to empty
	const projects: ProjectConfig[] = [];
	if ("projects" in obj) {
		if (!Array.isArray(obj.projects)) {
			throw new Error(`config.jsonc "projects" must be an array`);
		}
		const domainIds = new Set(domains.map((d) => d.id));
		for (let i = 0; i < obj.projects.length; i++) {
			projects.push(validateProject(obj.projects[i], i, domainIds));
		}
	}

	// exclude — optional, defaults to none
	const exclude: string[] = [];
	if ("exclude" in obj) {
		if (!Array.isArray(obj.exclude)) {
			throw new Error(`config.jsonc "exclude" must be an array`);
		}
		for (let i = 0; i < obj.exclude.length; i++) {
			exclude.push(validateExclude(obj.exclude[i], i));
		}
	}

	// userId — optional, resolved via resolveUserId() for full priority chain
	const configUserId =
		"userId" in obj && typeof obj.userId === "string" ? obj.userId : undefined;
	const userId = resolveUserId(configUserId);

	// port — optional, env var takes precedence
	let port = 3179;
	if ("port" in obj) {
		if (
			typeof obj.port !== "number" ||
			!Number.isInteger(obj.port) ||
			obj.port < 1 ||
			obj.port > 65535
		) {
			throw new Error(
				`config.jsonc "port" must be an integer between 1 and 65535 (got ${JSON.stringify(obj.port)})`,
			);
		}
		port = obj.port as number;
	}
	port = parsePortEnvVar(process.env.KNOWLEDGE_PORT, port);

	// host — optional, env var takes precedence
	let host = "127.0.0.1";
	if ("host" in obj) {
		if (typeof obj.host !== "string" || !obj.host.trim()) {
			throw new Error(
				`config.jsonc "host" must be a non-empty string (got ${JSON.stringify(obj.host)})`,
			);
		}
		host = (obj.host as string).trim();
	}
	if (process.env.KNOWLEDGE_HOST) {
		// Trim for consistency with config file path — a stray space in .env
		// would otherwise be passed verbatim to Bun's serve() as the bind address.
		host = process.env.KNOWLEDGE_HOST.trim();
	}

	// daemonAutoSpawn — optional, env var takes precedence
	let daemonAutoSpawn = true;
	if ("daemonAutoSpawn" in obj) {
		if (typeof obj.daemonAutoSpawn !== "boolean") {
			throw new Error(
				`config.jsonc "daemonAutoSpawn" must be a boolean (got ${JSON.stringify(obj.daemonAutoSpawn)})`,
			);
		}
		daemonAutoSpawn = obj.daemonAutoSpawn as boolean;
	}
	// DAEMON_AUTO_SPAWN overrides config.jsonc. An unknown spelling keeps the
	// config.jsonc value here, so non-server consumers (daemon, MCP proxy) still
	// load; config.ts reports the spelling through validateConfig().
	const envAutoSpawn = parseFlag(process.env.DAEMON_AUTO_SPAWN);
	if (typeof envAutoSpawn === "boolean") daemonAutoSpawn = envAutoSpawn;
	// stateDb — optional, defaults to local SQLite. STATE_DB_URI env var forces Postgres.
	let stateDb: StateDbConfig = { kind: "sqlite" };
	if (
		"stateDb" in obj &&
		obj.stateDb !== null &&
		typeof obj.stateDb === "object"
	) {
		const raw = obj.stateDb as Record<string, unknown>;
		if (raw.kind !== "sqlite" && raw.kind !== "postgres") {
			throw new Error(
				`config.jsonc "stateDb.kind" must be "sqlite" or "postgres" (got ${JSON.stringify(raw.kind)})`,
			);
		}
		stateDb = { kind: raw.kind as "sqlite" | "postgres" };
		if (raw.kind === "sqlite" && typeof raw.path === "string") {
			stateDb.path = expandHome(raw.path);
		}
		if (raw.kind === "postgres") {
			if (typeof raw.uri === "string") {
				stateDb.uri = raw.uri;
			} else if (!process.env.STATE_DB_URI) {
				// Fail early — uri is required for Postgres and STATE_DB_URI not set.
				throw new Error(
					`config.jsonc "stateDb" has kind "postgres" but no "uri" field. ` +
						`Set "uri" in config.jsonc or provide the STATE_DB_URI environment variable.`,
				);
			}
		}
	}
	// STATE_DB_URI env var overrides config — forces Postgres state DB.
	const stateDbUriEnv = process.env.STATE_DB_URI;
	if (stateDbUriEnv) {
		stateDb = { kind: "postgres", uri: stateDbUriEnv };
	}

	return {
		stores,
		domains,
		projects,
		exclude,
		stateDb,
		userId,
		port,
		host,
		daemonAutoSpawn,
	};
}

function validateDomain(
	raw: unknown,
	index: number,
	storeIds: Set<string>,
	writableStoreIds: Set<string>,
): DomainConfig {
	const loc = `config.jsonc domains[${index}]`;
	if (typeof raw !== "object" || raw === null || Array.isArray(raw)) {
		throw new Error(`${loc} must be an object`);
	}
	const d = raw as Record<string, unknown>;

	if (typeof d.id !== "string" || !d.id.trim()) {
		throw new Error(`${loc} must have a non-empty string "id"`);
	}
	if (!/^[a-z0-9_-]+$/.test(d.id)) {
		throw new Error(
			`${loc} id "${d.id}" is invalid — use only lowercase letters, digits, hyphens, and underscores`,
		);
	}
	if (typeof d.description !== "string" || !d.description.trim()) {
		throw new Error(`${loc} must have a non-empty string "description"`);
	}
	if (d.description.length > 1000) {
		throw new Error(
			`${loc} "description" must be ≤ 1000 characters (got ${d.description.length})`,
		);
	}
	if (/[\r\n]/.test(d.description)) {
		throw new Error(`${loc} "description" must not contain newlines`);
	}
	if (typeof d.store !== "string" || !d.store.trim()) {
		throw new Error(`${loc} must have a non-empty string "store"`);
	}
	if (!storeIds.has(d.store)) {
		throw new Error(
			`${loc} references unknown store "${d.store}" — must be one of: ${[...storeIds].join(", ")}`,
		);
	}
	if (!writableStoreIds.has(d.store)) {
		throw new Error(
			`${loc} references read-only store "${d.store}" — domains must target a writable store because consolidation writes go there. ` +
				`Writable stores: ${[...writableStoreIds].join(", ")}`,
		);
	}

	return {
		id: d.id as string,
		description: d.description as string,
		store: d.store as string,
	};
}

function validateProject(
	raw: unknown,
	index: number,
	domainIds: Set<string>,
): ProjectConfig {
	const loc = `config.jsonc projects[${index}]`;
	if (typeof raw !== "object" || raw === null || Array.isArray(raw)) {
		throw new Error(`${loc} must be an object`);
	}
	const p = raw as Record<string, unknown>;

	if (typeof p.path !== "string" || !p.path.trim()) {
		throw new Error(`${loc} must have a non-empty string "path"`);
	}
	if (typeof p.default_domain !== "string" || !p.default_domain.trim()) {
		throw new Error(`${loc} must have a non-empty string "default_domain"`);
	}
	if (domainIds.size > 0 && !domainIds.has(p.default_domain)) {
		throw new Error(
			`${loc} references unknown domain "${p.default_domain}" — must be one of: ${[...domainIds].join(", ")}`,
		);
	}

	// Expand ~ to home directory
	const expandedPath = expandHome(p.path as string);

	return {
		path: expandedPath,
		default_domain: p.default_domain as string,
	};
}

function validateExclude(raw: unknown, index: number): string {
	const loc = `config.jsonc exclude[${index}]`;
	if (typeof raw !== "string") {
		throw new Error(`${loc} must be a string (got ${JSON.stringify(raw)})`);
	}
	if (!raw.trim()) {
		throw new Error(`${loc} must be a non-empty path`);
	}
	const expanded = expandHome(raw);
	if (!isAbsolute(expanded)) {
		throw new Error(
			`${loc} must be an absolute path or start with ~ (got "${raw}")`,
		);
	}
	return expanded;
}

function validateStore(raw: unknown, index: number): StoreConfig {
	const loc = `config.jsonc stores[${index}]`;

	if (typeof raw !== "object" || raw === null || Array.isArray(raw)) {
		throw new Error(`${loc} must be an object`);
	}

	const s = raw as Record<string, unknown>;

	// id
	if (typeof s.id !== "string" || !s.id.trim()) {
		throw new Error(`${loc} must have a non-empty string "id"`);
	}
	if (!/^[a-z0-9_-]+$/.test(s.id)) {
		throw new Error(
			`${loc} id "${s.id}" is invalid — use only lowercase letters, digits, hyphens, and underscores`,
		);
	}

	// kind
	if (s.kind !== "sqlite" && s.kind !== "postgres") {
		throw new Error(
			`${loc} "kind" must be "sqlite" or "postgres" (got "${s.kind}")`,
		);
	}

	// writable
	if (typeof s.writable !== "boolean") {
		throw new Error(`${loc} "writable" must be a boolean`);
	}

	// kind-specific validation
	if (s.kind === "sqlite") {
		if (s.path !== undefined && typeof s.path !== "string") {
			throw new Error(`${loc} sqlite "path" must be a string if provided`);
		}
	}

	if (s.kind === "postgres") {
		// URI can be omitted if STORE_<ID>_URI env var is set — validated at runtime
		if (s.uri !== undefined && typeof s.uri !== "string") {
			throw new Error(`${loc} postgres "uri" must be a string if provided`);
		}
	}

	return {
		id: s.id as string,
		kind: s.kind as "sqlite" | "postgres",
		writable: s.writable as boolean,
		...(s.path !== undefined && { path: expandHome(s.path as string) }),
		...(s.uri !== undefined && { uri: s.uri as string }),
	};
}

// ── Effective config resolver ─────────────────────────────────────────────────

/**
 * Resolve the effective URI for a postgres store.
 *
 * Priority:
 *   1. STORE_<ID>_URI env var (uppercase ID, hyphens → underscores)
 *   2. "uri" field in config.jsonc
 *
 * Throws if neither is set.
 */
export function resolvePostgresUri(store: StoreConfig): string {
	const envKey = `STORE_${store.id.toUpperCase().replace(/-/g, "_")}_URI`;
	const fromEnv = process.env[envKey];
	if (fromEnv) return fromEnv;
	if (store.uri) return store.uri;
	throw new Error(
		`Postgres store "${store.id}" has no URI. ` +
			`Set "${envKey}" environment variable or add "uri" to the store config.`,
	);
}

/**
 * Resolve the effective SQLite path for a sqlite store.
 * Falls back to the default path if not specified.
 */
export function resolveSqlitePath(store: StoreConfig): string {
	return store.path ?? defaultSqlitePath();
}

/**
 * Path of the legacy knowledge.db whose v3 staging tables ServerStateDB copies
 * into state.db. This is the first SQLite store's resolved path, or undefined
 * when no SQLite store is configured.
 */
export function resolveLegacyKnowledgeDbPath(
	config: KnowledgeServerConfig,
): string | undefined {
	const first = config.stores.find((s) => s.kind === "sqlite");
	return first ? resolveSqlitePath(first) : undefined;
}

/**
 * Resolve the HTTP address the server binds to and clients connect to.
 * Same precedence as loadConfigFile(): KNOWLEDGE_PORT / KNOWLEDGE_HOST env →
 * config.jsonc → defaults (127.0.0.1:3179).
 */
export function resolveServerAddress(configPath = defaultConfigPath()): {
	host: string;
	port: number;
} {
	const config = loadConfigFile(configPath) ?? DEFAULT_CONFIG;
	return { host: config.host, port: config.port };
}

// ── User ID resolution ────────────────────────────────────────────────────────

/**
 * Resolve the effective user_id for consolidation cursor scoping.
 *
 * Priority:
 *   1. KNOWLEDGE_USER_ID env var (override for automated / CI contexts)
 *   2. userId from config.jsonc (explicit machine/user label)
 *   3. OS hostname (stable, unique per machine in typical home lab / small team)
 *   4. "default" (safe fallback — single-user backwards-compatible behaviour)
 */
export function resolveUserId(configUserId?: string): string {
	const envUserId = process.env.KNOWLEDGE_USER_ID?.trim();
	if (envUserId) return envUserId;
	if (configUserId?.trim()) return configUserId.trim();
	const host = hostname().trim();
	if (host) return host;
	return "default";
}

// ── Default config (no config file) ──────────────────────────────────────────

/**
 * Default config used when no config.jsonc exists.
 * Single SQLite store at the default path — zero-config UX for new users.
 */
export const DEFAULT_CONFIG: KnowledgeServerConfig = {
	stores: [
		{
			id: "default",
			kind: "sqlite",
			writable: true,
		},
	],
	domains: [],
	projects: [],
	exclude: [],
	stateDb: process.env.STATE_DB_URI
		? { kind: "postgres", uri: process.env.STATE_DB_URI }
		: { kind: "sqlite" },
	userId: resolveUserId(),
	port: parsePortEnvVar(process.env.KNOWLEDGE_PORT, 3179),
	host: process.env.KNOWLEDGE_HOST?.trim() || "127.0.0.1",
	// An unknown spelling is reported by config.ts (validateConfig); the default applies here.
	daemonAutoSpawn: parseFlag(process.env.DAEMON_AUTO_SPAWN) ?? true,
};
