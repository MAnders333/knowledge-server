import type { ActivationEngine } from "../activation/activate.js";
import { formatEmbeddingText } from "../activation/embeddings.js";
import { cosineSimilarity } from "../activation/embeddings.js";
import { config } from "../config.js";
import type { IKnowledgeStore, IServerStateDB } from "../db/index.js";
import type {
	DomainResolution,
	DomainRouter,
} from "../domain/domain-router.js";
import { computeStrength } from "../domain/strength.js";
import { approxTokens } from "../domain/tokens.js";
import { componentHealth } from "../health.js";
import { logger } from "../logger.js";
import {
	type LockHandle,
	type LockRecord,
	lockHolder,
	tryAcquireProcessLock,
} from "../process-lock.js";
import {
	formatRedactionCounts,
	redactSecrets,
	totalRedactions,
} from "../redact.js";
import type {
	ConsolidationResult,
	Episode,
	EpisodeKey,
	EpisodeOutcome,
	IEpisodeReader,
	KnowledgeEntry,
} from "../types.js";
import { clampKnowledgeType, episodeKeyId } from "../types.js";
import { ContradictionScanner } from "./contradiction.js";
import { isDeterministicFailure, providerFailureClass } from "./errors.js";
import { ConsolidationLLM, formatEpisodes } from "./llm.js";
import type { ExtractedKnowledge } from "./llm.js";
import { Reconsolidator } from "./reconsolidate.js";
import type { SynthesisCallBudget } from "./reconsolidate.js";

/**
 * Maximum tokens for the episode content portion of an extractKnowledge prompt.
 * System prompt overhead is ~2K tokens; output budget is 32K tokens (LLM_MAX_OUTPUT_TOKENS).
 * In a 200K window this leaves 166K available, but we cap at 150K to give a safety margin
 * against token-counting imprecision (approxTokens uses chars/4, which underestimates
 * for non-ASCII content) and future system prompt growth.
 *
 * When a formatted chunk exceeds this limit, the chunk is split in half and each
 * half is processed independently. This is recursive — a single oversized episode
 * will ultimately be processed alone.
 */
const MAX_CHUNK_TOKENS = 150_000;

/**
 * How a chunk ended in processChunk():
 * - completed: every store that received entries succeeded; episodes are recorded.
 * - deferred:  stopped before extraction because a store was unavailable or its
 *              lock was held by another process. No LLM call was made; the episodes
 *              stay eligible for the next batch of the drain.
 * - blocked:   extraction ran, but a store was unavailable or its lock was held.
 *              Nothing was written. The episodes stay out of the rest of this drain,
 *              so the same extraction is not paid again. Not an attempt.
 * - transient: extraction or a store write failed for a retryable reason. The
 *              episodes stay out of the rest of this drain. Not an attempt.
 * - failed:    extraction or a store write threw. The episodes stay pending and
 *              their failed-attempt count is incremented.
 */
type ChunkOutcome =
	| "completed"
	| "deferred"
	| "blocked"
	| "transient"
	| "failed";

interface ChunkResult {
	outcome: ChunkOutcome;
	error?: string;
	/** Secret-free class of a transient extraction failure (see providerFailureClass). */
	providerFailure?: string;
	created: number;
	updated: number;
	conflictsDetected: number;
	conflictsResolved: number;
}

/** Thrown when another process holds a store's consolidation lock. The chunk is blocked, not failed. */
class StoreLockHeldError extends Error {}

/** Consolidation health as seen by this process (exposed through /status). */
interface ConsolidationOutcome {
	consecutiveFailures: number;
	lastError: string | null;
	lastErrorAt: number | null;
	lastSuccessAt: number | null;
}

type EmbeddedEntry = KnowledgeEntry & { embedding: number[] };

/**
 * Embedded entries of each store, loaded once per consolidate() batch.
 *
 * Every chunk used to reload the whole store (≈10–14 full loads per batch). Each
 * map is mutated in place as chunks insert, merge and supersede, which mirrors the
 * writes made through this batch. A store is dropped from the cache (and reloaded
 * by the next chunk) when a write is not mirrored exactly, e.g. a contradiction
 * merge clears the stored embedding, or when a chunk fails part-way.
 */
class StoreEntryCache {
	private readonly maps = new Map<
		IKnowledgeStore,
		Map<string, EmbeddedEntry>
	>();

	async get(store: IKnowledgeStore): Promise<Map<string, EmbeddedEntry>> {
		let entries = this.maps.get(store);
		if (!entries) {
			entries = new Map(
				(await store.getActiveEntriesWithEmbeddings()).map((e) => [e.id, e]),
			);
			this.maps.set(store, entries);
		}
		return entries;
	}

	invalidate(store: IKnowledgeStore): void {
		this.maps.delete(store);
	}
}

/**
 * The consolidation engine — the heart of the knowledge system.
 *
 * Orchestrates the full consolidation pipeline, delegating specialised work to:
 * - IEpisodeReader[]      — one PendingEpisodesReader draining the staging table
 * - ConsolidationLLM      — wraps all LLM calls (extract, merge, contradiction)
 * - Reconsolidator        — deduplicates extracted entries against existing knowledge
 * - ContradictionScanner  — detects and resolves contradictions in the mid-similarity band
 *
 * Models the human brain's sleep consolidation process:
 * 1. Read NEW episodes from pending_episodes (uploaded by the daemon)
 * 2. Load EXISTING knowledge (the current mental model)
 * 3. Extract new knowledge from episodes (what's worth remembering?)
 * 4. Reconsolidate — deduplicate/merge against existing knowledge
 * 5. Contradiction scan — detect and resolve conflicts in the mid-band
 * 6. Delete processed rows from pending_episodes (self-draining)
 * 7. After all readers: apply decay and generate embeddings
 */
export class ConsolidationEngine {
	private db: IKnowledgeStore;
	/** Server-local DB for staging tables (pending_episodes, consolidated_episode, etc.) */
	private serverStateDb: IServerStateDB;
	private activation: ActivationEngine;
	private readers: IEpisodeReader[];
	private llm: ConsolidationLLM;
	private reconsolidator: Reconsolidator;
	private contradictionScanner: ContradictionScanner;
	private domainRouter: DomainRouter | null;

	/**
	 * The stores runSynthesis() visits, from `writableStores`. Production passes every
	 * writable store, primary first then config order; the default is the primary plus
	 * the domain targets. Ripe clusters from earlier runs can sit in any of them, so all
	 * of them are visited, not only the stores written to in the latest run.
	 */
	private readonly writableStores: IKnowledgeStore[];

	/** Secret redactions applied during the current run, by kind (counts only). */
	private _runRedactions: Record<string, number> = {};
	/** Chunk outcomes of the current run, for the "llm" health component. */
	private _runProgress = {
		completedChunks: 0,
		transientChunks: 0,
		trailingTransientChunks: 0,
		providerFailure: undefined as string | undefined,
	};

	/**
	 * Concurrency guard — only one consolidation run at a time, regardless of
	 * whether it was triggered by the startup background loop or an API call.
	 * Lives here (not in the API closure) so both paths share the same flag.
	 *
	 * Use tryLock() / unlock() instead of mutating directly — this keeps external
	 * callers from accidentally bypassing or prematurely clearing the guard.
	 */
	private _isConsolidating = false;

	/** Cross-process lock file, when configured (server and CLI share it). */
	private readonly lockPath: string | undefined;
	/** Lock held by this process while it consolidates. */
	private processLock: LockHandle | null = null;
	/** Success/failure of recent consolidate() calls, for /status. */
	private outcome: ConsolidationOutcome = {
		consecutiveFailures: 0,
		lastError: null,
		lastErrorAt: null,
		lastSuccessAt: null,
	};

	get isConsolidating(): boolean {
		return this._isConsolidating;
	}

	/**
	 * Atomically claim the consolidation lock.
	 * Returns true if the lock was acquired (caller should proceed),
	 * false if another run is already in progress in this process or, when a
	 * lock path is configured, in another process (the server or the CLI).
	 *
	 * Synchronous on purpose (lock file creation is a sync syscall), so the claim
	 * is race-free under Bun's single-threaded event loop.
	 */
	tryLock(): boolean {
		if (this._isConsolidating) return false;
		if (this.lockPath !== undefined) {
			const lock = tryAcquireProcessLock(this.lockPath);
			if (lock === null) return false;
			this.processLock = lock;
		}
		this._isConsolidating = true;
		return true;
	}

	unlock(): void {
		this._isConsolidating = false;
		this.processLock?.release();
		this.processLock = null;
	}

	/** Live lock holder in another process, or null when the lock is free. */
	crossProcessLockHolder(): LockRecord | null {
		return this.lockPath === undefined ? null : lockHolder(this.lockPath);
	}

	/** Recent consolidate() outcomes, for /status. */
	consolidationOutcome(): ConsolidationOutcome {
		return { ...this.outcome };
	}

	/**
	 * @param db            Primary knowledge DB (for knowledge reads/writes and legacy compat).
	 * @param serverStateDb Server-local DB for staging tables (pending_episodes, etc.).
	 *                      Pass the same `db` for single-machine setups where one SQLite
	 *                      serves both roles. Pass a separate ServerStateDB in production.
	 * @param activation    ActivationEngine (provides shared EmbeddingClient)
	 * @param readers       Episode readers, one per source.
	 * @param domainRouter  Optional domain router for multi-store routing.
	 * @param options.lockPath  Cross-process consolidation lock file. Production passes
	 *                      consolidationLockPath(dataDir) so the server and the CLI never
	 *                      consolidate at the same time. Omit only in tests.
	 * @param options.writableStores  Every writable store visited by runSynthesis(). Production
	 *                      passes registry.writableStores(). Defaults to the primary store plus
	 *                      the domain router's domainStores() (the domain targets, which are
	 *                      writable by config validation), so a caller that only passes a router
	 *                      still synthesizes the domain stores it writes to, and never a read-only
	 *                      store the router merely knows about.
	 */
	constructor(
		db: IKnowledgeStore,
		serverStateDb: IServerStateDB,
		activation: ActivationEngine,
		readers: IEpisodeReader[] = [],
		domainRouter: DomainRouter | null = null,
		options: { lockPath?: string; writableStores?: IKnowledgeStore[] } = {},
	) {
		this.lockPath = options.lockPath;
		this.db = db;
		this.serverStateDb = serverStateDb;
		this.activation = activation;
		this.readers = readers;
		this.domainRouter = domainRouter;
		this.writableStores = options.writableStores ?? [
			...new Set([db, ...(domainRouter?.domainStores() ?? [])]),
		];
		this.llm = new ConsolidationLLM();
		this.reconsolidator = new Reconsolidator(
			db,
			activation.embeddings,
			this.llm,
		);
		this.contradictionScanner = new ContradictionScanner(this.llm);
	}

	/**
	 * Check how many sessions are pending consolidation without running it.
	 * Used at startup to decide whether to kick off a background consolidation.
	 * Aggregates across all active readers.
	 */
	async checkPending(): Promise<{
		pendingSessions: number;
		lastConsolidatedAt: number;
	}> {
		const state = await this.serverStateDb.getConsolidationState();
		// Query pending_episodes directly — no need for prepare() or countNewSessions()
		// which returns a conservative placeholder of 1 before prepare() has run.
		const pendingSessions = await this.serverStateDb.countPendingSessions();
		return { pendingSessions, lastConsolidatedAt: state.lastConsolidatedAt };
	}

	/**
	 * Public entry point. Delegates to _consolidate().
	 * `attempted` is the drain's set of episode keys to skip in later batches: the
	 * caller passes the same set to every batch (see consolidateSource).
	 *
	 * **Two-layer locking contract:**
	 *
	 * Layer 1 — Engine-level in-process lock (`tryLock` / `unlock`):
	 *   Owned by callers (index.ts drain loop, API server, CLI).
	 *   Prevents consolidate() and runSynthesis() from running concurrently
	 *   within the same process. Must be acquired *before* calling consolidate().
	 *
	 * Layer 2 — Per-store DB advisory lock (`tryAcquireConsolidationLock`):
	 *   Owned by consolidateExtractedToStore(). Acquired per store immediately
	 *   before writing to it and released in a finally block. Uses the database
	 *   OID as the lock key so it is config-name independent: any two processes
	 *   pointing at the same physical database share the same lock automatically.
	 *   Stores backed by different databases acquire independent locks and can
	 *   consolidate in parallel. Returns a skipped result for a store immediately
	 *   if another process holds its lock — never waits.
	 *
	 * `runSynthesis` is intentionally not wrapped in the DB advisory lock:
	 *   Synthesis uses reconsolidate() which deduplicates via embedding similarity,
	 *   making concurrent synthesis runs safe (they produce near-duplicate entries
	 *   that the next synthesis pass will cluster and merge). The in-process lock
	 *   (Layer 1) ensures synthesis and consolidation never overlap on the same instance.
	 */
	async consolidate(
		options: { attempted?: Set<string> } = {},
	): Promise<ConsolidationResult> {
		// Reset before the first await, so a throw from the state DB below cannot leave the
		// previous run's progress visible to the drain's finally block.
		this._runRedactions = {};
		this._runProgress = {
			completedChunks: 0,
			transientChunks: 0,
			trailingTransientChunks: 0,
			providerFailure: undefined,
		};
		try {
			const result = await this._consolidate(options.attempted ?? new Set());
			this.outcome.consecutiveFailures = 0;
			this.outcome.lastSuccessAt = Date.now();
			this.recordLlmHealth();
			return result;
		} catch (err) {
			this.outcome.consecutiveFailures++;
			this.outcome.lastErrorAt = Date.now();
			this.outcome.lastError = err instanceof Error ? err.message : String(err);
			throw err;
		}
	}

	/**
	 * A run that completed episodes is a success for the LLM provider. A run that
	 * only hit transient provider errors is a failing run. Runs with neither leave
	 * the streak as it is.
	 */
	private recordLlmHealth(): void {
		const progress = this._runProgress;
		if (progress.completedChunks > 0) {
			componentHealth.recordSuccess("llm");
		} else if (progress.transientChunks > 0) {
			componentHealth.recordFailure(
				"llm",
				progress.providerFailure ?? "provider call failed",
			);
		}
	}

	/**
	 * True when the most recent consolidate() call ends in a streak of transient provider
	 * errors: at least one chunk hit one after the last completed chunk. A run that
	 * completes a chunk after the errors clears it. Drains skip the synthesis pass then:
	 * a synthesis call that fails during a provider outage still marks its cluster
	 * as synthesized, which would burn the backlog without producing anything.
	 *
	 * A run without a provider signal (empty, or only deterministic failures and blocked
	 * chunks) reports false, so drains must check lastRunGaveProviderSignal() before
	 * taking this value over an earlier batch's result.
	 */
	lastRunProviderFailed(): boolean {
		return this._runProgress.trailingTransientChunks > 0;
	}

	/**
	 * True when the most recent consolidate() call got a signal from the provider: at
	 * least one chunk completed or hit a transient provider error. Deterministic failures
	 * and blocked chunks give no signal. False for an empty run.
	 */
	lastRunGaveProviderSignal(): boolean {
		return (
			this._runProgress.completedChunks + this._runProgress.transientChunks > 0
		);
	}

	/**
	 * Core consolidation logic. Called from consolidate().
	 *
	 * Per-source per-run steps:
	 * 1. Fetch candidate sessions since the source cursor
	 * 2. Load already-processed episode ranges for this source
	 * 3. Segment sessions into episodes, skipping already-processed ranges
	 * 4. For each chunk: extract → per-store lock → reconsolidate → contradiction scan → record episodes
	 * 5. Advance the source cursor past all fetched candidates
	 *
	 * After all sources:
	 * 6. Apply decay to all active entries
	 * 7. Generate embeddings for new/updated entries
	 */
	private async _consolidate(
		attempted: Set<string>,
	): Promise<ConsolidationResult> {
		const startTime = Date.now();
		const state = await this.serverStateDb.getConsolidationState();

		logger.log(
			`[consolidation] Starting. Last run: ${state.lastConsolidatedAt ? new Date(state.lastConsolidatedAt).toISOString() : "never"}`,
		);

		const entryCache = new StoreEntryCache();

		let totalSessionsProcessed = 0;
		let totalSegmentsProcessed = 0;
		let totalCreated = 0;
		let totalUpdated = 0;
		let totalConflictsDetected = 0;
		let totalConflictsResolved = 0;

		// Process each reader source independently with its own cursor.
		for (const reader of this.readers) {
			const sourceTotals = await this.consolidateSource(
				reader,
				attempted,
				entryCache,
			);
			totalSessionsProcessed += sourceTotals.sessionsProcessed;
			totalSegmentsProcessed += sourceTotals.segmentsProcessed;
			totalCreated += sourceTotals.entriesCreated;
			totalUpdated += sourceTotals.entriesUpdated;
			totalConflictsDetected += sourceTotals.conflictsDetected;
			totalConflictsResolved += sourceTotals.conflictsResolved;
		}

		const redactedTotal = totalRedactions(this._runRedactions);
		if (redactedTotal > 0) {
			logger.log(
				`[redact] consolidation: redacted ${redactedTotal} value(s) (${formatRedactionCounts(this._runRedactions)})`,
			);
		}

		if (totalSessionsProcessed === 0) {
			logger.log("[consolidation] No new sessions to process.");
		}

		// Generate embeddings for new entries across all writable stores.
		// ensureEmbeddings() fans out internally to this.activation.writableDbs.
		const embeddedCount = await this.activation.ensureEmbeddings();
		logger.log(
			`[consolidation] Generated embeddings for ${embeddedCount} entries.`,
		);

		// Seed embedding metadata for any store that has no metadata record yet
		// (e.g. first consolidation after a pre-v8 upgrade). Use every knowledge
		// store — to cover stores that may have received writes in prior runs but
		// never had metadata recorded.
		// Only seeds when metadata is absent — the model-change path is handled
		// by checkAndReEmbed(), which runs before consolidation starts (server
		// startup, the drain loops and the CLI).
		for (const store of this.knowledgeStores()) {
			if (!(await store.getEmbeddingMetadata())) {
				const sample = await store.getOneEntryWithEmbedding();
				if (sample) {
					await store.setEmbeddingMetadata(
						config.embedding.model,
						sample.embedding.length,
					);
					logger.log(
						`[embedding] Recorded embedding model: ${config.embedding.model} (${sample.embedding.length} dimensions).`,
					);
				}
			}
		}

		await this.serverStateDb.updateConsolidationState({
			lastConsolidatedAt: Date.now(),
			totalSessionsProcessed:
				state.totalSessionsProcessed + totalSessionsProcessed,
			totalEntriesCreated: state.totalEntriesCreated + totalCreated,
			totalEntriesUpdated: state.totalEntriesUpdated + totalUpdated,
		});

		const result: ConsolidationResult = {
			sessionsProcessed: totalSessionsProcessed,
			segmentsProcessed: totalSegmentsProcessed,
			entriesCreated: totalCreated,
			entriesUpdated: totalUpdated,
			conflictsDetected: totalConflictsDetected,
			conflictsResolved: totalConflictsResolved,
			duration: Date.now() - startTime,
		};

		logger.log(
			`[consolidation] Complete. ${result.sessionsProcessed} sessions (${result.segmentsProcessed} segments) -> ${result.entriesCreated} entries (${result.conflictsDetected} conflicts, ${result.conflictsResolved} resolved) in ${result.duration}ms`,
		);

		return result;
	}

	/**
	 * Run consolidation for a single source reader.
	 * Returns partial counts that the caller aggregates across all readers.
	 */
	private async consolidateSource(
		reader: IEpisodeReader,
		attempted: Set<string>,
		entryCache: StoreEntryCache,
	): Promise<{
		sessionsProcessed: number;
		segmentsProcessed: number;
		entriesCreated: number;
		entriesUpdated: number;
		conflictsDetected: number;
		conflictsResolved: number;
	}> {
		// pending_episodes is self-draining — pass 0 so all remaining rows are candidates.
		const afterMessageTimeCreated = 0;

		// 0. Optional async preparation step (PendingEpisodesReader pre-loads its
		//    candidate list from pending_episodes before the sync getCandidateSessions call).
		//    Wrapped in try/catch so a prepare() failure (e.g. DB unreachable)
		//    skips this source rather than aborting the entire consolidation run.
		if (reader.prepare) {
			try {
				await reader.prepare(
					afterMessageTimeCreated,
					(episode) =>
						attempted.has(episodeKeyId(episode)) ||
						this.isStoreUnavailable(episode.directory),
				);
			} catch (err) {
				logger.error(
					`[consolidation/${reader.source}] prepare() failed — skipping source this run:`,
					err,
				);
				return {
					sessionsProcessed: 0,
					segmentsProcessed: 0,
					entriesCreated: 0,
					entriesUpdated: 0,
					conflictsDetected: 0,
					conflictsResolved: 0,
				};
			}
		}

		// 1. Fetch candidate sessions from pending_episodes.
		//    Returns session IDs plus the max message timestamp per session,
		//    ordered by max message time ASC for deterministic batching.
		const candidateSessions = reader.getCandidateSessions(
			afterMessageTimeCreated,
			config.consolidation.maxSessionsPerRun,
		);

		if (candidateSessions.length === 0) {
			return {
				sessionsProcessed: 0,
				segmentsProcessed: 0,
				entriesCreated: 0,
				entriesUpdated: 0,
				conflictsDetected: 0,
				conflictsResolved: 0,
			};
		}

		const candidateIds = candidateSessions.map((s) => s.id);

		// 2. Load already-processed episode ranges for these sessions (all sources).
		const processedRanges =
			await this.serverStateDb.getProcessedEpisodeRanges(candidateIds);

		// 3. Segment sessions into episodes, skipping already-processed ranges.
		//    Wrapped in try/catch so a reader failure (e.g. corrupt JSONL file)
		//    skips this source rather than aborting the entire consolidation run.
		let episodes: ReturnType<typeof reader.getNewEpisodes>;
		try {
			episodes = reader.getNewEpisodes(candidateIds, processedRanges);
		} catch (err) {
			logger.error(
				`[consolidation/${reader.source}] getNewEpisodes failed — skipping source this run:`,
				err,
			);
			return {
				sessionsProcessed: 0,
				segmentsProcessed: 0,
				entriesCreated: 0,
				entriesUpdated: 0,
				conflictsDetected: 0,
				conflictsResolved: 0,
			};
		}

		// Count unique sessions that produced at least one new episode
		const uniqueSessionIds = new Set(episodes.map((e) => e.sessionId));

		// Directly classify each skipped session rather than computing by subtraction
		// (subtraction can go negative for partially-processed sessions that still have new episodes).
		let alreadyDone = 0; // had prior episodes recorded, nothing new
		let tooFew = 0; // no prior episodes, didn't pass minSessionMessages filter
		for (const id of candidateIds) {
			if (uniqueSessionIds.has(id)) continue; // produced new episodes — not skipped
			if (processedRanges.has(id)) {
				alreadyDone++; // some episodes were previously recorded; no new tail
			} else {
				tooFew++; // never produced episodes — below minSessionMessages
			}
		}

		logger.log(
			`[consolidation/${reader.source}] Found ${episodes.length} episodes from ${uniqueSessionIds.size} sessions` +
				` (${tooFew} skipped — too few messages, ${alreadyDone} skipped — already processed).`,
		);

		// 4. Process episodes in chunks
		let totalCreated = 0;
		let totalUpdated = 0;
		let totalConflictsDetected = 0;
		let totalConflictsResolved = 0;

		const outcome: EpisodeOutcome = { completed: [], failed: [] };

		// Secrets are scrubbed before an episode can reach an extraction prompt,
		// whatever the reader staged. An episode that cannot be scrubbed fails closed:
		// it is not sent to the LLM, and it counts as an attempt.
		const scrubbed: Episode[] = [];
		for (const episode of episodes) {
			try {
				scrubbed.push(this.scrubEpisode(episode));
			} catch (err) {
				attempted.add(episodeKeyId(episode));
				outcome.failed.push({
					episode,
					error: `redaction failed; episode not sent to the LLM: ${err instanceof Error ? err.message : String(err)}`,
				});
			}
		}

		const chunkSize = config.consolidation.chunkSize;

		// Group episodes by domain when domain routing is configured so all
		// episodes in a chunk share the same domain context. Without grouping,
		// a chunk spanning multiple project directories would use chunk[0].directory
		// as the domain hint for all entries — likely misrouting entries from the
		// other directories. When no domain router is configured, episodes are
		// processed in their original order (single-store mode).
		const episodeGroups: (typeof scrubbed)[] = this.domainRouter
			? groupByDomain(scrubbed, this.domainRouter)
			: [scrubbed];

		// Flatten groups into a single ordered sequence of chunks, preserving
		// within-group ordering while ensuring cross-domain episodes don't mix.
		const chunks: (typeof episodes)[] = [];
		for (const group of episodeGroups) {
			for (let i = 0; i < group.length; i += chunkSize) {
				chunks.push(group.slice(i, i + chunkSize));
			}
		}

		const completedSessionIds = new Set<string>();

		for (let ci = 0; ci < chunks.length; ci++) {
			// Another process took over consolidate.lock: stop before writing anything more.
			if (this.processLock?.lost) {
				throw new Error(
					"consolidate.lock was taken over by another process; this run stopped",
				);
			}
			const chunk = chunks[ci];
			const chunkLabel = `${ci + 1}/${chunks.length}`;
			const episodeTitles = [...new Set(chunk.map((ep) => ep.sessionTitle))]
				.map((t) => `"${t.length > 40 ? `${t.slice(0, 40)}…` : t}"`)
				.join(", ");

			logger.log(
				`[consolidation/${reader.source}] Chunk ${chunkLabel} (${chunk.length} episodes)`,
			);
			logger.debug(
				`[consolidation/${reader.source}] Chunk ${chunkLabel} session titles: ${episodeTitles}`,
			);

			// Use the first episode's source as the log label — all episodes in a
			// domain-grouped chunk share the same original source.
			const runs = await this.processChunkIsolatingFailures(
				chunk[0]?.source ?? reader.source,
				chunk,
				entryCache,
			);
			for (const { episodes, result } of runs) {
				totalCreated += result.created;
				totalUpdated += result.updated;
				totalConflictsDetected += result.conflictsDetected;
				totalConflictsResolved += result.conflictsResolved;

				const keys: EpisodeKey[] = episodes.map((ep) => ({
					source: ep.source,
					sessionId: ep.sessionId,
					startMessageId: ep.startMessageId,
					endMessageId: ep.endMessageId,
				}));
				// Episodes that failed, hit a transient error, or were blocked after
				// extraction stay out of later batches of this drain. A blocked chunk (a
				// store unavailable or locked once extraction had run) would otherwise pay
				// for the same extraction again. Only "failed" counts as an attempt. A
				// deferral before extraction (store locked or unavailable) stays eligible.
				if (result.outcome === "completed") {
					this._runProgress.completedChunks++;
					this._runProgress.trailingTransientChunks = 0;
					outcome.completed.push(...keys);
					for (const ep of episodes) completedSessionIds.add(ep.sessionId);
				} else if (result.outcome === "failed") {
					for (const key of keys) attempted.add(episodeKeyId(key));
					const error = result.error ?? "unknown error";
					for (const episode of keys) outcome.failed.push({ episode, error });
				} else if (result.outcome === "transient") {
					for (const key of keys) attempted.add(episodeKeyId(key));
					if (result.providerFailure !== undefined) {
						this._runProgress.transientChunks++;
						this._runProgress.trailingTransientChunks++;
						this._runProgress.providerFailure = result.providerFailure;
					}
				} else if (result.outcome === "blocked") {
					for (const key of keys) attempted.add(episodeKeyId(key));
				}
			}
		}

		// Episodes consolidated in an earlier run can still have pending rows (e.g. a
		// crash between recordEpisode and the row delete). They are done; clean them up.
		for (const [sessionId, ranges] of processedRanges) {
			for (const range of ranges) {
				outcome.completed.push({
					source: range.source,
					sessionId,
					startMessageId: range.startMessageId,
					endMessageId: range.endMessageId,
				});
			}
		}

		// Post-consolidation hook: PendingEpisodesReader deletes completed rows,
		// counts failed attempts, and leaves deferred rows for the next run.
		if (reader.afterConsolidated) {
			await reader.afterConsolidated(outcome);
		}

		return {
			// Sessions with at least one episode completed this run. This is the drain
			// loops' progress signal: 0 means nothing was settled, so they stop rather
			// than re-running deferred or failing work indefinitely.
			sessionsProcessed: completedSessionIds.size,
			segmentsProcessed: episodes.length,
			entriesCreated: totalCreated,
			entriesUpdated: totalUpdated,
			conflictsDetected: totalConflictsDetected,
			conflictsResolved: totalConflictsResolved,
		};
	}

	/**
	 * Scrub secrets from text before it is stored or sent to an LLM.
	 * Counts accumulate in `_runRedactions` and are logged once per run.
	 */
	private redactRunText(text: string): string {
		const result = redactSecrets(text);
		for (const [kind, n] of Object.entries(result.counts)) {
			this._runRedactions[kind] = (this._runRedactions[kind] ?? 0) + n;
		}
		return result.text;
	}

	/** Scrub every free-text field of an episode. Throws when a field cannot be scrubbed. */
	private scrubEpisode(episode: Episode): Episode {
		return {
			...episode,
			content: this.redactRunText(episode.content),
			sessionTitle: this.redactRunText(episode.sessionTitle),
			projectName: this.redactRunText(episode.projectName),
			directory: this.redactRunText(episode.directory),
		};
	}

	/**
	 * Process a chunk. When a multi-episode chunk fails deterministically, its
	 * episodes are retried one at a time, so one bad episode cannot dead-letter its
	 * healthy neighbours. Only an episode that also fails alone is reported as
	 * failed. The multi-episode pass is reported with no episodes and zero counts:
	 * the single-episode runs redo its work (reconsolidate dedups).
	 */
	private async processChunkIsolatingFailures(
		source: string,
		chunk: Episode[],
		entryCache: StoreEntryCache,
	): Promise<Array<{ episodes: Episode[]; result: ChunkResult }>> {
		const result = await this.processChunk(source, chunk, entryCache);
		if (result.outcome !== "failed" || chunk.length === 1) {
			return [{ episodes: chunk, result }];
		}
		logger.warn(
			`[consolidation/${source}] Chunk of ${chunk.length} episodes failed — retrying each episode alone to isolate the failing one.`,
		);
		const runs: Array<{ episodes: Episode[]; result: ChunkResult }> = [
			{
				episodes: [],
				result: {
					...result,
					created: 0,
					updated: 0,
					conflictsDetected: 0,
					conflictsResolved: 0,
				},
			},
		];
		for (const episode of chunk) {
			const single = await this.processChunk(source, [episode], entryCache);
			runs.push({ episodes: [episode], result: single });
		}
		return runs;
	}

	/**
	 * Process a single chunk of episodes through the two-pass pipeline:
	 *
	 * Pass 1 — Extract: call the LLM to extract knowledge entries from the episodes.
	 *   Token budget is checked here; oversized chunks are split and processed
	 *   recursively. This pass is pure LLM I/O — no DB reads or writes. A failure
	 *   here fails the chunk instead of throwing, so later chunks still run.
	 *
	 * Pass 2 — Dispatch per store: group the extracted entries by their resolved
	 *   domain store, then for each store:
	 *     a. Load `entriesMap` ONCE from that store (not once per recursive leaf).
	 *     b. Reconsolidate all entries for that store (dedup/merge against existing).
	 *     c. Contradiction scan within-store only (domain isolation by design).
	 *
	 * Outcome (see ChunkOutcome): the chunk is "completed" only when every store
	 * that received entries succeeded. Only then are its episodes recorded in
	 * consolidated_episode. A failed store makes the chunk "failed"; a store whose
	 * lock was held, or an unavailable domain store, makes it "blocked". Neither
	 * records anything, so the pending rows stay for the next run. Re-extraction
	 * dedups against what was already written, because reconsolidate() is
	 * idempotent via embedding similarity.
	 *
	 * The outcome depends only on the stores the chunk's entries were written to,
	 * not on each episode's own directory. An episode whose entries all landed in
	 * another store therefore completes instead of being re-extracted forever.
	 */
	private async processChunk(
		source: string,
		chunk: ReturnType<IEpisodeReader["getNewEpisodes"]>,
		entryCache: StoreEntryCache,
	): Promise<ChunkResult> {
		const none = {
			created: 0,
			updated: 0,
			conflictsDetected: 0,
			conflictsResolved: 0,
		};
		if (chunk.length === 0) return { outcome: "completed", ...none };

		// ── Pass 1: Extract ──────────────────────────────────────────────────────
		// Domain routing: use the first episode's directory as the domain hint for
		// the extraction prompt. Episodes in a chunk share the same domain because
		// consolidateSource() groups them by domain before chunking.
		const chunkDirectory = chunk[0]?.directory ?? "";
		const domainResolution = this.domainRouter?.resolve(chunkDirectory) ?? null;

		// If the default store for this chunk's domain is unavailable, skip the whole
		// chunk before any LLM or DB work. Episodes remain in pending_episodes and
		// will be retried on the next consolidation run when the store may be back.
		if (domainResolution?.storeUnavailable) {
			logger.warn(
				`[consolidation/${source}] Skipping chunk — target store for domain "${domainResolution.domainId}" is unavailable. Episodes will be retried on next run.`,
			);
			return { outcome: "deferred", ...none };
		}

		// Check the lock before paying for LLM extraction: if another process holds the
		// default store's lock, the write phase would defer this chunk anyway.
		if (!(await this.storeLockIsFree(domainResolution?.store ?? this.db))) {
			logger.log(
				`[consolidation/${source}] Deferring chunk — store consolidation lock held by another process; no extraction run.`,
			);
			return { outcome: "deferred", ...none };
		}

		let extracted: ExtractedKnowledge[];
		try {
			extracted = await this.extractFromChunk(source, chunk, domainResolution);
		} catch (err) {
			logger.error(
				`[consolidation/${source}] Extraction failed for a chunk of ${chunk.length} episodes — episodes kept for retry:`,
				err,
			);
			const deterministic = isDeterministicFailure(err);
			return {
				outcome: deterministic ? "failed" : "transient",
				error: `extraction failed: ${err instanceof Error ? err.message : String(err)}`,
				...(deterministic
					? {}
					: { providerFailure: providerFailureClass(err) }),
				...none,
			};
		}

		extracted = extracted.map((entry) => ({
			...entry,
			content: this.redactRunText(entry.content),
		}));

		// ── Pass 2: Dispatch per store ───────────────────────────────────────────
		// Group extracted entries by their resolved target store. Each entry may have
		// been assigned a different domain by the LLM — group them now so we load
		// entriesMap once per store rather than once per entry (or per recursive leaf).
		const { groups: storeGroups, unavailableDomain } =
			this.groupExtractedByStore(extracted, domainResolution);
		if (unavailableDomain !== undefined) {
			// Writing these entries to another store would move them across a domain
			// boundary, so nothing is written and the chunk waits for a later run.
			logger.warn(
				`[consolidation/${source}] Deferring chunk — store for domain "${unavailableDomain}" is unavailable; nothing written, episodes kept for retry.`,
			);
			return { outcome: "blocked", ...none };
		}

		// Use the max message time of the chunk as the session timestamp for new entries.
		const reduced = chunk.reduce(
			(max, e) => Math.max(max, e.maxMessageTime),
			Number.NEGATIVE_INFINITY,
		);
		const chunkSessionTimestamp = Number.isFinite(reduced)
			? reduced
			: Date.now();
		const sessionIds = [...new Set(chunk.map((e) => e.sessionId))];

		// Per-store consolidation runs concurrently — each store has independent state:
		// its own DB connection, its own entriesMap, its own contradictionCandidates.
		// There is no shared mutable state between stores within a single process.
		// Each store acquires its own per-DB advisory lock inside consolidateExtractedToStore(),
		// so stores backed by different databases run fully in parallel while stores
		// backed by the same database are serialized correctly across processes.
		//
		// Promise.allSettled (not Promise.all) so a failure in one store does not
		// abort the others mid-flight. Each store's result is inspected independently.
		const settled = await Promise.allSettled(
			[...storeGroups.entries()].map(([store, entriesForStore]) =>
				this.consolidateExtractedToStore(
					source,
					store,
					entriesForStore,
					sessionIds,
					chunkSessionTimestamp,
					entryCache,
				).then((counts) => ({ counts })),
			),
		);

		let chunkCreated = 0;
		let chunkUpdated = 0;
		let chunkConflictsDetected = 0;
		let chunkConflictsResolved = 0;
		let deferred = false;
		let failure: string | undefined;
		let transientFailure: string | undefined;

		for (const result of settled) {
			if (result.status === "fulfilled") {
				const { counts } = result.value;
				chunkCreated += counts.created;
				chunkUpdated += counts.updated;
				chunkConflictsDetected += counts.conflictsDetected;
				chunkConflictsResolved += counts.conflictsResolved;
			} else if (result.reason instanceof StoreLockHeldError) {
				deferred = true;
			} else {
				const reason =
					result.reason instanceof Error
						? result.reason.message
						: String(result.reason);
				if (isDeterministicFailure(result.reason)) {
					failure ??= `store write failed: ${reason}`;
				} else {
					transientFailure ??= `store write failed (transient): ${reason}`;
				}
				logger.error(
					`[consolidation/${source}] Store consolidation failed — episodes kept for retry:`,
					result.reason,
				);
			}
		}

		let outcome: ChunkOutcome = "completed";
		if (failure !== undefined) outcome = "failed";
		else if (transientFailure !== undefined) outcome = "transient";
		else if (deferred) outcome = "blocked";

		if (outcome === "completed") {
			// Only reached when every store that received entries succeeded, or when
			// extraction produced no entries at all (nothing to fail).
			const entriesPerEp = Math.round(
				(chunkCreated + chunkUpdated) / Math.max(chunk.length, 1),
			);
			for (const ep of chunk) {
				await this.serverStateDb.recordEpisode(
					ep.source,
					ep.sessionId,
					ep.startMessageId,
					ep.endMessageId,
					ep.contentType,
					entriesPerEp,
				);
			}
		}

		return {
			outcome,
			error: failure,
			created: chunkCreated,
			updated: chunkUpdated,
			conflictsDetected: chunkConflictsDetected,
			conflictsResolved: chunkConflictsResolved,
		};
	}

	/** Whether the store's consolidation lock is free right now (checked, not held). */
	private async storeLockIsFree(store: IKnowledgeStore): Promise<boolean> {
		if (!(await store.tryAcquireConsolidationLock())) return false;
		await store.releaseConsolidationLock();
		return true;
	}

	/** True when the episode's target store is unavailable; its rows wait for a later run. */
	private isStoreUnavailable(directory: string): boolean {
		return this.domainRouter?.resolve(directory).storeUnavailable ?? false;
	}

	/**
	 * Pass 1: extract knowledge entries from a chunk of episodes via LLM.
	 *
	 * Handles the token budget recursively — if the formatted chunk exceeds
	 * MAX_CHUNK_TOKENS the chunk is split in half and both halves are extracted
	 * independently, then their results are merged. A single oversized episode is
	 * processed alone (the LLM call may fail with a context-length error in that case).
	 *
	 * Returns all extracted entries with their LLM-assigned domain field, ready for
	 * Pass 2 to dispatch to the correct store.
	 */
	private async extractFromChunk(
		source: string,
		chunk: ReturnType<IEpisodeReader["getNewEpisodes"]>,
		domainResolution: DomainResolution | null,
	): Promise<ExtractedKnowledge[]> {
		const chunkSummary = formatEpisodes(chunk);
		const chunkTokens = approxTokens(chunkSummary);

		if (chunkTokens > MAX_CHUNK_TOKENS && chunk.length > 1) {
			logger.log(
				`[consolidation/${source}] Chunk too large (~${chunkTokens} tokens, limit ${MAX_CHUNK_TOKENS}) — splitting ${chunk.length} episodes into two halves.`,
			);
			const mid = Math.ceil(chunk.length / 2);
			const left = await this.extractFromChunk(
				source,
				chunk.slice(0, mid),
				domainResolution,
			);
			const right = await this.extractFromChunk(
				source,
				chunk.slice(mid),
				domainResolution,
			);
			return [...left, ...right];
		}

		if (chunkTokens > MAX_CHUNK_TOKENS) {
			logger.warn(
				`[consolidation/${source}] Single episode exceeds token limit (~${chunkTokens} tokens, limit ${MAX_CHUNK_TOKENS}) — processing alone.`,
			);
		}

		const extractStart = Date.now();
		const extracted = await this.llm.extractKnowledge(
			chunkSummary,
			domainResolution?.domainContext ?? undefined,
		);
		logger.log(
			`[consolidation/${source}] Extracted ${extracted.length} entries in ${((Date.now() - extractStart) / 1000).toFixed(1)}s.`,
		);
		return extracted;
	}

	/**
	 * Group extracted entries by their resolved target store.
	 *
	 * An entry's LLM-chosen domain is honoured only when it names a configured domain.
	 * Entries without one use the chunk's path-based default store. An entry whose
	 * chosen domain is configured but whose store is unavailable is never written to
	 * another store: the function reports that domain as `unavailableDomain`, and the
	 * caller defers the whole chunk so it is retried later.
	 */
	private groupExtractedByStore(
		extracted: ExtractedKnowledge[],
		domainResolution: DomainResolution | null,
	): {
		groups: Map<IKnowledgeStore, ExtractedKnowledge[]>;
		unavailableDomain?: string;
	} {
		const groups = new Map<IKnowledgeStore, ExtractedKnowledge[]>();
		const domainRouter = this.domainRouter;
		let unavailableDomain: string | undefined;

		for (const entry of extracted) {
			let targetStore: IKnowledgeStore;
			if (domainResolution && domainRouter) {
				const choice = domainRouter.resolveEntryDomain(entry.domain);
				if (choice.status === "unavailable") {
					unavailableDomain ??= choice.domainId;
					continue;
				}
				targetStore =
					choice.status === "ok" ? choice.store : domainResolution.store;
			} else {
				targetStore = this.db;
			}

			let group = groups.get(targetStore);
			if (!group) {
				group = [];
				groups.set(targetStore, group);
			}
			group.push(entry);
		}

		return { groups, unavailableDomain };
	}

	/**
	 * Pass 2: reconsolidate a batch of extracted entries into a single target store.
	 *
	 * All entries in this batch belong to the same store — groupExtractedByStore()
	 * guarantees this. Benefits over the old interleaved approach:
	 *
	 * - getActiveEntriesWithEmbeddings() is called ONCE for this store regardless
	 *   of how many recursive bisections happened in Pass 1.
	 * - entriesMap is shared across all entries in the batch, so within-store
	 *   cross-entry dedup works correctly for this entire call.
	 * - Contradiction scanning is trivially within-store — no filtering needed.
	 * - The store is explicit in the call signature, not inferred mid-callback.
	 */
	private async consolidateExtractedToStore(
		source: string,
		store: IKnowledgeStore,
		entries: ExtractedKnowledge[],
		sessionIds: string[],
		chunkSessionTimestamp: number,
		entryCache: StoreEntryCache,
	): Promise<{
		created: number;
		updated: number;
		conflictsDetected: number;
		conflictsResolved: number;
	}> {
		if (entries.length === 0) {
			return {
				created: 0,
				updated: 0,
				conflictsDetected: 0,
				conflictsResolved: 0,
			};
		}

		// Acquire the per-store DB advisory lock before reading or writing.
		// This serializes consolidation across different processes that share the
		// same physical database. The lock key is the database OID, so it is
		// config-name independent. Stores backed by different databases acquire
		// independent locks and run concurrently via Promise.allSettled above.
		// If another process holds the lock, skip this store for this run —
		// episodes remain in pending_episodes and are retried on the next run.
		const lockAcquired = await store.tryAcquireConsolidationLock();
		if (!lockAcquired) {
			logger.log(
				`[consolidation/${source}] Skipping store — consolidation lock held by another process. Episodes will be retried.`,
			);
			// Typed so processChunk blocks this store (retry later, no attempt
			// counted) instead of treating it as a failed write.
			throw new StoreLockHeldError(
				"consolidation lock held by another process",
			);
		}

		// True once the cached map provably matches the store; otherwise the cache
		// entry is dropped so the next chunk reloads it.
		let mapMirrorsStore = false;
		try {
			// entriesMap is shared across the batch (see StoreEntryCache) and mutated
			// in place as inserts/updates happen so that later entries deduplicate
			// against earlier ones.
			const entriesMap = await entryCache.get(store);

			let created = 0;
			let updated = 0;
			// Track IDs written to this store — eligible for within-store contradiction scan.
			const contradictionCandidates = new Set<string>();

			// ── Phase A: embed all entries and classify as novel vs candidate ──────────
			// Embed all entries concurrently. Use individual embed() calls via Promise.all
			// rather than embedBatch() so test mocks on embed() continue to work correctly.
			// In production, embed() calls are pipelined by the HTTP client anyway.
			const embeddings = await Promise.all(
				entries.map((e) =>
					this.activation.embeddings.embed(
						formatEmbeddingText(e.type, e.content, e.topics ?? []),
					),
				),
			);

			// For each entry, find its nearest existing entry. Classify as:
			// - novel: similarity below reconsolidationThreshold → insert directly
			// - candidate: similarity above threshold → needs decideMerge
			type EntryWithEmbedding = {
				entry: ExtractedKnowledge;
				embedding: number[];
				nearestEntry: (KnowledgeEntry & { embedding: number[] }) | null;
				nearestSimilarity: number;
			};
			type CandidateEntry = EntryWithEmbedding & {
				nearestEntry: KnowledgeEntry & { embedding: number[] };
			};
			const classified: EntryWithEmbedding[] = entries.map((entry, i) => {
				const embedding = embeddings[i];
				let nearestEntry: (KnowledgeEntry & { embedding: number[] }) | null =
					null;
				let nearestSimilarity = 0;
				for (const existing of entriesMap.values()) {
					const sim = cosineSimilarity(embedding, existing.embedding);
					if (sim > nearestSimilarity) {
						nearestSimilarity = sim;
						nearestEntry = existing;
					}
				}
				return { entry, embedding, nearestEntry, nearestSimilarity };
			});

			const novel = classified.filter(
				(c) =>
					!c.nearestEntry ||
					c.nearestSimilarity < config.consolidation.reconsolidationThreshold,
			);
			const candidates = classified.filter(
				(c): c is CandidateEntry =>
					!!c.nearestEntry &&
					c.nearestSimilarity >= config.consolidation.reconsolidationThreshold,
			);

			// ── Phase B: insert novel entries first, then re-classify candidates ─────────
			// Novel entries are inserted before batch-deciding candidates. This preserves
			// the within-chunk dedup invariant: after inserting a novel entry it becomes
			// visible in entriesMap, so a subsequent candidate entry that closely matches
			// it will be correctly identified as a candidate (not novel) after re-classification.
			// This matches the old sequential path where entriesMap was updated between entries.
			const applyInsert = async (c: EntryWithEmbedding) => {
				try {
					const inserted = await this.reconsolidator.insertNewEntry(
						c.entry,
						sessionIds,
						c.embedding,
						chunkSessionTimestamp,
						store,
					);
					created++;
					contradictionCandidates.add(inserted.id);
					logger.debug(
						`[consolidation/${source}] + insert [${inserted.type}] ${c.entry.domain ? `domain:${c.entry.domain} ` : ""}${JSON.stringify(inserted.content)}`,
					);
					if (inserted.embedding) {
						entriesMap.set(
							inserted.id,
							inserted as KnowledgeEntry & { embedding: number[] },
						);
					}
				} catch (err) {
					logger.error(
						`[consolidation/${source}] Failed to insert novel entry (${c.entry.type}) — skipping:`,
						err,
					);
				}
			};

			for (const c of novel) {
				await applyInsert(c);
			}

			// Re-classify candidates against the updated entriesMap (which now includes
			// newly-inserted novel entries). Candidates whose nearest match was below
			// threshold but now has a newly-inserted near-duplicate become candidates again.
			const reclassifiedCandidates = candidates.map((c) => {
				let nearestEntry: CandidateEntry["nearestEntry"] = c.nearestEntry;
				let nearestSimilarity = c.nearestSimilarity;
				for (const existing of entriesMap.values()) {
					if (c.nearestEntry && existing.id === c.nearestEntry.id) continue; // already checked
					const sim = cosineSimilarity(c.embedding, existing.embedding);
					if (sim > nearestSimilarity) {
						nearestSimilarity = sim;
						nearestEntry = existing;
					}
				}
				return { ...c, nearestEntry, nearestSimilarity };
			});

			// ── Phase C: batch decideMerge for all candidates in one LLM call ──────────
			// Skip entirely when there are no candidates — avoids an unnecessary LLM call
			// and makes the "novel path, no LLM call" invariant observable in tests.
			const mergeDecisions: import("./llm.js").MergeDecision[] = [];
			if (reclassifiedCandidates.length > 0) {
				const mergeStart = Date.now();
				mergeDecisions.push(
					...(await this.llm.batchDecideMerge(
						reclassifiedCandidates.map((c) => ({
							existing: {
								content: c.nearestEntry.content,
								type: c.nearestEntry.type,
								topics: c.nearestEntry.topics,
								confidence: c.nearestEntry.confidence,
							},
							extracted: {
								content: c.entry.content,
								type: c.entry.type,
								topics: c.entry.topics || [],
								confidence: c.entry.confidence,
							},
						})),
					)),
				);
				logger.log(
					`[consolidation/${source}] batchDecideMerge: ${reclassifiedCandidates.length} candidates → ${((Date.now() - mergeStart) / 1000).toFixed(1)}s`,
				);
			}

			// ── Phase D: apply candidate decisions sequentially ──────────────────────────
			for (let i = 0; i < reclassifiedCandidates.length; i++) {
				const c = reclassifiedCandidates[i];
				const decision = mergeDecisions[i];
				const nearest = c.nearestEntry;
				try {
					logger.debug(
						`[consolidation/${source}] Reconsolidation candidate (sim=${c.nearestSimilarity.toFixed(3)}): ${JSON.stringify(c.entry.content)} vs ${JSON.stringify(nearest.content)}`,
					);
					switch (decision.action) {
						case "keep": {
							await store.reinforceObservation(nearest.id);
							logger.debug(
								`[consolidation/${source}] Keep existing (reinforced): ${JSON.stringify(nearest.content)}`,
							);
							break;
						}
						case "update":
						case "replace": {
							const safeType = clampKnowledgeType(decision.type);
							const content = this.redactRunText(decision.content);
							const mergeUpdates = {
								content,
								type: safeType,
								topics: decision.topics,
								confidence: Math.max(0, Math.min(1, decision.confidence)),
								additionalSources: sessionIds,
							};
							const freshEmbedding = await this.activation.embeddings.embed(
								formatEmbeddingText(safeType, content, decision.topics ?? []),
							);
							const merged = await store.mergeEntry(
								nearest.id,
								mergeUpdates,
								freshEmbedding,
							);
							if (!merged) {
								// The target was deleted after it was chosen. Keep the extracted
								// knowledge as a new entry; the stale id must not stay in the cache.
								entriesMap.delete(nearest.id);
								await applyInsert(c);
								break;
							}
							logger.debug(
								`[consolidation/${source}] ${decision.action === "update" ? "Updated" : "Replaced"}: ${JSON.stringify(nearest.content)} → ${JSON.stringify(content)}`,
							);
							updated++;
							// Only a changed entry needs a contradiction check. An update that
							// keeps the same content, type and topics was already checked.
							const unchanged =
								decision.content === nearest.content &&
								safeType === nearest.type &&
								JSON.stringify(decision.topics ?? []) ===
									JSON.stringify(nearest.topics ?? []);
							if (!unchanged) contradictionCandidates.add(nearest.id);
							const existingCached = entriesMap.get(nearest.id);
							if (existingCached) {
								entriesMap.set(nearest.id, {
									...existingCached,
									content,
									type: safeType as KnowledgeEntry["type"],
									topics: decision.topics,
									confidence: mergeUpdates.confidence,
									embedding: freshEmbedding,
								});
							}
							break;
						}
						case "insert": {
							await applyInsert(c);
							break;
						}
					}
				} catch (err) {
					logger.error(
						`[consolidation/${source}] Failed to apply merge decision for an extracted entry (${c.entry.type}) — skipping:`,
						err,
					);
				}
			}

			// Contradiction scan — within-store only by construction (all entries in this
			// batch were routed to `store` by groupExtractedByStore). No filtering needed.
			const contradictions = await this.contradictionScanner.scan(
				store,
				entriesMap,
				contradictionCandidates,
			);
			// A resolved contradiction can rewrite a stored entry in a way the map does
			// not mirror (a merge clears the winner's embedding), so reload next time.
			mapMirrorsStore = contradictions.detected === 0;

			return {
				created,
				updated,
				conflictsDetected: contradictions.detected,
				conflictsResolved: contradictions.resolved,
			};
		} finally {
			if (!mapMirrorsStore) entryCache.invalidate(store);
			await store.releaseConsolidationLock();
		}
	}

	/**
	 * Every knowledge store consolidation writes to: the primary store plus the
	 * domain stores known to the router.
	 *
	 * NOTE: derived from domainRouter.allStores() (available stores registered with
	 * the router), while activation.writableDbs is derived from registry.writableStores()
	 * (all writable stores). Both exclude unavailable stores and should be equivalent in
	 * practice — but they are two independent derivation paths. If filtering logic
	 * changes in either, keep them in sync.
	 */
	private knowledgeStores(): Set<IKnowledgeStore> {
		return this.domainRouter
			? new Set([this.db, ...this.domainRouter.allStores()])
			: new Set([this.db]);
	}

	/**
	 * Apply strength decay to every knowledge store: archive entries whose strength
	 * fell below the threshold, and tombstone long-archived ones. Run on its own
	 * schedule (daily, see runDecay callers in index.ts), not per consolidation batch.
	 * Returns the number of entries that were archived.
	 */
	async runDecay(): Promise<number> {
		let archived = 0;
		for (const store of this.knowledgeStores()) {
			archived += await this.applyDecay(store);
		}
		return archived;
	}

	/**
	 * Apply decay to all active entries of one store.
	 * Returns the number of entries that were archived.
	 */
	private async applyDecay(db: IKnowledgeStore): Promise<number> {
		// Include conflicted entries — their strength must continue aging.
		// A conflicted entry whose strength falls to zero is effectively forgotten
		// regardless of the conflict, and should still be archived.
		// Single query avoids the TOCTOU window of two separate status queries.
		const entries = await db.getActiveAndConflictedEntries();
		let archived = 0;

		for (const entry of entries) {
			const newStrength = computeStrength(entry);

			// Strength is computed on read, so only archival writes it back. Entries that
			// stay above the threshold cost no write.
			if (newStrength < config.decay.archiveThreshold) {
				await db.updateEntry(entry.id, {
					status: "archived",
					strength: newStrength,
				});
				archived++;
				logger.debug(
					`[decay] Archived: ${JSON.stringify(entry.content)} (strength: ${newStrength.toFixed(3)})`,
				);
			}
		}

		// Tombstone long-archived entries
		const archivedEntries = await db.getEntriesByStatus("archived");
		const tombstoneThreshold =
			Date.now() - config.decay.tombstoneAfterDays * 24 * 60 * 60 * 1000;

		for (const entry of archivedEntries) {
			if (entry.updatedAt < tombstoneThreshold) {
				await db.updateEntry(entry.id, { status: "tombstoned" });
				logger.debug(
					`[decay] Tombstoned: ${JSON.stringify(entry.content)} (archived for ${config.decay.tombstoneAfterDays}+ days)`,
				);
			}
		}

		return archived;
	}

	/**
	 * KB-wide synthesis pass: cluster all active entries and attempt to synthesize
	 * higher-order principles from each ripe cluster.
	 *
	 * Intentionally separated from consolidate() so callers can run all consolidation
	 * batches first and then synthesize once — rather than synthesizing after every
	 * batch, which re-clusters and re-synthesizes an ever-growing KB on each pass.
	 *
	 * Runs once per store in `writableStores` (production: every writable store, primary
	 * first then config order; the default: the primary plus the domain targets), whether or not
	 * the latest consolidate() wrote to it: ripe clusters from prior runs may need
	 * synthesis anywhere, and a store with no pending sessions still needs its
	 * first clustering pass. Read-only stores are never visited by default (see the
	 * writableStores option of the constructor).
	 *
	 * Must be called after ensureEmbeddings() has run (i.e. after consolidate()) so
	 * all entries have embeddings. Returns the total number of principles synthesized.
	 *
	 * A single CLUSTER_SYNTHESIS_MAX_CALLS_PER_RUN budget is shared across all stores in
	 * this call, so earlier stores may consume the whole budget.
	 */
	async runSynthesis(): Promise<number> {
		const stores = new Set([this.db, ...this.writableStores]);
		const budget: SynthesisCallBudget = {
			remaining: config.consolidation.clusterSynthesisMaxCallsPerRun,
		};
		let total = 0;
		for (const store of stores) {
			// One store failing (e.g. a DB error during persist) must not skip the rest. The
			// budget is decremented only right before an LLM call, so a store that throws
			// before synthesizing leaves it untouched.
			try {
				total += await this.reconsolidator.runKBSynthesis(store, budget);
			} catch (err) {
				// Store id is the config.jsonc identifier, never a URI or path.
				logger.error(
					`[synthesis] runKBSynthesis failed for store "${store.id}" - continuing with the next store:`,
					err,
				);
			}
		}
		return total;
	}

	close(): void {
		this.processLock?.release();
		this.processLock = null;
		for (const reader of this.readers) {
			reader.close();
		}
	}
}

// ── Module helpers ────────────────────────────────────────────────────────────

/**
 * Group episodes by their resolved domain so episodes with different project
 * directories don't end up in the same chunk.
 *
 * Within each group, original episode order is preserved. Groups are ordered
 * by first-occurrence of their domain in the episode list.
 *
 * This ensures the DomainRouter receives a consistent directory for all episodes
 * in a given chunk, so the domain context injected into the LLM extraction prompt
 * accurately reflects the project the episodes actually came from.
 */
function groupByDomain(episodes: Episode[], router: DomainRouter): Episode[][] {
	const groups = new Map<string, Episode[]>();
	const order: string[] = [];

	for (const ep of episodes) {
		const resolution = router.resolve(ep.directory);
		// Use domainId as the grouping key; undefined (no-domain mode) falls
		// back to a single "__default__" group so behaviour degrades gracefully.
		const key = resolution.domainId ?? "__default__";
		let group = groups.get(key);
		if (!group) {
			group = [];
			groups.set(key, group);
			order.push(key);
		}
		group.push(ep);
	}

	return order.map((k) => groups.get(k) ?? []);
}
