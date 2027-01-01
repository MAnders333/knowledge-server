import { cosineSimilarity } from "../activation/embeddings.js";
import { config } from "../config.js";
import type { IKnowledgeStore } from "../db/index.js";
import { logger } from "../logger.js";
import { redactSecrets } from "../redact.js";
import type { KnowledgeEntry } from "../types.js";
import {
	MalformedLlmOutputError,
	TruncatedLlmOutputError,
} from "./llm-output.js";
import type { ConsolidationLLM, ContradictionResult } from "./llm.js";

/** Candidates sent to the LLM in one contradiction-check call. */
const CONTRADICTION_BATCH_SIZE = 10;

/**
 * Post-extraction contradiction scanner.
 *
 * Responsibilities:
 * - For each newly inserted/updated entry (changedIds), find topic-overlapping
 *   candidates in the mid-similarity band [contradictionMinSimilarity, reconsolidationThreshold).
 *   Entries above the upper bound were already handled by Reconsolidator.decideMerge.
 *   Entries below the lower bound are too dissimilar to plausibly contradict.
 * - Ask the LLM to detect and resolve genuine contradictions.
 * - Apply the resolution to the DB (supersede, merge, or flag as irresolvable).
 * - Track which candidates were already resolved this pass to avoid double-processing.
 */
export class ContradictionScanner {
	private llm: ConsolidationLLM;

	constructor(llm: ConsolidationLLM) {
		this.llm = llm;
	}

	/**
	 * Run `detectAndResolveContradiction` in batches of CONTRADICTION_BATCH_SIZE,
	 * sorted by similarity descending so the highest-risk pairs are checked first.
	 *
	 * Stops early if a `supersede_new` resolution is returned for `entry` — the
	 * entry has lost and checking further candidates is pointless.
	 *
	 * Side effects: mutates `supersededInThisScan` and `entriesMap` — superseded
	 * entries (both candidates and entry itself) are added to the set and removed
	 * from the map so subsequent iterations in the caller's loop see a consistent view.
	 *
	 * Precondition: `candidates` must already be filtered to the mid-similarity band
	 * [contradictionMinSimilarity, reconsolidationThreshold) by the caller.
	 *
	 * Only the top `contradictionMaxCandidates` by similarity are checked. When the
	 * best candidate is below `contradictionMinTopSimilarity`, the entry is skipped.
	 * Both limits apply to each call, so the cross-store and intra-chunk paths each
	 * get their own cap.
	 *
	 * A batch whose reply stays malformed after one retry, or is cut off at the output
	 * limit, is skipped and counted in
	 * `tally.malformedBatches`; it is not treated as an error, so the post-write phase
	 * keeps going. Other errors propagate.
	 *
	 * Returns { entrySuperseded, detected, resolved } so the caller can update
	 * its outer state (loop counters, early-continue logic).
	 */
	private async runBatched(
		db: IKnowledgeStore,
		entry: {
			id: string;
			content: string;
			type: string;
			topics: string[];
			confidence: number;
			createdAt: number;
			embedding: number[];
		},
		candidates: Array<KnowledgeEntry & { embedding: number[] }>,
		supersededInThisScan: Set<string>,
		entriesMap: Map<string, KnowledgeEntry & { embedding: number[] }>,
		logPrefix: string,
		tally: { malformedBatches: number },
	): Promise<{ entrySuperseded: boolean; detected: number; resolved: number }> {
		if (candidates.length === 0) {
			return { entrySuperseded: false, detected: 0, resolved: 0 };
		}

		// Sort by similarity descending so highest-risk pairs go first.
		const ranked = candidates
			.map((c) => ({ c, sim: cosineSimilarity(entry.embedding, c.embedding) }))
			.sort((a, b) => b.sim - a.sim);
		const simById = new Map(ranked.map(({ c, sim }) => [c.id, sim]));

		const { contradictionMaxCandidates, contradictionMinTopSimilarity } =
			config.consolidation;
		if (ranked[0].sim < contradictionMinTopSimilarity) {
			logger.log(
				`[contradiction] ${logPrefix}Skipped: best candidate similarity ${ranked[0].sim.toFixed(3)} is below ${contradictionMinTopSimilarity}.`,
			);
			return { entrySuperseded: false, detected: 0, resolved: 0 };
		}
		const sorted = ranked
			.slice(0, contradictionMaxCandidates)
			.map(({ c }) => c);
		if (ranked.length > sorted.length) {
			logger.log(
				`[contradiction] ${logPrefix}Capped ${ranked.length} candidates to the top ${sorted.length} by similarity.`,
			);
		}

		const totalBatches = Math.ceil(sorted.length / CONTRADICTION_BATCH_SIZE);
		if (totalBatches > 1) {
			logger.log(
				`[contradiction] ${logPrefix}Splitting ${sorted.length} candidates into ${totalBatches} batches of ${CONTRADICTION_BATCH_SIZE}.`,
			);
		}

		let detected = 0;
		let resolved = 0;
		let entrySuperseded = false;

		for (let b = 0; b < totalBatches; b++) {
			const batch = sorted.slice(
				b * CONTRADICTION_BATCH_SIZE,
				(b + 1) * CONTRADICTION_BATCH_SIZE,
			);
			const validCandidateIds = new Set(batch.map((c) => c.id));

			const llmStart = Date.now();
			let results: ContradictionResult[] | undefined;
			for (let attempt = 1; attempt <= 2 && results === undefined; attempt++) {
				try {
					results = await this.llm.detectAndResolveContradiction(
						{
							id: entry.id,
							content: entry.content,
							type: entry.type,
							topics: entry.topics,
							confidence: entry.confidence,
							createdAt: entry.createdAt,
						},
						batch.map((c) => ({
							id: c.id,
							content: c.content,
							type: c.type,
							topics: c.topics,
							confidence: c.confidence,
							createdAt: c.createdAt,
						})),
					);
				} catch (err) {
					// The entries are already stored, so a bad reply must not fail the chunk.
					// Only a malformed reply is retried or skipped; other errors propagate.
					if (!(err instanceof MalformedLlmOutputError)) throw err;
					// The same batch would be cut off again.
					if (err instanceof TruncatedLlmOutputError) break;
				}
			}
			if (results === undefined) {
				tally.malformedBatches++;
				logger.warn(
					`[contradiction] ${logPrefix}no usable reply for batch ${b + 1}/${totalBatches} — batch skipped (${tally.malformedBatches} skipped this scan)`,
				);
				continue;
			}
			logger.log(
				`[contradiction] ${logPrefix}LLM responded in ${((Date.now() - llmStart) / 1000).toFixed(1)}s (${batch.length} candidates${totalBatches > 1 ? `, batch ${b + 1}/${totalBatches}` : ""}).`,
			);

			for (const result of results) {
				if (!validCandidateIds.has(result.candidateId)) {
					logger.warn(
						`[contradiction] ${logPrefix}LLM returned a candidateId that is not in the candidate list — skipping`,
					);
					continue;
				}
				detected++;
				logger.debug(
					`[contradiction] ${logPrefix}${result.resolution}: ${JSON.stringify(entry.content)} vs candidate ${result.candidateId} (sim=${simById.get(result.candidateId)?.toFixed(3)}) — ${JSON.stringify(result.reason)}`,
				);

				// The LLM layer has already validated merge fields (see llm-output.ts), so a
				// merge reaching this point always carries usable content and type.
				const mergedData =
					result.resolution === "merge" &&
					result.mergedContent !== undefined &&
					result.mergedType !== undefined
						? {
								// LLM output is stored, so it is scrubbed like any transcript text.
								content: redactSecrets(result.mergedContent).text,
								type: result.mergedType,
								topics: result.mergedTopics ?? [],
								confidence: result.mergedConfidence ?? 0.7,
							}
						: undefined;

				await db.applyContradictionResolution(
					result.resolution,
					entry.id,
					result.candidateId,
					mergedData,
				);

				if (result.resolution !== "irresolvable") {
					resolved++;
				}

				if (
					result.resolution === "supersede_old" ||
					result.resolution === "merge"
				) {
					supersededInThisScan.add(result.candidateId);
					entriesMap.delete(result.candidateId);
				}

				if (result.resolution === "supersede_new") {
					supersededInThisScan.add(entry.id);
					entriesMap.delete(entry.id);
					entrySuperseded = true;
					break; // stop processing results in this batch
				}
			}

			if (entrySuperseded) break; // stop processing remaining batches
		}

		return { entrySuperseded, detected, resolved };
	}

	/**
	 * Run the contradiction scan for all changed entries in a chunk.
	 *
	 * Two passes:
	 *
	 * Pass 1 — pre-existing vs new (DB query).
	 *   For each newly changed entry, query the DB for topic-overlapping pre-existing
	 *   entries (changedIds excluded). Pre-existing entries were already checked in a
	 *   prior consolidation run so they're only candidates, not initiators.
	 *
	 * Pass 2 — intra-chunk pairs (entriesMap).
	 *   Entries inserted or updated in the same chunk are excluded from the DB query
	 *   (decideMerge handles the sim ≥ reconsolidation-threshold paths; entries that
	 *   fall in the mid-band between two chunk-inserted entries are never scanned
	 *   otherwise). This pass checks changedIds entries against each other using the
	 *   in-memory entriesMap. Only pairs where NEITHER has been through decideMerge
	 *   together are candidates: if two entries were compared by decideMerge, they
	 *   were at sim ≥ reconsolidation-threshold and the result was "insert" (both
	 *   kept) — decideMerge already handled the merge question so only the mid-band
	 *   [minSim, reconsolidation-threshold) pairs are worth scanning here too.
	 *
	 * Returns counts of detected and resolved contradictions, and how many batches
	 * were skipped because their reply stayed malformed.
	 */
	async scan(
		db: IKnowledgeStore,
		entriesMap: Map<string, KnowledgeEntry & { embedding: number[] }>,
		changedIds: Set<string>,
	): Promise<{ detected: number; resolved: number; malformedBatches: number }> {
		let detected = 0;
		let resolved = 0;
		const tally = { malformedBatches: 0 };

		if (changedIds.size === 0)
			return { detected, resolved, malformedBatches: 0 };

		const minSim = config.consolidation.contradictionMinSimilarity;

		// Track entries superseded during this scan pass to avoid double-processing
		// a candidate that was already resolved by an earlier entry in the same pass.
		const supersededInThisScan = new Set<string>();

		// Iterate changedIds directly — O(k) where k = changed entries, not O(n) map size
		for (const id of changedIds) {
			const entry = entriesMap.get(id);
			if (!entry) continue; // was deleted from map (superseded during reconsolidation)
			// Skip if this entry was itself superseded by a previous scan iteration
			if (supersededInThisScan.has(entry.id)) continue;
			if (!entry.topics.length || !entry.embedding) continue;

			// Pass 1: Find topic-overlapping pre-existing entries from DB, filtered to
			// the mid-similarity band [minSim, reconsolidationThreshold).
			// Exclude all changedIds — they were either handled by decideMerge (sim ≥ threshold)
			// or will be covered in pass 2 (intra-chunk pairs, below).
			const excludeList = [...changedIds];

			let midBandCandidates: Array<KnowledgeEntry & { embedding: number[] }>;

			if (typeof db.findContradictionCandidates === "function") {
				// pgvector path: topic filter + similarity band computed in-DB.
				// Returns only entries in [minSim, reconsolidationThreshold) — no in-process
				// similarity filter needed. Already excludes supersededInThisScan IDs would
				// require a larger excludeIds list, so we still post-filter below.
				const pgCandidates = await db.findContradictionCandidates(
					entry.embedding,
					entry.topics,
					excludeList,
					minSim,
					config.consolidation.reconsolidationThreshold,
				);
				midBandCandidates = pgCandidates.filter(
					(c) => !supersededInThisScan.has(c.id),
				);
			} else {
				// Fallback: fetch all topic-overlapping entries and filter in-process.
				const candidates = await db.getEntriesWithOverlappingTopics(
					entry.topics,
					excludeList,
				);
				const entryEmbedding = entry.embedding;
				midBandCandidates = candidates.filter((c) => {
					if (supersededInThisScan.has(c.id)) return false;
					const sim = cosineSimilarity(entryEmbedding, c.embedding);
					return (
						sim >= minSim && sim < config.consolidation.reconsolidationThreshold
					);
				});
			}

			if (midBandCandidates.length === 0) continue;

			logger.debug(
				`[contradiction] Checking ${midBandCandidates.length} candidates for ${JSON.stringify(entry.content)}`,
			);

			const {
				entrySuperseded,
				detected: d,
				resolved: r,
			} = await this.runBatched(
				db,
				entry,
				midBandCandidates,
				supersededInThisScan,
				entriesMap,
				"",
				tally,
			);
			detected += d;
			resolved += r;

			// entrySuperseded: entry removed from map; loop continues to next changedId.
			if (entrySuperseded) continue;
		}

		// Pass 2 — intra-chunk pairs.
		// Scan each changedId against all later changedIds (upper triangle only — each
		// unordered pair is checked exactly once). Uses the in-memory entriesMap so
		// entries that exist only in memory (not yet committed via ensureEmbeddings)
		// are still visible. The DB query in pass 1 excluded all changedIds, so any
		// mid-band contradiction between two chunk-inserted entries was missed above.
		const changedArr = [...changedIds];
		for (let i = 0; i < changedArr.length; i++) {
			const entryA = entriesMap.get(changedArr[i]);
			if (!entryA) continue; // deleted (superseded in pass 1 or earlier in this pass)
			if (supersededInThisScan.has(entryA.id)) continue;
			if (!entryA.topics.length || !entryA.embedding) continue;

			const intraChunkCandidates: Array<
				KnowledgeEntry & { embedding: number[] }
			> = [];
			for (let j = i + 1; j < changedArr.length; j++) {
				const entryB = entriesMap.get(changedArr[j]);
				if (!entryB) continue;
				if (supersededInThisScan.has(entryB.id)) continue;
				if (!entryB.embedding) continue;

				// Only topic-overlapping pairs are worth scanning
				const hasTopicOverlap = entryA.topics.some((t) =>
					entryB.topics.includes(t),
				);
				if (!hasTopicOverlap) continue;

				const sim = cosineSimilarity(entryA.embedding, entryB.embedding);
				// Only mid-band: sim ≥ reconsolidationThreshold was already handled by decideMerge (the
				// "insert" decision means decideMerge considered them distinct; contradiction
				// scan is the right follow-up for mid-band pairs that weren't compared at all).
				if (
					sim >= minSim &&
					sim < config.consolidation.reconsolidationThreshold
				) {
					intraChunkCandidates.push(entryB);
				}
			}

			if (intraChunkCandidates.length === 0) continue;

			logger.debug(
				`[contradiction] Intra-chunk: checking ${intraChunkCandidates.length} same-chunk candidates for ${JSON.stringify(entryA.content)}`,
			);

			const {
				entrySuperseded: entryASuperseded,
				detected: d,
				resolved: r,
			} = await this.runBatched(
				db,
				entryA,
				intraChunkCandidates,
				supersededInThisScan,
				entriesMap,
				"Intra-chunk: ",
				tally,
			);
			detected += d;
			resolved += r;

			if (entryASuperseded) continue;
		}

		if (detected > 0) {
			logger.log(
				`[contradiction] Scan complete: ${detected} contradictions found, ${resolved} resolved, ${detected - resolved} flagged for review.`,
			);
		}

		return { detected, resolved, malformedBatches: tally.malformedBatches };
	}
}
