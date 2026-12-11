import { realpathSync } from "node:fs";
import { normalize } from "node:path";
import { homeDir } from "./home.js";

/**
 * Decides whether a session's working directory is excluded: such a session is
 * never read, uploaded or consolidated. An empty directory is never excluded.
 */
export type DirectoryExclusion = (directory: string) => boolean;

/** The exclusion that excludes nothing. Used when no `exclude` config is given. */
export const noExclusion: DirectoryExclusion = () => false;

export interface DirectoryExclusionOptions {
	/**
	 * Compare paths without letter case. Defaults to true on darwin, whose default
	 * file system ignores case, and false elsewhere.
	 */
	caseInsensitive?: boolean;
}

/**
 * Normalise a path the way the domain router does: `~` expanded, `.`, `..` and
 * repeated separators resolved. A trailing separator is dropped so that
 * `/a/b/` and `/a/b` mean the same directory.
 */
function normalizePath(path: string): string {
	const resolved = normalize(path.replace(/^~/, homeDir()));
	return resolved.length > 1 && resolved.endsWith("/")
		? resolved.slice(0, -1)
		: resolved;
}

/** The path with every symlink resolved, or undefined when it does not exist. */
function resolvedPath(path: string): string | undefined {
	try {
		return realpathSync(path);
	} catch {
		return undefined;
	}
}

/**
 * Build the matcher for the `exclude` config key.
 *
 * A directory is excluded when it equals an excluded prefix or lies below it on
 * a path boundary: `/a/b` excludes `/a/b` and `/a/b/c`, but not `/a/bc`.
 *
 * The same directory can be spelled several ways (a symlink, a different letter
 * case), so both the written path and its symlink-resolved form are compared,
 * for the entries and for the session directory. Any spelling that matches
 * excludes the session: excluding too much is the safe side.
 */
export function directoryExclusion(
	prefixes: readonly string[],
	options: DirectoryExclusionOptions = {},
): DirectoryExclusion {
	if (prefixes.length === 0) return noExclusion;
	const caseInsensitive =
		options.caseInsensitive ?? process.platform === "darwin";
	// The same name can be stored as NFC or NFD (macOS file names are often NFD), so both
	// sides are normalised before comparing. Letter case is folded only where it is ignored.
	const key = (path: string): string => {
		const nfc = path.normalize("NFC");
		return caseInsensitive ? nfc.toLowerCase() : nfc;
	};

	// Entries resolve once, here: they are fixed for the life of the matcher.
	const roots = new Set<string>();
	for (const prefix of prefixes) {
		const written = normalizePath(prefix);
		roots.add(key(written));
		const real = resolvedPath(written);
		if (real !== undefined) roots.add(key(normalizePath(real)));
	}
	const rootList = [...roots];

	// Session directories repeat across cycles, so each one resolves once.
	const spellings = new Map<string, string[]>();
	const spellingsOf = (directory: string): string[] => {
		const known = spellings.get(directory);
		if (known) return known;
		const written = key(normalizePath(directory));
		const forms = [written];
		const real = resolvedPath(normalizePath(directory));
		if (real !== undefined) {
			const resolved = key(normalizePath(real));
			if (resolved !== written) forms.push(resolved);
		}
		spellings.set(directory, forms);
		return forms;
	};

	return (directory) => {
		if (!directory) return false;
		return spellingsOf(directory).some((dir) =>
			rootList.some(
				(root) =>
					dir === root || dir.startsWith(root === "/" ? "/" : `${root}/`),
			),
		);
	};
}
