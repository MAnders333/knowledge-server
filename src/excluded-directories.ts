import { normalize } from "node:path";
import { homeDir } from "./home.js";

/**
 * Decides whether a session's working directory is excluded: such a session is
 * never read, uploaded or consolidated. An empty directory is never excluded.
 */
export type DirectoryExclusion = (directory: string) => boolean;

/** The exclusion that excludes nothing. Used when no `exclude` config is given. */
export const noExclusion: DirectoryExclusion = () => false;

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

/**
 * Build the matcher for the `exclude` config key.
 *
 * A directory is excluded when it equals an excluded prefix or lies below it on
 * a path boundary: `/a/b` excludes `/a/b` and `/a/b/c`, but not `/a/bc`.
 */
export function directoryExclusion(
	prefixes: readonly string[],
): DirectoryExclusion {
	if (prefixes.length === 0) return noExclusion;
	const roots = prefixes.map(normalizePath);
	return (directory) => {
		if (!directory) return false;
		const dir = normalizePath(directory);
		return roots.some(
			(root) => dir === root || dir.startsWith(root === "/" ? "/" : `${root}/`),
		);
	};
}
