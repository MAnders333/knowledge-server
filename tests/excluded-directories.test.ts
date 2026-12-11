import { describe, expect, it } from "bun:test";
import { mkdirSync, mkdtempSync, rmSync, symlinkSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { directoryExclusion, noExclusion } from "../src/excluded-directories";
import { homeDir } from "../src/home";

describe("directoryExclusion", () => {
	it("excludes the prefix directory itself and everything below it", () => {
		const isExcluded = directoryExclusion(["/work/private"]);
		expect(isExcluded("/work/private")).toBe(true);
		expect(isExcluded("/work/private/notes")).toBe(true);
		expect(isExcluded("/work/private/notes/2026/q1")).toBe(true);
	});

	it("matches on a path boundary, not a string prefix", () => {
		const isExcluded = directoryExclusion(["/work/private"]);
		expect(isExcluded("/work/private-notes")).toBe(false);
		expect(isExcluded("/work/privately")).toBe(false);
		expect(isExcluded("/work")).toBe(false);
	});

	it("does not exclude a parent of the prefix", () => {
		const isExcluded = directoryExclusion(["/work/private/notes"]);
		expect(isExcluded("/work/private")).toBe(false);
	});

	it("ignores trailing separators on the prefix and on the directory", () => {
		expect(directoryExclusion(["/work/private/"])("/work/private")).toBe(true);
		expect(directoryExclusion(["/work/private"])("/work/private/")).toBe(true);
		expect(directoryExclusion(["/work/private"])("/work/private/x/")).toBe(
			true,
		);
	});

	it("resolves . and .. the way the domain router does", () => {
		const isExcluded = directoryExclusion(["/work/private/../secret"]);
		expect(isExcluded("/work/secret/notes")).toBe(true);
		expect(isExcluded("/work/private/notes")).toBe(false);
	});

	it("expands a leading ~ in the prefix and in the directory", () => {
		const isExcluded = directoryExclusion(["~/private"]);
		expect(isExcluded(`${homeDir()}/private`)).toBe(true);
		expect(isExcluded(`${homeDir()}/private/1on1`)).toBe(true);
		expect(isExcluded("~/private/1on1")).toBe(true);
		expect(isExcluded(`${homeDir()}/private-notes`)).toBe(false);
	});

	it("never excludes an empty directory", () => {
		expect(directoryExclusion(["/work/private"])("")).toBe(false);
	});

	it("matches any of several prefixes", () => {
		const isExcluded = directoryExclusion(["/a/one", "/b/two"]);
		expect(isExcluded("/a/one/x")).toBe(true);
		expect(isExcluded("/b/two")).toBe(true);
		expect(isExcluded("/c/three")).toBe(false);
	});

	it("excludes nothing when there are no prefixes", () => {
		expect(directoryExclusion([])("/work/private")).toBe(false);
		expect(noExclusion("/work/private")).toBe(false);
	});
});

describe("directoryExclusion — spellings of the same directory", () => {
	it("excludes through a symlinked entry", () => {
		const root = mkdtempSync(join(tmpdir(), "ks-exclude-symlink-"));
		try {
			const real = join(root, "real", "private");
			mkdirSync(join(real, "notes"), { recursive: true });
			mkdirSync(join(root, "real", "public"));
			symlinkSync(real, join(root, "alias"));
			const isExcluded = directoryExclusion([join(root, "alias")]);

			expect(isExcluded(join(real, "notes"))).toBe(true);
			expect(isExcluded(join(root, "real", "public"))).toBe(false);
		} finally {
			rmSync(root, { recursive: true, force: true });
		}
	});

	it("excludes a session whose directory is spelled through a symlink", () => {
		const root = mkdtempSync(join(tmpdir(), "ks-exclude-symlink-"));
		try {
			const real = join(root, "real", "private");
			mkdirSync(join(real, "notes"), { recursive: true });
			symlinkSync(real, join(root, "alias"));
			const isExcluded = directoryExclusion([real]);

			expect(isExcluded(join(root, "alias", "notes"))).toBe(true);
		} finally {
			rmSync(root, { recursive: true, force: true });
		}
	});

	it("ignores letter case only when case-insensitive matching is on", () => {
		expect(
			directoryExclusion(["/Work/Private"], { caseInsensitive: true })(
				"/work/private/1on1",
			),
		).toBe(true);
		expect(
			directoryExclusion(["/Work/Private"], { caseInsensitive: false })(
				"/work/private/1on1",
			),
		).toBe(false);
	});

	it("is case-insensitive by default on darwin only", () => {
		const excluded = directoryExclusion(["/Work/Private"])(
			"/work/private/1on1",
		);
		expect(excluded).toBe(process.platform === "darwin");
	});
});

describe("directoryExclusion — Unicode normalisation", () => {
	const NFC_CAFE = "/Users/x/Caf\u00e9/private"; // é as one code point
	const NFD_CAFE = "/Users/x/Cafe\u0301/private/1on1"; // e plus combining acute

	it("matches an NFC entry against an NFD session directory", () => {
		expect(
			directoryExclusion([NFC_CAFE], { caseInsensitive: false })(NFD_CAFE),
		).toBe(true);
	});

	it("matches an NFD entry against an NFC session directory", () => {
		const nfdEntry = "/Users/x/Cafe\u0301/private";
		expect(
			directoryExclusion([nfdEntry], { caseInsensitive: false })(
				"/Users/x/Caf\u00e9/private/1on1",
			),
		).toBe(true);
	});

	it("normalises before folding case", () => {
		expect(
			directoryExclusion(["/Users/x/CAF\u00c9/private"], {
				caseInsensitive: true,
			})("/users/x/cafe\u0301/private/1on1"),
		).toBe(true);
	});
});
