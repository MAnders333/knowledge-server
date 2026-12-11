import { describe, expect, it } from "bun:test";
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
