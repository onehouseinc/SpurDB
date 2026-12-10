// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

import { existsSync, readdirSync, readFileSync } from "node:fs";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { defineConfig } from "vitest/config";
import react from "@vitejs/plugin-react";
import license, { type Dependency } from "rollup-plugin-license";

const COPYRIGHT = /Copyright\s*(\(c\)|©)?\s*[0-9]{4}/i;
const COMMENT = /\/\*[\s\S]*?\*\/|(?:^[ \t]*\/\/.*(?:\n|$))+/gm;

// Code copied into a package keeps its notice in the source (d3-array's quickselect, ISC),
// which the package's license file does not cover: every comment naming a copyright holder
// the license text does not already name, or carrying an @license banner without one.
function embeddedNotices(dir: string, licenseText: string): string[] {
  const found = new Set<string>();
  const walk = (d: string) => {
    for (const e of readdirSync(d, { withFileTypes: true })) {
      const p = join(d, e.name);
      if (e.isDirectory()) {
        if (!["node_modules", "test", "tests", "docs", "examples"].includes(e.name)) walk(p);
      } else if (/\.(c|m)?js$/.test(e.name)) {
        for (const [c] of readFileSync(p, "utf8").matchAll(COMMENT)) {
          const text = c
            .split("\n")
            .map((l) => l.replace(/^\s*(\/\*+!?|\*+\/|\*|\/\/)\s?/, "").replace(/\s*\*+\/\s*$/, "").trimEnd())
            .join("\n")
            .trim();
          const holders = text.split("\n").filter((l) => COPYRIGHT.test(l));
          if (holders.some((h) => !licenseText.includes(h.replace(/\s*<[^>]*>/g, "").trim()))) found.add(text);
          // A third-party @license banner may name no copyright year (react-dom's Modernizr).
          else if (
            /@license/.test(text) &&
            !text.split("\n").some((l) => /copyright/i.test(l) && licenseText.includes(l.trim()))
          )
            found.add(text);
        }
      }
    }
  };
  walk(dir);
  return [...found].sort();
}

// dashboard/licenses/<name>-<version>.txt is the upstream license of a package that publishes none;
// <name>-<version>.embedded.txt is the notice of code a package copied without it (RTK's nanoid).
// A scoped name's "/" is "+".
const LICENSES = new URL("licenses/", import.meta.url);
const key = (dep: Dependency) => `${(dep.name ?? "").replace("/", "+")}-${dep.version}`;
const licenseFile = (dep: Dependency, kind: string) => new URL(`${key(dep)}.${kind}`, LICENSES);

// The installed copy of this name and version, hoisted or nested.
function packageDir(dep: Dependency): string {
  const root = fileURLToPath(new URL("node_modules/", import.meta.url));
  const stack = [root];
  while (stack.length) {
    const modules = stack.pop()!;
    const dir = join(modules, dep.name ?? "");
    const manifest = join(dir, "package.json");
    if (existsSync(manifest) && JSON.parse(readFileSync(manifest, "utf8")).version === dep.version) return dir;
    for (const e of readdirSync(modules, { withFileTypes: true })) {
      if (!e.isDirectory()) continue;
      const scoped = e.name.startsWith("@") ? readdirSync(join(modules, e.name)).map((n) => join(e.name, n)) : [e.name];
      for (const n of scoped) {
        const nested = join(modules, n, "node_modules");
        if (existsSync(nested)) stack.push(nested);
      }
    }
  }
  throw new Error(`${dep.name} ${dep.version} is bundled but not installed under dashboard/node_modules`);
}

// A package without license text fails the build rather than shipping an entry without its notice.
function notice(dep: Dependency): string {
  let text = dep.text();
  let licenseText = dep.licenseText ?? "";
  if (!licenseText) {
    const file = licenseFile(dep, "txt");
    if (!existsSync(file)) {
      throw new Error(`${dep.name} ${dep.version} ships no license text: add ${fileURLToPath(file)}`);
    }
    licenseText = readFileSync(file, "utf8").trim();
    text += `\nLicense Text:\n===\n\n${licenseText}`;
  }
  const dir = packageDir(dep);
  const embedded = embeddedNotices(dir, licenseText);
  const copied = licenseFile(dep, "embedded.txt");
  if (existsSync(copied)) embedded.push(readFileSync(copied, "utf8").trim());
  return embedded.length ? `${text}\n\nNotices in its source files:\n===\n\n${embedded.join("\n\n")}` : text;
}

// A file for a package or version no longer bundled means the upgrade needs a fresh review.
function notices(deps: Dependency[]): string {
  const bundled = new Set(deps.map(key));
  for (const f of readdirSync(LICENSES)) {
    if (!bundled.has(f.replace(/(\.embedded)?\.txt$/, ""))) {
      throw new Error(`dashboard/licenses/${f} matches no bundled package version: review the upgrade and update it`);
    }
  }
  return deps.map(notice).join("\n\n---\n\n");
}

export default defineConfig({
  plugins: [
    react(),
    // Licenses of the npm packages actually in the bundle; the Docker build appends this to THIRD-PARTY-LICENSES.
    license({
      thirdParty: {
        multipleVersions: true,
        includePrivate: true,
        allow: { test: "(MIT OR ISC OR BSD-2-Clause OR BSD-3-Clause OR Apache-2.0 OR 0BSD)", failOnUnlicensed: true, failOnViolation: true },
        output: {
          file: fileURLToPath(new URL("dist/THIRD-PARTY-LICENSES.txt", import.meta.url)),
          template: notices,
        },
      },
    }),
  ],
  build: {
    rollupOptions: {
      // The license plugin skips a package it cannot read with only a warning.
      onwarn(warning, warn) {
        if (warning.plugin === "license") throw new Error(warning.message);
        warn(warning);
      },
    },
  },
  server: {
    proxy: { "/api": "http://127.0.0.1:8080" },
  },
  test: {
    environment: "jsdom",
    include: ["src/**/*.test.{ts,tsx}"],
    setupFiles: ["./src/test-setup.ts"],
    css: { modules: { classNameStrategy: "non-scoped" } },
  },
});
