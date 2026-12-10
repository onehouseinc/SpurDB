# Copyright 2026 Onehouse, Inc.
# SPDX-License-Identifier: Apache-2.0

"""Prints the license notices embedded in a source tree's files, verbatim.

A crate's or library's license files do not cover code copied in from elsewhere: a BSD
block in futures-channel's queue, Redis's in DuckDB's hyperloglog, ISC headers in ring.
This prints every comment block that carries license terms, with the file it came from,
then any other copyright line. Tests, examples, benches and docs are skipped.

It exits non-zero on copyleft or restrictive terms (GPL, MPL, non-commercial and the like)
unless licenses/reviewed-notices.txt records the file as reviewed, so a dependency bump
cannot ship such a file unnoticed.

    python3 scripts/licenses/source-notices.py <dir> <label>
    python3 scripts/licenses/source-notices.py < crates   # lines of "<name> <version> <dir>"
"""

import fnmatch
import hashlib
import os
import re
import sys

SOURCE = re.compile(
    r"\.(rs|c|h|cc|cpp|cxx|c\+\+|hpp|hh|hxx|h\+\+|inc|inl|ipp|tcc|ixx|mm|m|S|s|asm|pl|pm|py"
    r"|go|java|kt|swift|y|l|cu|def|proto|js|mjs|cjs|ts)$"
)
SKIP = {"tests", "test", "testdata", "examples", "benches", "benchmark", "benchmarks", "docs", "fuzz"}
TERMS = re.compile(
    r"Redistribution and use|Permission is hereby granted|Permission to use, copy, modify"
    r"|Licensed under|licensed under the|THE SOFTWARE IS PROVIDED|PROVIDED BY .*AS IS"
    r"|IS BEING PROVIDED|public domain|SPDX-License-Identifier|General Public License"
    r"|Licensed to the Apache Software Foundation|provided 'as-is'|Permission is granted"
    r"|Distributed under|governed by a",
    re.I,
)
LEGAL = re.compile(r"copyright|warrant|liab|notice|redistribut|permission|licen[cs]e", re.I)
# A year, or a holder named without one ("Copyright Amazon.com, Inc.", "Copyright The X Authors").
COPYRIGHT = re.compile(
    r"(?i:copyright)\s*(\([cC]\)|©)?\s*[0-9]{4}|(\([cC]\)|©)\s*[0-9]{4}"
    r"|(?i:copyright)\s+(\([cC]\)\s+|©\s+)?(?!(?i:notices?|holders?|owners?|laws?|and|statements?"
    r"|licen[cs]es?|claims?|protection|act|the above|of|to|in|for|is|by|information|headers?|years?"
    r"|dates?|lines?)\b)[A-Z]"
)
COPYLEFT = re.compile(
    r"GNU (Lesser |Library |Affero )?General Public|\b[AL]?GPL(v?[123])?\b|Mozilla Public License"
    r"|Eclipse Public License|Common Development and Distribution|\bCDDL\b|Business Source License"
    r"|Commons Clause|non-?commercial|proprietary and confidential|may not be (re)?distributed"
    r"|\b(MPL|EPL|BUSL|SSPL|EUPL|CC-BY-SA|CC-BY-NC|APSL|GFDL|OSL|CPAL|RPL)-[0-9]",
    re.I,
)
REVIEWED = "licenses/reviewed-notices.txt"
# Every TERMS, COPYRIGHT and COPYLEFT match contains one of these, lowercased.
HINTS = ("copyright", "licen", "permission", "redistribut", "provided", "public domain", "spdx",
         "distributed under", "governed by", "gpl", "general public", "mpl-", "epl-", "busl",
         "sspl", "eupl", "cc-by", "apsl", "gfdl", "osl-", "cpal", "rpl-", "cddl",
         "common development", "commons clause", "commercial", "proprietary", "redistributed",
         "(c) 1", "(c) 2", "© 1", "© 2", "©1", "©2", "(c)1", "(c)2")
LINE_COMMENT = ("//", "#", ";", "--")
NOT_COMMENT = ("#include", "#define", "#if", "#endif", "#else", "#elif", "#undef", "#pragma",
               "#error", "#[", "#!")


def is_line_comment(line):
    s = line.lstrip()
    return s.startswith(LINE_COMMENT) and not s.startswith(NOT_COMMENT)


def marker(line):
    return re.match(r"\s*(//[/!]?|#+|;+|--)", line).group(1)


def comment_blocks(lines):
    i = 0
    while i < len(lines):
        if lines[i].lstrip().startswith("/*"):
            j = i
            while j < len(lines) and "*/" not in lines[j]:
                j += 1
            yield lines[i : j + 1]
            i = j + 1
        elif is_line_comment(lines[i]):
            # A license split into paragraphs by blank lines stays one block; a paragraph of
            # prose, or another comment kind (`//!` docs after a `//` header), ends it.
            kind = marker(lines[i])
            same = lambda k: k < len(lines) and is_line_comment(lines[k]) and marker(lines[k]) == kind
            j = i
            while j < len(lines):
                if same(j):
                    j += 1
                    continue
                if lines[j].strip() or not same(j + 1):
                    break
                k = j + 1
                while same(k):
                    k += 1
                if not LEGAL.search(" ".join(lines[j + 1 : k])):
                    break
                j = k
            yield lines[i:j]
            i = j
        else:
            i += 1


def uncomment(block):
    out = []
    for line in block:
        line = re.sub(r"^\s*(/\*+!?|\*+/|\*|//[/!]?|#+|;+|--)\s?", "", line)
        out.append(re.sub(r"\s*\*+/\s*$", "", line).rstrip())
    while out and not out[0]:
        out.pop(0)
    while out and not out[-1]:
        out.pop()
    return "\n".join(out)


def reviewed():
    """(label, path glob, regex the notice must match): the reviewed wording, such as a dual
    license, so a copyleft-only file added under the same path still fails."""
    if not os.path.exists(REVIEWED):
        return []
    with open(REVIEWED) as fh:
        return [l.split(None, 2) for l in fh if l.strip() and not l.startswith("#")]


def docstring(text):
    m = re.match(r"\s*(?:#[^\n]*\n\s*)*[rRuUbB]{0,2}(\"\"\"|\'\'\')(.*?)\1", text, re.S)
    return m.group(2).split("\n") if m else []


def notices(root, label, unreviewed):
    blocks, seen, stray = [], set(), set()
    allowed = [(glob, re.compile(wording.strip())) for name, glob, wording in reviewed() if name == label]
    for d, dirs, files in os.walk(root):
        dirs[:] = sorted(x for x in dirs if x not in SKIP and not x.startswith("."))
        for f in sorted(files):
            if not SOURCE.search(f) or re.search(r"_tests?\.\w+$", f):
                continue
            path = os.path.join(d, f)
            rel = os.path.relpath(path, root)
            with open(path, encoding="utf-8", errors="replace") as fh:
                source = fh.read()
            # Most files carry no notice; a substring pass over the whole text skips them.
            lower = source.lower()
            if not any(k in lower for k in HINTS):
                continue
            lines = source.split("\n")
            covered = set()
            found = list(comment_blocks(lines))
            if f.endswith(".py"):
                found.append(docstring(source))
            for block in found:
                text = uncomment(block)
                # Every comment, not only license headers: "use under GPL terms" can stand alone.
                term = COPYLEFT.search(text)
                flat = " ".join(text.split())
                if term and not any(fnmatch.fnmatch(rel, g) and w.search(flat) for g, w in allowed):
                    unreviewed.append(f"{label} {rel}: {term.group(0)}")
                if TERMS.search(text):
                    covered.update(l.strip() for l in text.split("\n") if COPYRIGHT.search(l))
                    if text not in seen:
                        seen.add(text)
                        blocks.append((rel, text))
            for line in lines:
                m = COPYRIGHT.search(line)
                if m:
                    text = uncomment([line[m.start() :]])
                    if not any(text in c for c in covered):
                        stray.add(text)
    out = [f"{path}:\n\n{text}\n" for path, text in blocks]
    if stray:
        out.append("Other copyright lines in its source files:\n\n" + "\n".join(sorted(stray)) + "\n")
    return "\n".join(out)


def cached(root, label, unreviewed):
    """release.sh scans the same crates for every target; it shares a cache directory."""
    cache = os.environ.get("SOURCE_NOTICES_CACHE")
    if not cache:
        return notices(root, label, unreviewed)
    path = os.path.join(cache, hashlib.sha256(f"{label}\0{os.path.realpath(root)}".encode()).hexdigest())
    if os.path.exists(path):
        with open(path) as fh:
            return fh.read()
    before = len(unreviewed)
    text = notices(root, label, unreviewed)
    if len(unreviewed) == before:
        with open(path, "w") as fh:
            fh.write(text)
    return text


if __name__ == "__main__":
    unreviewed = []
    if len(sys.argv) > 1:
        print(notices(sys.argv[1], sys.argv[2], unreviewed), end="")
    else:
        # One process for every crate: a process per crate costs more than the scanning.
        for line in sys.stdin:
            name, version, root = line.split()
            text = cached(root, name, unreviewed)
            if text:
                print("-" * 80)
                print(f"{name} {version}: license notices in its source files\n\n{text}")
    if unreviewed:
        print(f"Copyleft or restrictive terms; review and record in {REVIEWED}:", file=sys.stderr)
        print("\n".join(sorted(set(unreviewed))), file=sys.stderr)
        sys.exit(1)
