#!/usr/bin/env python3
"""Fail when a model without a `_head` suffix reads head data.

head_execution_* holds every execution block seen at chain head, and the fct_execution_*_head models built on it,
including blocks that were later orphaned. Only `_head` models may read them, plus fct_execution_block, which gives
each of those blocks its canonical or orphaned status. Other models get finalized data from canonical_execution_* or
status from fct_execution_block.

Usage: scripts/lint-head-sources.py <dir>...
"""
import pathlib
import re
import sys

HEAD_DATA = re.compile(r"\b(?:head_execution_\w+|fct_execution_\w+_head)\b")
ALLOWED = {"fct_execution_block"}
COMMENT = {".sql": re.compile(r"--[^\n]*"), ".py": re.compile(r"#[^\n]*")}


def offenders(directory):
    for path in sorted(p for p in pathlib.Path(directory).iterdir() if p.suffix in COMMENT):
        if path.stem.endswith("_head") or path.stem in ALLOWED:
            continue
        code = COMMENT[path.suffix].sub("", path.read_text())
        if path.suffix == ".py":
            code = COMMENT[".sql"].sub("", code)
        tables = sorted(set(HEAD_DATA.findall(code)))
        if tables:
            yield path, tables


def main(dirs):
    found = [(path, tables) for d in dirs for path, tables in offenders(d)]
    for path, tables in found:
        print(f"{path}: reads {', '.join(tables)} but its name does not end in _head")
    return 1 if found else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:] or ["models/transformations", "models/scripts"]))
