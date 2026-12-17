#!/usr/bin/env python3
"""Fail when a transformation without a `_head` suffix reads the raw head_execution_* tables.

head_execution_* holds every execution block seen at chain head, including blocks that were later orphaned, so
only `_head` models may read it. Other models get finalized data from canonical_execution_* or the canonical and
orphaned status from fct_execution_block.

Usage: scripts/lint-head-sources.py <dir>...
"""
import pathlib
import re
import sys

HEAD_TABLE = re.compile(r"\bhead_execution_\w+")


def offenders(directory):
    for path in sorted(pathlib.Path(directory).glob("*.sql")):
        if path.stem.endswith("_head"):
            continue
        tables = sorted(set(HEAD_TABLE.findall(path.read_text())))
        if tables:
            yield path, tables


def main(dirs):
    found = [(path, tables) for d in dirs for path, tables in offenders(d)]
    for path, tables in found:
        print(f"{path}: reads {', '.join(tables)} but its name does not end in _head")
    return 1 if found else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:] or ["models/transformations"]))
