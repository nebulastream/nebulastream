#!/usr/bin/env python3
"""Separates a BUILD file's hand-written part from the block that cmake_to_bazel.py generates.

Usage: generated_block.py <file> [<reference file>]

Prints <file> with its generated block replaced by the generated block of <reference file>. Without a reference
file (or if the reference has no block), the block stays empty: only its markers remain. Exits with status 3, and
prints nothing, if the file without its block has no hand-written content (only comments, load() lines and blank
lines): such a file is all generated.

The store of the overlay keeps only hand-written changes. The generated blocks come from the branch's CMake build and
are written again by cmake_to_bazel.py.
"""
import re
import sys

BEGIN = "# BEGIN GENERATED"
END = "# END GENERATED"


def split(text):
    """(before, block, after); block is None without markers. The block includes its marker lines."""
    begin = text.find("\n" + BEGIN)
    if text.startswith(BEGIN):
        begin = -1
    elif begin < 0:
        return text, None, ""
    start = begin + 1
    end = text.find(END, start)
    if end < 0:
        return text, None, ""
    stop = text.find("\n", end)
    stop = len(text) if stop < 0 else stop + 1
    return text[:start], text[start:stop], text[stop:]


def main():
    text = open(sys.argv[1]).read()
    before, block, after = split(text)
    if block is None:
        sys.stdout.write(text)
        return 0
    reference = split(open(sys.argv[2]).read())[1] if len(sys.argv) > 2 else None
    if reference is None:
        hand = [l for l in (before + after).splitlines() if l.strip() and not l.startswith("#")
                and not re.match(r"load\(", l)]
        if not hand:
            return 3
        reference = block.splitlines(keepends=True)[0] + END + "\n"
    sys.stdout.write(before + reference + after)
    return 0


if __name__ == "__main__":
    sys.exit(main())
