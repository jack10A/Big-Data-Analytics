#!/usr/bin/env python3
"""Hadoop Streaming mapper.

Reads the split from stdin, one line at a time, and writes one record per word:
    word<TAB>1

Hadoop Streaming only needs a program that reads stdin and writes stdout, so
this file is the mapper both under Hadoop and in the local runner. Nothing is
held in memory between lines, which is what lets a single mapper walk a split
larger than the RAM on one machine.
"""
import re
import sys

WORD = re.compile(r"[a-z]+")


def main() -> None:
    out = sys.stdout
    for line in sys.stdin:
        for word in WORD.findall(line.lower()):
            out.write(f"{word}\t1\n")


if __name__ == "__main__":
    main()
