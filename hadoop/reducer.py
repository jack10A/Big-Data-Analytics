#!/usr/bin/env python3
"""Hadoop Streaming reducer.

Hadoop hands a reducer its records already sorted by key, so every record for a
word arrives together. That is the whole trick: the reducer never needs a
dictionary of all words, only the current word and its running total.

Input : word<TAB>count  (sorted by word)
Output: word<TAB>total  (one line per distinct word)
"""
import sys


def main() -> None:
    current = None
    total = 0
    for line in sys.stdin:
        line = line.rstrip("\n")
        if not line:
            continue
        try:
            word, count = line.split("\t", 1)
            count = int(count)
        except ValueError:
            continue  # skip malformed record rather than fail the job
        if word == current:
            total += count
        else:
            if current is not None:
                sys.stdout.write(f"{current}\t{total}\n")
            current, total = word, count
    if current is not None:
        sys.stdout.write(f"{current}\t{total}\n")


if __name__ == "__main__":
    main()
