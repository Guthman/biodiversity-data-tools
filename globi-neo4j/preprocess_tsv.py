#!/usr/bin/env python3
"""
Preprocess interactions.tsv.gz for Neo4j LOAD CSV compatibility.

Neo4j LOAD CSV expects:
- Double quotes (") for quoting fields
- Escaped quotes as "" within quoted fields

This script reads the raw TSV (with quoting disabled) and outputs
a properly formatted gzipped TSV that Neo4j can parse.

Usage:
    python preprocess_tsv.py
"""

import csv
import gzip
from pathlib import Path
from tqdm.auto import tqdm

SCRIPT_DIR = Path(__file__).parent
INPUT_FILE = SCRIPT_DIR / 'data' / 'import' / 'interactions.tsv.gz'
OUTPUT_FILE = SCRIPT_DIR / 'data' / 'import' / 'interactions-clean.tsv.gz'


def main():
    print(f"Reading from: {INPUT_FILE}")
    print(f"Writing to: {OUTPUT_FILE}")

    OUTPUT_FILE.parent.mkdir(parents=True, exist_ok=True)

    row_count = 0

    with gzip.open(INPUT_FILE, 'rt', encoding='utf-8', newline='') as infile, \
         gzip.open(OUTPUT_FILE, 'wt', encoding='utf-8', newline='', compresslevel=2) as outfile:

        reader = csv.reader(infile, delimiter='\t', quoting=csv.QUOTE_NONE)
        writer = csv.writer(
            outfile,
            delimiter='\t',
            quoting=csv.QUOTE_MINIMAL,
            quotechar='"',
            doublequote=True
        )

        try:
            for row in tqdm(reader, unit=' rows'):
                writer.writerow(row)
                row_count += 1
        except EOFError:
            print(f"\nWarning: Truncated gzip file, processed {row_count:,} rows before EOF")

    print(f"Done. Total rows: {row_count:,}")


if __name__ == '__main__':
    main()