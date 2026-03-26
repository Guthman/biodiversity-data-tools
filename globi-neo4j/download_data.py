#!/usr/bin/env python3
"""
Download the GloBI interactions dataset from Zenodo.

Uses datahugger-ng to resolve the Zenodo record, then streams just
the interactions.tsv.gz file (~2.5 GB) with progress and MD5 verification.

Requirements:
    pip install -r requirements.txt

Usage:
    python download_data.py
"""

import hashlib
import sys
import urllib.request
from pathlib import Path

from datahugger import resolve
from tqdm.auto import tqdm

ZENODO_URL = "https://zenodo.org/records/11552565"
TARGET_FILE = "interactions.tsv.gz"
SCRIPT_DIR = Path(__file__).parent
OUTPUT_DIR = SCRIPT_DIR / "data" / "import"
CHUNK_SIZE = 1 << 20  # 1 MB


def find_file_entry(dataset, filename: str):
    """Find a single file entry by name in a datahugger dataset."""
    for entry in dataset.crawl_file():
        if entry.filename == filename:
            return entry
    return None


def download(url: str, dest: Path, expected_size: int | None = None):
    """Stream-download a URL to a file with a progress bar."""
    req = urllib.request.Request(url, headers={"User-Agent": "biodiversity-data-tools"})
    with urllib.request.urlopen(req) as resp, open(dest, "wb") as f:
        total = expected_size or int(resp.headers.get("Content-Length", 0))
        md5 = hashlib.md5()

        with tqdm(total=total, unit="B", unit_scale=True, desc=dest.name) as pbar:
            while True:
                chunk = resp.read(CHUNK_SIZE)
                if not chunk:
                    break
                f.write(chunk)
                md5.update(chunk)
                pbar.update(len(chunk))

    return md5.hexdigest()


def main():
    output = OUTPUT_DIR / TARGET_FILE
    if output.exists():
        print(f"Already exists: {output}")
        print("Delete the file and re-run to download again.")
        return 0

    print(f"Resolving {ZENODO_URL} ...")
    dataset = resolve(ZENODO_URL)
    entry = find_file_entry(dataset, TARGET_FILE)
    if entry is None:
        print(f"Error: '{TARGET_FILE}' not found in Zenodo record")
        return 1

    expected_md5 = None
    for algo, digest in entry.checksum:
        if algo == "md5":
            expected_md5 = digest
            break

    print(f"File: {entry.filename} ({entry.size / 1e9:.1f} GB)")
    print(f"URL:  {entry.download_url}")

    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

    print("Downloading ...")
    actual_md5 = download(entry.download_url, output, entry.size)

    if expected_md5:
        if actual_md5 == expected_md5:
            print(f"MD5 verified: {actual_md5}")
        else:
            print(f"MD5 MISMATCH: expected {expected_md5}, got {actual_md5}")
            output.unlink()
            return 1
    else:
        print(f"MD5 (no reference to verify): {actual_md5}")

    print(f"Saved to {output}")
    return 0


if __name__ == "__main__":
    sys.exit(main())