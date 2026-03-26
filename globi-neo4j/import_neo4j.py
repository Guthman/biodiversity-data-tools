#!/usr/bin/env python3
"""
Import GloBI interactions directly into Neo4j using the async Python driver.

This approach streams data from the gzipped TSV directly into Neo4j
using UNWIND for efficient batch processing with async concurrency.

Requirements:
    pip install -r requirements.txt

Environment variables (set in .env file):
    NEO4J_URI      - Neo4j connection URI (default: bolt://localhost:7687)
    NEO4J_USER     - Neo4j username (default: neo4j)
    NEO4J_PASSWORD - Neo4j password (required)
    BATCH_SIZE     - Rows per batch (default: 10000)
    MAX_CONCURRENT - Max concurrent batch imports (default: 8)
    INPUT_FILE     - Path to interactions.tsv.gz (default: data/import/interactions.tsv.gz)

Usage:
    python import_neo4j.py
"""

import asyncio
import csv
import gzip
import os
import re
from pathlib import Path
from typing import Iterator
from dotenv import load_dotenv
from neo4j import AsyncGraphDatabase
from tqdm.auto import tqdm


# Try to use isal for faster gzip decompression, fall back to stdlib
try:
    from isal import igzip
    gzip_open = igzip.open
except ImportError:
    gzip_open = gzip.open

SCRIPT_DIR = Path(__file__).parent
DEFAULT_INPUT_FILE = SCRIPT_DIR / 'data' / 'import' / 'interactions.tsv.gz'

_GBIF_KEY_RE = re.compile(r'GBIF:(\d+)')


def parse_gbif_keys(ids_string: str | None) -> list[int]:
    """Extract GBIF backbone keys from a pipe-delimited taxon ID string."""
    if not ids_string:
        return []
    return [int(m) for m in _GBIF_KEY_RE.findall(ids_string)]

# Cypher queries
CREATE_CONSTRAINTS = """
CREATE CONSTRAINT taxon_id IF NOT EXISTS FOR (t:Taxon) REQUIRE t.id IS UNIQUE
"""

CREATE_INDEXES = [
    "CREATE INDEX taxon_name IF NOT EXISTS FOR (t:Taxon) ON (t.name)",
    "CREATE INDEX taxon_rank IF NOT EXISTS FOR (t:Taxon) ON (t.rank)",
    "CREATE INDEX taxon_gbif_keys IF NOT EXISTS FOR (t:Taxon) ON (t.gbifKeys)",
    "CREATE INDEX interaction_type IF NOT EXISTS FOR ()-[r:INTERACTS_WITH]-() ON (r.type)",
]

IMPORT_QUERY = """
UNWIND $batch AS row
MERGE (source:Taxon {id: coalesce(row.sourceTaxonId, row.sourceTaxonName)})
ON CREATE SET
    source.name = row.sourceTaxonName,
    source.rank = row.sourceTaxonRank,
    source.kingdom = row.sourceTaxonKingdomName,
    source.phylum = row.sourceTaxonPhylumName,
    source.class = row.sourceTaxonClassName,
    source.order = row.sourceTaxonOrderName,
    source.family = row.sourceTaxonFamilyName,
    source.genus = row.sourceTaxonGenusName,
    source.species = row.sourceTaxonSpeciesName,
    source.gbifKeys = row._sourceGbifKeys

MERGE (target:Taxon {id: coalesce(row.targetTaxonId, row.targetTaxonName)})
ON CREATE SET
    target.name = row.targetTaxonName,
    target.rank = row.targetTaxonRank,
    target.kingdom = row.targetTaxonKingdomName,
    target.phylum = row.targetTaxonPhylumName,
    target.class = row.targetTaxonClassName,
    target.order = row.targetTaxonOrderName,
    target.family = row.targetTaxonFamilyName,
    target.genus = row.targetTaxonGenusName,
    target.species = row.targetTaxonSpeciesName,
    target.gbifKeys = row._targetGbifKeys

CREATE (source)-[r:INTERACTS_WITH {
    type: row.interactionTypeName,
    typeId: row.interactionTypeId,
    citation: row.referenceCitation,
    locality: row.localityName,
    localityId: row.localityId,
    latitude: CASE WHEN row.decimalLatitude IS NOT NULL AND row.decimalLatitude <> ''
              THEN toFloat(row.decimalLatitude) ELSE null END,
    longitude: CASE WHEN row.decimalLongitude IS NOT NULL AND row.decimalLongitude <> ''
               THEN toFloat(row.decimalLongitude) ELSE null END,
    eventDate: row.eventDate
}]->(target)
"""


def read_tsv_batches(filepath: Path, batch_size: int) -> Iterator[list[dict]]:
    """Stream TSV rows in batches from a gzipped file."""
    batch = []
    skipped = 0

    with gzip_open(filepath, 'rt', encoding='utf-8', errors='replace') as f:
        reader = csv.DictReader(f, delimiter='\t')

        while True:
            try:
                row = next(reader)
                row['_sourceGbifKeys'] = parse_gbif_keys(row.get('sourceTaxonIds'))
                row['_targetGbifKeys'] = parse_gbif_keys(row.get('targetTaxonIds'))
                batch.append(row)
                if len(batch) >= batch_size:
                    yield batch
                    batch = []
            except csv.Error as e:
                skipped += 1
                if skipped <= 10:
                    print(f"\nWarning: Skipping row {reader.line_num} ({e})")
                elif skipped == 11:
                    print("\nWarning: Suppressing further skip messages...")
                continue
            except StopIteration:
                break
            except (EOFError, gzip.BadGzipFile) as e:
                print(f"\nWarning: File read error ({e}), processing remaining data...")
                break

        if batch:
            yield batch

        if skipped:
            print(f"\nTotal rows skipped due to CSV errors: {skipped}")


async def setup_schema(driver):
    """Create constraints and indexes."""
    print("Creating constraints and indexes...")
    async with driver.session() as session:
        await session.run(CREATE_CONSTRAINTS)
        for idx_query in CREATE_INDEXES:
            await session.run(idx_query)
    print("Schema setup complete.")


async def import_batch(driver, batch: list[dict], max_retries: int = 5) -> int:
    """Import a batch of rows into Neo4j with retry on deadlock."""
    for attempt in range(max_retries):
        try:
            async with driver.session() as session:
                await session.run(IMPORT_QUERY, batch=batch)
            return len(batch)
        except Exception as e:
            error_str = str(e)
            is_transient = "DeadlockDetected" in error_str or "TransientError" in error_str
            if is_transient and attempt < max_retries - 1:
                wait_time = 0.1 * (2 ** attempt)
                await asyncio.sleep(wait_time)
                continue
            raise
    return len(batch)


async def verify_import(driver):
    """Print import statistics."""
    print("\nVerifying import...")
    async with driver.session() as session:
        result = await session.run("MATCH (t:Taxon) RETURN count(t) AS count")
        taxon_count = (await result.single())["count"]
        result = await session.run("MATCH ()-[r:INTERACTS_WITH]->() RETURN count(r) AS count")
        interaction_count = (await result.single())["count"]

    print(f"  Taxon nodes: {taxon_count:,}")
    print(f"  Interactions: {interaction_count:,}")


async def run_import():
    load_dotenv(SCRIPT_DIR / '.env')

    uri = os.getenv('NEO4J_URI', 'bolt://localhost:7687')
    user = os.getenv('NEO4J_USER', 'neo4j')
    password = os.getenv('NEO4J_PASSWORD')
    batch_size = int(os.getenv('BATCH_SIZE', '10000'))
    max_concurrent = int(os.getenv('MAX_CONCURRENT', '8'))
    input_file = Path(os.getenv('INPUT_FILE', str(DEFAULT_INPUT_FILE)))

    if not password:
        print("Error: NEO4J_PASSWORD environment variable is required")
        print("Set it in .env file or as an environment variable")
        return 1

    if not input_file.exists():
        print(f"Error: Input file not found: {input_file}")
        return 1

    print(f"Connecting to Neo4j at {uri}...")
    driver = AsyncGraphDatabase.driver(uri, auth=(user, password))

    await driver.verify_connectivity()
    print("Connected successfully.")

    try:
        await setup_schema(driver)

        print(f"\nImporting from {input_file.name} (batch size: {batch_size:,}, concurrency: {max_concurrent})...")

        tasks = set()
        total_imported = 0
        batch_count = 0

        with tqdm(unit=" rows") as pbar:
            for batch in read_tsv_batches(input_file, batch_size):
                if len(tasks) >= max_concurrent:
                    done, tasks = await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
                    for task in done:
                        try:
                            count = task.result()
                            total_imported += count
                            batch_count += 1
                            pbar.update(count)
                        except Exception as e:
                            print(f"\nError importing batch: {e}")

                task = asyncio.create_task(import_batch(driver, batch))
                tasks.add(task)

            if tasks:
                done, _ = await asyncio.wait(tasks)
                for task in done:
                    try:
                        count = task.result()
                        total_imported += count
                        batch_count += 1
                        pbar.update(count)
                    except Exception as e:
                        print(f"\nError importing batch: {e}")

        print(f"\nImport complete. Total: {total_imported:,} rows in {batch_count} batches.")
        await verify_import(driver)

    finally:
        await driver.close()

    return 0


if __name__ == "__main__":
    exit(asyncio.run(run_import()))