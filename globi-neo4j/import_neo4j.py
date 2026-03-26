#!/usr/bin/env python3
"""
Import GloBI interactions directly into Neo4j using the async Python driver.

Uses a two-phase approach to eliminate MERGE lock contention:
  Phase 1 — Collect unique taxons from the TSV and batch-MERGE them.
  Phase 2 — Stream relationships and batch-CREATE them (MATCH only, no MERGE).

Requirements:
    pip install -r requirements.txt

Environment variables (set in .env file):
    NEO4J_URI      - Neo4j connection URI (default: bolt://localhost:7687)
    NEO4J_USER     - Neo4j username (default: neo4j)
    NEO4J_PASSWORD - Neo4j password (required)
    BATCH_SIZE     - Rows per batch (default: 25000)
    MAX_CONCURRENT - Max concurrent batch imports (default: 8)
    INPUT_FILE     - Path to interactions.tsv.gz (default: data/import/interactions.tsv.gz)
    GLOBI_TAXON_FILTER      - Taxonomic filter: rank=name (default: order=Lepidoptera).
                               Keeps interactions where either source or target matches.
                               Ranks: kingdom, phylum, class, order, family, genus, species.
                               Set to empty string to import all interactions.
    GLOBI_INTERACTION_TYPES - Comma-separated interaction types to include (default: all).
                               E.g. pollinates,pollinatedBy,parasiteOf

Usage:
    python import_neo4j.py
"""

import asyncio
import csv
import gzip
import os
import re
from pathlib import Path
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


_RANK_TO_COLUMN = {
    'kingdom': 'KingdomName',
    'phylum': 'PhylumName',
    'class': 'ClassName',
    'order': 'OrderName',
    'family': 'FamilyName',
    'genus': 'GenusName',
    'species': 'SpeciesName',
}


def parse_taxon_filter(filter_str: str | None) -> tuple[str, str] | None:
    """Parse a taxon filter like 'order=Lepidoptera' into a (column_suffix, value) tuple."""
    if not filter_str:
        return None
    rank, sep, value = filter_str.partition('=')
    if not sep or not value.strip():
        raise ValueError(f"Invalid GLOBI_TAXON_FILTER format: {filter_str!r}. Expected rank=name.")
    rank = rank.strip().lower()
    value = value.strip()
    col_suffix = _RANK_TO_COLUMN.get(rank)
    if not col_suffix:
        valid = ', '.join(_RANK_TO_COLUMN)
        raise ValueError(f"Unknown taxonomic rank {rank!r}. Valid ranks: {valid}")
    return (col_suffix, value)


def parse_interaction_types(types_str: str | None) -> set[str] | None:
    """Parse comma-separated interaction types into a set, or None for all."""
    if not types_str:
        return None
    return {t.strip() for t in types_str.split(',') if t.strip()}


def _row_matches(row: dict, taxon_filter: tuple[str, str] | None,
                 interaction_types: set[str] | None) -> bool:
    """Check if a row passes the configured filters."""
    if interaction_types:
        if row.get('interactionTypeName') not in interaction_types:
            return False
    if taxon_filter:
        col_suffix, value = taxon_filter
        source_match = row.get(f'sourceTaxon{col_suffix}') == value
        target_match = row.get(f'targetTaxon{col_suffix}') == value
        if not source_match and not target_match:
            return False
    return True


def _parse_float(val: str | None) -> float | None:
    """Parse a string to float, returning None on failure."""
    if val:
        try:
            return float(val)
        except (ValueError, TypeError):
            return None
    return None


# Columns we actually use — skip the other ~50 columns during parsing
_NEEDED_COLUMNS = frozenset({
    'sourceTaxonId', 'sourceTaxonName', 'sourceTaxonRank',
    'sourceTaxonKingdomName', 'sourceTaxonPhylumName', 'sourceTaxonClassName',
    'sourceTaxonOrderName', 'sourceTaxonFamilyName', 'sourceTaxonGenusName',
    'sourceTaxonSpeciesName', 'sourceTaxonIds',
    'targetTaxonId', 'targetTaxonName', 'targetTaxonRank',
    'targetTaxonKingdomName', 'targetTaxonPhylumName', 'targetTaxonClassName',
    'targetTaxonOrderName', 'targetTaxonFamilyName', 'targetTaxonGenusName',
    'targetTaxonSpeciesName', 'targetTaxonIds',
    'interactionTypeName', 'interactionTypeId', 'referenceCitation',
    'localityName', 'localityId', 'decimalLatitude', 'decimalLongitude', 'eventDate',
})


# --- Cypher queries ---

CREATE_CONSTRAINTS = """
CREATE CONSTRAINT taxon_id IF NOT EXISTS FOR (t:Taxon) REQUIRE t.id IS UNIQUE
"""

CREATE_INDEXES = [
    "CREATE INDEX taxon_name IF NOT EXISTS FOR (t:Taxon) ON (t.name)",
    "CREATE INDEX taxon_rank IF NOT EXISTS FOR (t:Taxon) ON (t.rank)",
    "CREATE INDEX taxon_gbif_keys IF NOT EXISTS FOR (t:Taxon) ON (t.gbifKeys)",
    "CREATE INDEX interaction_type IF NOT EXISTS FOR ()-[r:INTERACTS_WITH]-() ON (r.type)",
]

MERGE_TAXONS_QUERY = """
UNWIND $batch AS row
MERGE (t:Taxon {id: row.id})
ON CREATE SET
    t.name = row.name,
    t.rank = row.rank,
    t.kingdom = row.kingdom,
    t.phylum = row.phylum,
    t.class = row.class,
    t.order = row.order,
    t.family = row.family,
    t.genus = row.genus,
    t.species = row.species,
    t.gbifKeys = row.gbifKeys
"""

CREATE_RELS_QUERY = """
UNWIND $batch AS row
MATCH (source:Taxon {id: row.sourceId})
MATCH (target:Taxon {id: row.targetId})
CREATE (source)-[:INTERACTS_WITH {
    type: row.type,
    typeId: row.typeId,
    citation: row.citation,
    locality: row.locality,
    localityId: row.localityId,
    latitude: row.latitude,
    longitude: row.longitude,
    eventDate: row.eventDate
}]->(target)
"""


def _taxon_id(row: dict, prefix: str) -> str:
    """Resolve taxon ID (prefer explicit ID, fall back to name)."""
    return row.get(f'{prefix}TaxonId') or row.get(f'{prefix}TaxonName', '')


def _taxon_props(row: dict, prefix: str) -> dict:
    """Extract taxon properties from a row for one side of the interaction."""
    return {
        'id': _taxon_id(row, prefix),
        'name': row.get(f'{prefix}TaxonName'),
        'rank': row.get(f'{prefix}TaxonRank'),
        'kingdom': row.get(f'{prefix}TaxonKingdomName'),
        'phylum': row.get(f'{prefix}TaxonPhylumName'),
        'class': row.get(f'{prefix}TaxonClassName'),
        'order': row.get(f'{prefix}TaxonOrderName'),
        'family': row.get(f'{prefix}TaxonFamilyName'),
        'genus': row.get(f'{prefix}TaxonGenusName'),
        'species': row.get(f'{prefix}TaxonSpeciesName'),
        'gbifKeys': parse_gbif_keys(row.get(f'{prefix}TaxonIds')),
    }


def _iter_rows(filepath: Path):
    """Iterate over TSV rows as slim dicts (only needed columns), using csv.reader for speed."""
    skipped = 0
    with gzip_open(filepath, 'rt', encoding='utf-8', errors='replace') as f:
        reader = csv.reader(f, delimiter='\t')
        header = next(reader)
        col_map = [(i, name) for i, name in enumerate(header) if name in _NEEDED_COLUMNS]

        while True:
            try:
                fields = next(reader)
                yield {name: fields[i] for i, name in col_map if i < len(fields)}
            except csv.Error as e:
                skipped += 1
                if skipped <= 10:
                    print(f"\nWarning: Skipping malformed row ({e})")
                elif skipped == 11:
                    print("\nWarning: Suppressing further skip messages...")
                continue
            except StopIteration:
                break
            except (EOFError, gzip.BadGzipFile) as e:
                print(f"\nWarning: File read error ({e}), processing remaining data...")
                break
    if skipped:
        print(f"\nTotal rows skipped due to CSV errors: {skipped}")


def scan_and_collect(filepath: Path, batch_size: int,
                     taxon_filter: tuple[str, str] | None = None,
                     interaction_types: set[str] | None = None,
                     ) -> tuple[dict[str, dict], list[list[dict]], int]:
    """Single pass: collect unique taxons and buffer filtered relationship batches.

    Returns (taxons_dict, rel_batches, matched_count).
    """
    taxons: dict[str, dict] = {}
    rel_batches: list[list[dict]] = []
    batch: list[dict] = []
    total = 0
    matched = 0

    print("Scanning interactions...")
    with tqdm(unit=" rows", desc="Scanning") as pbar:
        for row in _iter_rows(filepath):
            total += 1
            pbar.update(1)
            if not _row_matches(row, taxon_filter, interaction_types):
                continue
            matched += 1

            for prefix in ('source', 'target'):
                props = _taxon_props(row, prefix)
                if props['id'] and props['id'] not in taxons:
                    taxons[props['id']] = props

            batch.append({
                'sourceId': _taxon_id(row, 'source'),
                'targetId': _taxon_id(row, 'target'),
                'type': row.get('interactionTypeName'),
                'typeId': row.get('interactionTypeId'),
                'citation': row.get('referenceCitation'),
                'locality': row.get('localityName'),
                'localityId': row.get('localityId'),
                'latitude': _parse_float(row.get('decimalLatitude')),
                'longitude': _parse_float(row.get('decimalLongitude')),
                'eventDate': row.get('eventDate'),
            })
            if len(batch) >= batch_size:
                rel_batches.append(batch)
                batch = []

    if batch:
        rel_batches.append(batch)

    print(f"  {matched:,} matching rows out of {total:,} total.")
    print(f"  {len(taxons):,} unique taxons, {len(rel_batches)} relationship batches buffered.")
    return taxons, rel_batches, matched


async def setup_schema(driver):
    """Create constraints and indexes."""
    print("Creating constraints and indexes...")
    async with driver.session() as session:
        await session.run(CREATE_CONSTRAINTS)
        for idx_query in CREATE_INDEXES:
            await session.run(idx_query)
    print("Schema setup complete.")


async def _run_write(driver, query: str, batch: list[dict]) -> int:
    """Execute a write transaction with driver-managed retries."""
    async def _work(tx):
        await tx.run(query, batch=batch)
    async with driver.session() as session:
        await session.execute_write(_work)
    return len(batch)


async def _run_concurrent_batches(driver, batches, query: str, max_concurrent: int,
                                  desc: str, total_hint: int | None = None) -> int:
    """Run batches concurrently with a progress bar."""
    tasks: set[asyncio.Task] = set()
    total = 0
    errors = 0

    with tqdm(unit=" rows", desc=desc, total=total_hint) as pbar:
        for batch in batches:
            if len(tasks) >= max_concurrent:
                done, tasks = await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
                for task in done:
                    try:
                        count = task.result()
                        total += count
                        pbar.update(count)
                    except Exception as e:
                        errors += 1
                        print(f"\n  Error: {e}")

            tasks.add(asyncio.create_task(_run_write(driver, query, batch)))

        if tasks:
            done, _ = await asyncio.wait(tasks)
            for task in done:
                try:
                    count = task.result()
                    total += count
                    pbar.update(count)
                except Exception as e:
                    errors += 1
                    print(f"\n  Error: {e}")

    if errors:
        print(f"  {errors} batch(es) failed.")
    return total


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
    batch_size = int(os.getenv('BATCH_SIZE', '25000'))
    max_concurrent = int(os.getenv('MAX_CONCURRENT', '8'))
    input_file = Path(os.getenv('INPUT_FILE', str(DEFAULT_INPUT_FILE)))

    taxon_filter = parse_taxon_filter(os.getenv('GLOBI_TAXON_FILTER', 'order=Lepidoptera'))
    interaction_types = parse_interaction_types(os.getenv('GLOBI_INTERACTION_TYPES'))

    if not password:
        print("Error: NEO4J_PASSWORD environment variable is required")
        print("Set it in .env file or as an environment variable")
        return 1

    if not input_file.exists():
        print(f"Error: Input file not found: {input_file}")
        return 1

    # Print filter summary
    if taxon_filter:
        rank = next(k for k, v in _RANK_TO_COLUMN.items() if v == taxon_filter[0])
        print(f"Taxon filter: {rank} = {taxon_filter[1]} (either source or target)")
    else:
        print("Taxon filter: none (importing all interactions)")
    if interaction_types:
        print(f"Interaction types: {', '.join(sorted(interaction_types))}")
    else:
        print("Interaction types: all")

    print(f"\nConnecting to Neo4j at {uri}...")
    driver = AsyncGraphDatabase.driver(
        uri,
        auth=(user, password),
        max_connection_pool_size=max_concurrent + 4,
        connection_acquisition_timeout=120,
    )

    await driver.verify_connectivity()
    print("Connected successfully.")

    try:
        await setup_schema(driver)

        # Single pass: collect taxons + buffer filtered relationship batches
        taxons, rel_batches, matched = scan_and_collect(
            input_file, batch_size, taxon_filter, interaction_types,
        )

        # MERGE taxon nodes (low concurrency — each taxon is unique, minimal contention)
        print(f"\nCreating {len(taxons):,} taxon nodes...")
        taxon_list = list(taxons.values())
        taxon_batches = [taxon_list[i:i + batch_size] for i in range(0, len(taxon_list), batch_size)]
        await _run_concurrent_batches(
            driver, taxon_batches, MERGE_TAXONS_QUERY, min(max_concurrent, 4),
            desc="Taxons", total_hint=len(taxon_list),
        )

        # CREATE relationships from buffered batches (high concurrency, no lock contention)
        print(f"\nCreating {matched:,} relationships (concurrency: {max_concurrent})...")
        total_rels = await _run_concurrent_batches(
            driver, rel_batches, CREATE_RELS_QUERY, max_concurrent,
            desc="Relationships", total_hint=matched,
        )

        print(f"\nImport complete. {len(taxons):,} taxons, {total_rels:,} relationships.")
        await verify_import(driver)

    finally:
        await driver.close()

    return 0


if __name__ == "__main__":
    exit(asyncio.run(run_import()))