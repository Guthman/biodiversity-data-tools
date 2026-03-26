# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Project Overview

Data pipelines for biodiversity data infrastructure, extracted from the `sbdi1` monorepo into a standalone publishable project. Two independent Python pipelines that import open biodiversity datasets into purpose-matched databases — graph for relationships, embedded analytical for tabular observations:

- **globi-neo4j/** — Imports GloBI species interaction data (~14M rows from Zenodo TSV) into a Neo4j 5 graph. Graph model: `(Taxon)-[:INTERACTS_WITH {type, locality, coordinates}]->(Taxon)`. Parses GBIF backbone keys from the TSV into `gbifKeys` list property for cross-linking.
- **gbif-duckdb/** — Streams GBIF occurrence records from BigQuery's public dataset into a local DuckDB file via the Storage Read API + native Arrow ingestion.
- **cross_query.py** — Queries both databases together: finds interactions in Neo4j, then looks up observations in DuckDB via shared GBIF taxon keys.
- **mcp/** — Configuration for exposing the Neo4j graph to AI agents via the Neo4j MCP Server.

GitHub: `Guthman/biodiversity-data-tools`

## Running the Pipelines

### Full stack

```bash
cp .env.example .env          # edit Neo4j password
docker compose up -d          # starts Neo4j
```

### Individual pipelines

Each component is self-contained with its own `.env`, `requirements.txt`, and `README.md`.

```bash
cd globi-neo4j && pip install -r requirements.txt && python download_data.py && python import_neo4j.py
cd gbif-duckdb && pip install -r requirements.txt && python bq_to_duckdb.py
```

### Cross-pipeline queries

```bash
pip install -r requirements.txt   # root requirements (neo4j + duckdb)
python cross_query.py             # queries both databases
```

The cross-link works via GBIF taxon keys: `import_neo4j.py` parses `GBIF:*` identifiers from the GloBI TSV's `sourceTaxonIds`/`targetTaxonIds` columns and stores them as `gbifKeys` on Taxon nodes. `cross_query.py` joins on `WHERE taxonkey IN (SELECT unnest(gbifKeys))`.

## Architecture Notes

- **Pipelines are independent** with separate dependencies and `.env` files. `cross_query.py` at root is the only code that connects to both databases.
- **globi-neo4j has two import paths** that produce the same graph:
  - `import_neo4j.py` — Async Python driver: streams gzipped TSV, batched UNWIND with configurable concurrency (`MAX_CONCURRENT`), exponential-backoff deadlock retry.
  - `import_globi.cypher` — Pure Cypher via `LOAD CSV ... IN TRANSACTIONS`. Requires `preprocess_tsv.py` first to fix TSV quoting.
- **gbif-duckdb** uses BigQuery Storage Read API with `row_restriction` for server-side filtering (no full table scan), then ingests Arrow batches directly into DuckDB (no row-by-row conversion). Output is a single `.duckdb` file — no database server needed.
- **Root `docker-compose.yml`** brings up Neo4j only. `globi-neo4j/docker-compose.yml` still works standalone. Neo4j has APOC plugins, 2G-16G heap, 8G page cache.
- Both pipelines use `python-dotenv` for configuration. All credentials live in `.env` files (git-ignored).

## Python

- Python 3.10+ required (type hint syntax like `list[dict]`).
- globi-neo4j deps: `neo4j` (async driver), `tqdm`, `isal` (optional fast gzip), `datahugger-ng`, `python-dotenv`.
- gbif-duckdb deps: `google-cloud-bigquery-storage`, `pyarrow`, `duckdb`, `tqdm`, `python-dotenv`.
- Root `requirements.txt`: `neo4j`, `duckdb`, `python-dotenv` (for `cross_query.py`).
- No test suite, linter config, or build system — these are standalone scripts.

## Repo Conventions

- Present as a real tool, not a portfolio demo — no "showcase" or "demo" language.
- All credentials via `.env` files; never hardcode paths, passwords, or project IDs.
- Data files (`.tsv`, `.tsv.gz`, `data/`, `*.duckdb`) are git-ignored and never committed.
