# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Project Overview

Data pipelines for biodiversity data infrastructure, extracted from the `sbdi1` monorepo into a standalone publishable project. Two independent Python pipelines that import open biodiversity datasets into purpose-matched databases — graph for relationships, relational for tabular observations:

- **globi-neo4j/** — Imports GloBI species interaction data (~14M rows from Zenodo TSV) into a Neo4j 5 graph. Graph model: `(Taxon)-[:INTERACTS_WITH {type, locality, coordinates}]->(Taxon)`. Parses GBIF backbone keys from the TSV into `gbifKeys` list property for cross-linking.
- **gbif-postgres/** — Streams GBIF occurrence records from BigQuery's public dataset into PostgreSQL via the Storage Read API + psycopg3 COPY.
- **cross_query.py** — Queries both databases together: finds interactions in Neo4j, then looks up observations in Postgres via shared GBIF taxon keys.
- **mcp/** — Configuration for exposing the Neo4j graph to AI agents via the Neo4j MCP Server.

GitHub: `Guthman/biodiversity-data-tools`

## Running the Pipelines

### Full stack

```bash
cp .env.example .env          # edit passwords
docker compose up -d          # starts Neo4j + PostgreSQL (table auto-created)
```

### Individual pipelines

Each component is self-contained with its own `.env`, `requirements.txt`, and `README.md`.

```bash
cd globi-neo4j && pip install -r requirements.txt && python import_neo4j.py
cd gbif-postgres && pip install -r requirements.txt && python bq_to_postgres.py
```

### Cross-pipeline queries

```bash
pip install -r requirements.txt   # root requirements (neo4j + psycopg)
python cross_query.py             # queries both databases
```

The cross-link works via GBIF taxon keys: `import_neo4j.py` parses `GBIF:*` identifiers from the GloBI TSV's `sourceTaxonIds`/`targetTaxonIds` columns and stores them as `gbifKeys` on Taxon nodes. `cross_query.py` joins on `WHERE taxonkey = ANY(gbifKeys)`.

## Architecture Notes

- **Pipelines are independent** with separate dependencies and `.env` files. `cross_query.py` at root is the only code that connects to both databases.
- **globi-neo4j has two import paths** that produce the same graph:
  - `import_neo4j.py` — Async Python driver: streams gzipped TSV, batched UNWIND with configurable concurrency (`MAX_CONCURRENT`), exponential-backoff deadlock retry.
  - `import_globi.cypher` — Pure Cypher via `LOAD CSV ... IN TRANSACTIONS`. Requires `preprocess_tsv.py` first to fix TSV quoting.
- **gbif-postgres** uses BigQuery Storage Read API with `row_restriction` for server-side filtering (no full table scan), then streams Arrow batches through psycopg3 `COPY`.
- **Root `docker-compose.yml`** brings up both Neo4j and PostgreSQL. `globi-neo4j/docker-compose.yml` still works standalone. Neo4j has APOC plugins, 2G-16G heap, 8G page cache.
- **`init-sql/`** contains the PostgreSQL table creation script, auto-run on first `docker compose up`.
- Both pipelines use `python-dotenv` for configuration. All credentials live in `.env` files (git-ignored).

## Python

- Python 3.10+ required (type hint syntax like `list[dict]`).
- globi-neo4j deps: `neo4j` (async driver), `tqdm`, `isal` (optional fast gzip), `python-dotenv`.
- gbif-postgres deps: `google-cloud-bigquery-storage`, `pyarrow`, `psycopg[binary]`, `python-dotenv`.
- Root `requirements.txt`: `neo4j`, `psycopg[binary]`, `python-dotenv` (for `cross_query.py`).
- No test suite, linter config, or build system — these are standalone scripts.

## Repo Conventions

- Present as a real tool, not a portfolio demo — no "showcase" or "demo" language.
- All credentials via `.env` files; never hardcode paths, passwords, or project IDs.
- Data files (`.tsv`, `.tsv.gz`, `data/`) are git-ignored and never committed.
- No "Co-Authored-By: Claude" or similar AI attribution lines in commit messages.