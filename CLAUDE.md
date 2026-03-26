# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Project Overview

Data pipelines for biodiversity data infrastructure, extracted from the `sbdi1` monorepo into a standalone publishable project. Two independent Python pipelines that import open biodiversity datasets into purpose-matched databases — graph for relationships, relational for tabular observations:

- **globi-neo4j/** — Imports GloBI species interaction data (~14M rows from Zenodo TSV) into a Neo4j 5 graph. Graph model: `(Taxon)-[:INTERACTS_WITH {type, locality, coordinates}]->(Taxon)`.
- **gbif-postgres/** — Streams GBIF occurrence records from BigQuery's public dataset into PostgreSQL via the Storage Read API + psycopg3 COPY.
- **mcp/** — Configuration for exposing the Neo4j graph to AI agents via the Neo4j MCP Server.

GitHub: `Guthman/biodiversity-data-tools`

## Running the Pipelines

Each component is self-contained with its own `.env`, `requirements.txt`, and `README.md`.

### GloBI → Neo4j

```bash
cd globi-neo4j
pip install -r requirements.txt
docker compose up -d          # starts Neo4j 5 Community on :7474/:7687
python import_neo4j.py        # async batch import (recommended)
```

Alternative pure-Cypher import (Neo4j Browser):
```bash
python preprocess_tsv.py      # re-quotes TSV for LOAD CSV compatibility
# Then paste import_globi.cypher into Neo4j Browser with :auto prefix
```

### GBIF → PostgreSQL

```bash
cd gbif-postgres
pip install -r requirements.txt
# Create target table first (schema in gbif-postgres/README.md)
python bq_to_postgres.py
```

## Architecture Notes

- **No shared code between pipelines.** Each subdirectory is independent with separate dependencies and `.env` files.
- **globi-neo4j has two import paths** that produce the same graph:
  - `import_neo4j.py` — Async Python driver: streams gzipped TSV, batched UNWIND with configurable concurrency (`MAX_CONCURRENT`), exponential-backoff deadlock retry.
  - `import_globi.cypher` — Pure Cypher via `LOAD CSV ... IN TRANSACTIONS`. Requires `preprocess_tsv.py` first to fix TSV quoting.
- **gbif-postgres** uses BigQuery Storage Read API with `row_restriction` for server-side filtering (no full table scan), then streams Arrow batches through psycopg3 `COPY`.
- **Neo4j runs via Docker Compose** with APOC plugins enabled, 2G-16G heap, 8G page cache. Data is mounted at `./data/`.
- Both pipelines use `python-dotenv` for configuration. All credentials live in `.env` files (git-ignored).

## Python

- Python 3.10+ required (type hint syntax like `list[dict]`).
- globi-neo4j deps: `neo4j` (async driver), `tqdm`, `isal` (optional fast gzip), `python-dotenv`.
- gbif-postgres deps: `google-cloud-bigquery-storage`, `pyarrow`, `psycopg[binary]`, `python-dotenv`.
- No test suite, linter config, or build system — these are standalone scripts.

## Repo Conventions

- Present as a real tool, not a portfolio demo — no "showcase" or "demo" language.
- All credentials via `.env` files; never hardcode paths, passwords, or project IDs.
- Data files (`.tsv`, `.tsv.gz`, `data/`) are git-ignored and never committed.
- No "Co-Authored-By: Claude" or similar AI attribution lines in commit messages.