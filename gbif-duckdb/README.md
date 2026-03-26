# gbif-duckdb

Stream [GBIF](https://www.gbif.org/) occurrence data from the public BigQuery dataset into a local DuckDB database.

## How It Works

1. **BigQuery Storage Read API** streams filtered rows as Arrow batches (server-side filtering, no full table scan)
2. **DuckDB** ingests Arrow batches directly — no row-by-row conversion, no external database server

This avoids downloading large exports. The row filter runs server-side in BigQuery, so you only transfer the data you need. The result is a single `.duckdb` file you can query with SQL.

> **Default filter:** The default `ROW_RESTRICTION` fetches Lepidoptera (moths and butterflies) at species rank. This keeps the dataset manageable (~millions of records rather than billions). Override via `.env` to fetch other taxa or broader subsets.

## Setup

```bash
# 1. Configure
cp .env.example .env
# Edit .env with your GCP credentials

# 2. Install dependencies
pip install -r requirements.txt

# 3. Run
python bq_to_duckdb.py
```

## Prerequisites

- A Google Cloud project with BigQuery access
- A service account key with `bigquery.readSession.create` permission

## Configuration

All settings via environment variables (see `.env.example`):

| Variable | Required | Description |
|----------|----------|-------------|
| `GCP_PROJECT` | Yes | Google Cloud project ID |
| `GCP_CREDENTIALS_FILE` | Yes | Path to service account JSON key |
| `BQ_TABLE` | Yes | BigQuery table reference |
| `ROW_RESTRICTION` | No | SQL filter for server-side row filtering |
| `DUCKDB_FILE` | No | Output database path (default: `data/gbif_occurrences.duckdb`) |

## Querying

```python
import duckdb

conn = duckdb.connect("data/gbif_occurrences.duckdb", read_only=True)
conn.sql("SELECT species, countrycode, count(*) FROM gbif_occurrences GROUP BY ALL ORDER BY 3 DESC LIMIT 10").show()
```

Or from the CLI:

```bash
duckdb data/gbif_occurrences.duckdb "SELECT count(*) FROM gbif_occurrences"
```
