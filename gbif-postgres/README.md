# gbif-postgres

Stream [GBIF](https://www.gbif.org/) occurrence data from the public BigQuery dataset into PostgreSQL.

## How It Works

1. **BigQuery Storage Read API** streams filtered rows as Arrow batches (server-side filtering, no full table scan)
2. **psycopg3 COPY** writes batches directly into PostgreSQL

This avoids downloading large exports. The row filter runs server-side in BigQuery, so you only transfer the data you need.

## Setup

```bash
# 1. Configure
cp .env.example .env
# Edit .env with your GCP and PostgreSQL credentials

# 2. Install dependencies
pip install -r requirements.txt

# 3. Create target table in PostgreSQL
# (see schema below)

# 4. Run
python bq_to_postgres.py
```

## Prerequisites

- A Google Cloud project with BigQuery access
- A service account key with `bigquery.readSession.create` permission
- A PostgreSQL instance with the target table created (the root `docker-compose.yml` handles this automatically)

## Target Table Schema

```sql
CREATE TABLE gbif_occurrences (
    gbifid                              BIGINT PRIMARY KEY,
    datasetkey                          UUID,
    kingdom                             TEXT,
    phylum                              TEXT,
    class                               TEXT,
    "order"                             TEXT,
    family                              TEXT,
    genus                               TEXT,
    species                             TEXT,
    taxonrank                           TEXT,
    verbatimscientificname              TEXT,
    verbatimscientificnameauthorship    TEXT,
    countrycode                         TEXT,
    locality                            TEXT,
    stateprovince                       TEXT,
    occurrencestatus                    TEXT,
    individualcount                     INTEGER,
    decimallatitude                     DOUBLE PRECISION,
    decimallongitude                    DOUBLE PRECISION,
    eventdate                           TEXT,
    year                                INTEGER,
    taxonkey                            INTEGER,
    specieskey                          INTEGER,
    basisofrecord                       TEXT
);
```

## Configuration

All settings via environment variables (see `.env.example`):

| Variable | Required | Description |
|----------|----------|-------------|
| `GCP_PROJECT` | Yes | Google Cloud project ID |
| `GCP_CREDENTIALS_FILE` | Yes | Path to service account JSON key |
| `BQ_TABLE` | Yes | BigQuery table reference |
| `ROW_RESTRICTION` | No | SQL filter for server-side row filtering |
| `PG_HOST` | Yes | PostgreSQL host |
| `PG_PORT` | No | PostgreSQL port (default: 5432) |
| `PG_DB` | Yes | Database name |
| `PG_USER` | Yes | Username |
| `PG_PASSWORD` | Yes | Password |
| `PG_SCHEMA` | No | Target schema (default: public) |
| `PG_TABLE` | No | Target table (default: gbif_occurrences) |