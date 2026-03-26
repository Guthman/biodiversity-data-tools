"""
Stream GBIF occurrence data from BigQuery to PostgreSQL using the Storage Read API.

Uses:
- BigQuery Storage Read API with row_restriction (server-side filter)
- psycopg3 COPY for efficient PostgreSQL writes

Environment variables (set in .env file):
    GCP_PROJECT           - Google Cloud project ID (required)
    GCP_CREDENTIALS_FILE  - Path to service account JSON key (required)
    PG_HOST               - PostgreSQL host (required)
    PG_PORT               - PostgreSQL port (default: 5432)
    PG_DB                 - PostgreSQL database name (required)
    PG_USER               - PostgreSQL username (required)
    PG_PASSWORD           - PostgreSQL password (required)
    PG_SCHEMA             - Target schema (default: public)
    PG_TABLE              - Target table (default: gbif_occurrences)
    BQ_TABLE              - BigQuery table reference (required)
    ROW_RESTRICTION       - SQL filter for BigQuery rows (optional)

Usage:
    python bq_to_postgres.py
"""

import os
from pathlib import Path
from google.cloud.bigquery_storage import BigQueryReadClient, types
from google.oauth2 import service_account
import psycopg
import pyarrow as pa
from dotenv import load_dotenv

load_dotenv()

GCP_PROJECT = os.environ["GCP_PROJECT"]
GCP_CREDENTIALS_FILE = os.environ["GCP_CREDENTIALS_FILE"]
BQ_TABLE = os.environ["BQ_TABLE"]
ROW_RESTRICTION = os.getenv(
    "ROW_RESTRICTION",
    "year = 2025 AND taxonrank = 'SPECIES' AND gbifid IS NOT NULL AND countrycode IS NOT NULL"
)

PG_HOST = os.environ["PG_HOST"]
PG_PORT = os.getenv("PG_PORT", "5432")
PG_DB = os.environ["PG_DB"]
PG_USER = os.environ["PG_USER"]
PG_PASSWORD = os.environ["PG_PASSWORD"]
PG_SCHEMA = os.getenv("PG_SCHEMA", "public")
PG_TABLE = os.getenv("PG_TABLE", "gbif_occurrences")

COLUMNS = [
    "gbifid", "datasetkey", "kingdom", "phylum", "class", "order", "family",
    "genus", "species", "taxonrank", "verbatimscientificname",
    "verbatimscientificnameauthorship", "countrycode", "locality",
    "stateprovince", "occurrencestatus", "individualcount", "decimallatitude",
    "decimallongitude", "eventdate", "year", "taxonkey", "specieskey",
    "basisofrecord"
]


def stream_from_bq(client: BigQueryReadClient):
    """Stream rows from BigQuery using Storage Read API with row_restriction."""

    read_options = types.ReadSession.TableReadOptions(
        selected_fields=COLUMNS,
        row_restriction=ROW_RESTRICTION,
    )

    read_session = types.ReadSession(
        table=BQ_TABLE,
        data_format=types.DataFormat.ARROW,
        read_options=read_options,
    )

    session = client.create_read_session(
        parent=f"projects/{GCP_PROJECT}",
        read_session=read_session,
        max_stream_count=4,
    )

    print(f"Filter: {ROW_RESTRICTION}")
    print(f"Streams: {len(session.streams)}")

    for stream in session.streams:
        reader = client.read_rows(stream.name)
        for message in reader.rows().pages:
            yield message.to_arrow()


def copy_to_postgres(arrow_batches, pg_conn):
    """Copy Arrow batches to PostgreSQL using COPY."""

    columns = [f'"{c}"' if c == "order" else c for c in COLUMNS]
    copy_sql = f"COPY {PG_SCHEMA}.{PG_TABLE} ({', '.join(columns)}) FROM STDIN"

    total = 0
    with pg_conn.cursor() as cur:
        for batch in arrow_batches:
            if batch.num_rows == 0:
                continue

            table = pa.Table.from_batches([batch])
            rows = [
                tuple(col[i].as_py() for col in table.columns)
                for i in range(table.num_rows)
            ]

            with cur.copy(copy_sql) as copy:
                for row in rows:
                    copy.write_row(row)

            total += batch.num_rows
            print(f"  {total:,} rows", end='\r')

            pg_conn.commit()
    print(f"\nTotal: {total:,} rows")


def main():
    credentials = service_account.Credentials.from_service_account_file(GCP_CREDENTIALS_FILE)
    bq_client = BigQueryReadClient(credentials=credentials)

    pg_conninfo = f"host={PG_HOST} port={PG_PORT} dbname={PG_DB} user={PG_USER} password={PG_PASSWORD}"

    with psycopg.connect(pg_conninfo) as pg_conn:
        print("Connected to PostgreSQL")
        print("Streaming from BigQuery...")
        copy_to_postgres(stream_from_bq(bq_client), pg_conn)

    print("Done!")


if __name__ == "__main__":
    main()