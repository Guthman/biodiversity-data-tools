"""
Stream GBIF occurrence data from BigQuery into a local DuckDB database.

Uses:
- BigQuery Storage Read API with row_restriction (server-side filter)
- DuckDB native Arrow ingestion (zero-copy, no row-by-row conversion)

Environment variables (set in .env file):
    GCP_PROJECT           - Google Cloud project ID (required)
    GCP_CREDENTIALS_FILE  - Path to service account JSON key (required)
    BQ_TABLE              - BigQuery table reference (default: GBIF public occurrences)
    ROW_RESTRICTION       - SQL filter for BigQuery rows (optional)
    MIN_YEAR              - Only include records from this year onward (default: none).
                               Enables partition pruning on partitioned tables.
    DUCKDB_FILE           - Output database path (default: data/gbif_occurrences.duckdb)

Usage:
    python bq_to_duckdb.py
"""

import os
from pathlib import Path

import duckdb
from dotenv import load_dotenv
from google.cloud.bigquery_storage import BigQueryReadClient, types
from google.oauth2 import service_account
from tqdm.auto import tqdm

SCRIPT_DIR = Path(__file__).parent
load_dotenv(SCRIPT_DIR / '.env')

GCP_PROJECT = os.environ["GCP_PROJECT"]
# python-dotenv converts \r \n \t in double-quoted values to control chars;
# restore literal backslashes for Windows paths
_cred_raw = os.environ["GCP_CREDENTIALS_FILE"]
GCP_CREDENTIALS_FILE = Path(_cred_raw.replace('\r', '\\r').replace('\n', '\\n').replace('\t', '\\t'))
BQ_TABLE = os.getenv(
    "BQ_TABLE",
    "projects/bigquery-public-data/datasets/gbif/tables/occurrences"
)
ROW_RESTRICTION = os.getenv(
    "ROW_RESTRICTION",
    "`order` = 'Lepidoptera' AND countrycode = 'SR' AND taxonrank = 'SPECIES' AND gbifid IS NOT NULL"
)
MIN_YEAR = os.getenv("MIN_YEAR")

DEFAULT_DB = SCRIPT_DIR / 'data' / 'gbif_occurrences.duckdb'
DUCKDB_FILE = Path(os.getenv('DUCKDB_FILE', str(DEFAULT_DB)))

COLUMNS = [
    "gbifid", "datasetkey", "kingdom", "phylum", "class", "order", "family",
    "genus", "species", "taxonrank", "verbatimscientificname",
    "verbatimscientificnameauthorship", "countrycode", "locality",
    "stateprovince", "occurrencestatus", "individualcount", "decimallatitude",
    "decimallongitude", "eventdate", "year", "taxonkey", "specieskey",
    "basisofrecord"
]

CREATE_TABLE = """
CREATE TABLE IF NOT EXISTS gbif_occurrences (
    gbifid                           BIGINT PRIMARY KEY,
    datasetkey                       UUID,
    kingdom                          VARCHAR,
    phylum                           VARCHAR,
    class                            VARCHAR,
    "order"                          VARCHAR,
    family                           VARCHAR,
    genus                            VARCHAR,
    species                          VARCHAR,
    taxonrank                        VARCHAR,
    verbatimscientificname           VARCHAR,
    verbatimscientificnameauthorship VARCHAR,
    countrycode                      VARCHAR,
    locality                         VARCHAR,
    stateprovince                    VARCHAR,
    occurrencestatus                 VARCHAR,
    individualcount                  INTEGER,
    decimallatitude                  DOUBLE,
    decimallongitude                 DOUBLE,
    eventdate                        VARCHAR,
    year                             INTEGER,
    taxonkey                         INTEGER,
    specieskey                       INTEGER,
    basisofrecord                    VARCHAR
)
"""


def stream_from_bq(client: BigQueryReadClient):
    """Stream rows from BigQuery using Storage Read API with row_restriction."""

    restriction = ROW_RESTRICTION
    if MIN_YEAR:
        year_clause = f"year >= {int(MIN_YEAR)}"
        restriction = f"{restriction} AND {year_clause}" if restriction else year_clause

    read_options = types.ReadSession.TableReadOptions(
        selected_fields=COLUMNS,
        row_restriction=restriction,
    )

    read_session = types.ReadSession(
        table=BQ_TABLE,
        data_format=types.DataFormat.ARROW,
        read_options=read_options,
    )

    session = client.create_read_session(
        parent=f"projects/{GCP_PROJECT}",
        read_session=read_session,
        max_stream_count=int(os.getenv("BQ_STREAMS", "1")),
    )

    print(f"Filter: {restriction}")
    print(f"Streams: {len(session.streams)}")

    for stream in session.streams:
        reader = client.read_rows(stream.name)
        for message in reader.rows().pages:
            yield message.to_arrow()


def insert_arrow_batches(conn: duckdb.DuckDBPyConnection, arrow_batches):
    """Insert Arrow batches directly into DuckDB."""
    total = 0
    with tqdm(unit=" rows") as pbar:
        for batch in arrow_batches:
            if batch.num_rows == 0:
                continue

            conn.sql("INSERT INTO gbif_occurrences SELECT * FROM batch")

            total += batch.num_rows
            pbar.update(batch.num_rows)

    print(f"Total: {total:,} rows")


def main():
    credentials = service_account.Credentials.from_service_account_file(GCP_CREDENTIALS_FILE)
    bq_client = BigQueryReadClient(credentials=credentials)

    DUCKDB_FILE.parent.mkdir(parents=True, exist_ok=True)
    conn = duckdb.connect(str(DUCKDB_FILE))

    try:
        conn.execute(CREATE_TABLE)
        conn.execute("CREATE INDEX IF NOT EXISTS idx_gbif_taxonkey ON gbif_occurrences (taxonkey)")

        print(f"Database: {DUCKDB_FILE}")
        print("Streaming from BigQuery...")
        insert_arrow_batches(conn, stream_from_bq(bq_client))

        row_count = conn.execute("SELECT count(*) FROM gbif_occurrences").fetchone()[0]
        print(f"Verified: {row_count:,} rows in gbif_occurrences")
    finally:
        conn.close()

    print("Done!")


if __name__ == "__main__":
    main()
