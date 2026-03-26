# biodiversity-data-tools

Data pipelines for biodiversity data infrastructure. Two complementary tools that bring open biodiversity datasets into queryable databases, each choosing the right storage model for the data:

- **Species interaction networks** (who eats whom, who pollinates what) are naturally a graph &rarr; **Neo4j**
- **Occurrence records** (where and when was a species observed) are tabular &rarr; **DuckDB**

```
                    ┌─────────────────────────────────────────────┐
                    │              Data Sources                    │
                    │                                             │
                    │   GloBI (Zenodo)        GBIF (BigQuery)     │
                    │   ~14M interactions      billions of         │
                    │   TSV export             occurrence records  │
                    └──────┬──────────────────────────┬───────────┘
                           │                          │
                    ┌──────▼──────┐           ┌───────▼────────┐
                    │  globi-neo4j │           │   gbif-duckdb   │
                    │             │           │                │
                    │ Async Python│           │ BQ Storage API │
                    │ batch import│           │ → Arrow ingest │
                    └──────┬──────┘           └───────┬────────┘
                           │                          │
              ┌────────────┼──────────────────────────┼──────────────┐
              │            │                          │              │
              │     ┌──────▼──────┐            ┌──────▼───────┐     │
              │     │   Neo4j 5   │            │   DuckDB     │     │
              │     │  (Docker)   │  gbifKeys  │  (.duckdb    │     │
              │     │  (Taxon)    │◄──────────►│   file)      │     │
              │     │    ↕        │  cross-    │  gbif_       │     │
              │     │ INTERACTS   │  query     │  occurrences │     │
              │     │   _WITH     │            │  .taxonkey   │     │
              │     └──────┬──────┘            └──────────────┘     │
              └────────────┼────────────────────────────────────────┘
                           │
                    ┌──────▼──────┐
                    │  MCP Server │
                    │  (Neo4j)    │
                    │             │
                    │  AI agents  │
                    │  query the  │
                    │  graph      │
                    └─────────────┘
```

## Components

### [globi-neo4j/](globi-neo4j/) &mdash; Species Interaction Graph

Loads [GloBI](https://www.globalbioticinteractions.org/) (Global Biotic Interactions) data into a Neo4j property graph. The dataset contains ~14 million recorded interactions between species: predation, pollination, parasitism, and more.

**Graph model:** `(Taxon)-[:INTERACTS_WITH {type, locality, coordinates}]->(Taxon)` with full taxonomic hierarchy from kingdom to species. Each Taxon node stores parsed GBIF backbone keys (`gbifKeys`) for cross-linking with occurrence data.

**Two import paths:**
- `import_neo4j.py` &mdash; Async Python driver with batched UNWIND, concurrent workers, and deadlock retry
- `import_globi.cypher` &mdash; Pure Cypher via LOAD CSV with `IN TRANSACTIONS`

### [gbif-duckdb/](gbif-duckdb/) &mdash; Occurrence Records Pipeline

Streams [GBIF](https://www.gbif.org/) (Global Biodiversity Information Facility) occurrence data from the public BigQuery dataset into a local DuckDB database. Uses the BigQuery Storage Read API for server-side filtering, then ingests Arrow batches directly into DuckDB with no row-by-row conversion. No database server or Docker required.

### [cross_query.py](cross_query.py) &mdash; Cross-Pipeline Queries

Queries both databases together. Example: for known pollinator interactions (Neo4j), find where those species have been observed (DuckDB). Links the two datasets via GBIF taxon keys stored on Neo4j Taxon nodes.

### [cross_query_explorer.ipynb](cross_query_explorer.ipynb) &mdash; Interactive Explorer

Jupyter notebook that cross-queries both databases and visualises the results with Plotly: observation maps, family/province breakdowns, interaction type profiles, and a species interaction network graph linking Suriname Lepidoptera to their ecological partners in GloBI.

### MCP Integration

The Neo4j graph can be exposed to AI agents via the [Neo4j MCP Server](https://github.com/neo4j-contrib/mcp-neo4j). See [mcp/](mcp/) for configuration.

## Prerequisites

- Docker and Docker Compose (for Neo4j)
- Python 3.10+
- Google Cloud service account with BigQuery access (for GBIF pipeline)

## Quick Start

### Start Neo4j

```bash
cp .env.example .env   # edit Neo4j password
docker compose up -d   # starts Neo4j
```

### Run the pipelines

1. **GloBI graph:** `cd globi-neo4j && pip install -r requirements.txt && python download_data.py && python import_neo4j.py`
2. **GBIF occurrences:** `cd gbif-duckdb && cp .env.example .env` &rarr; configure BQ credentials &rarr; `pip install -r requirements.txt && python bq_to_duckdb.py`
3. **Cross-query:** `pip install -r requirements.txt && python cross_query.py`
4. **MCP:** Point an MCP-compatible client at the Neo4j instance

### Individual components

Each component also has its own README and can run standalone.

## Data Sources

| Source | URL | License |
|--------|-----|---------|
| GloBI interactions export | https://zenodo.org/records/14640564 | [CC0](https://creativecommons.org/publicdomain/zero/1.0/) |
| GBIF on BigQuery | https://console.cloud.google.com/marketplace/product/bigquery-public-data/gbif-occurrences | [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/) |

## License

[MIT](LICENSE)
