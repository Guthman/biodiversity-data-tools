# biodiversity-data-tools

Data pipelines for biodiversity data infrastructure. Two complementary tools that bring open biodiversity datasets into queryable databases, each choosing the right storage model for the data:

- **Species interaction networks** (who eats whom, who pollinates what) are naturally a graph &rarr; **Neo4j**
- **Occurrence records** (where and when was a species observed) are tabular &rarr; **PostgreSQL**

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
                    │  globi-neo4j │           │  gbif-postgres  │
                    │             │           │                │
                    │ Async Python│           │ BQ Storage API │
                    │ batch import│           │ → COPY stream  │
                    └──────┬──────┘           └───────┬────────┘
                           │                          │
              ┌────────────┼──────────────────────────┼──────────────┐
              │ docker compose up -d                                  │
              │            │                          │              │
              │     ┌──────▼──────┐           ┌───────▼────────┐     │
              │     │   Neo4j 5   │           │   PostgreSQL   │     │
              │     │             │           │                │     │
              │     │  (Taxon)    │  gbifKeys │  gbif_         │     │
              │     │    ↕        │◄──────────►  occurrences   │     │
              │     │ INTERACTS   │  cross-   │  .taxonkey     │     │
              │     │   _WITH     │  query    │                │     │
              │     └──────┬──────┘           └────────────────┘     │
              └────────────┼─────────────────────────────────────────┘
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

### [gbif-postgres/](gbif-postgres/) &mdash; Occurrence Records Pipeline

Streams [GBIF](https://www.gbif.org/) (Global Biodiversity Information Facility) occurrence data from the public BigQuery dataset into PostgreSQL. Uses the BigQuery Storage Read API for server-side filtering and Arrow-based streaming, with psycopg3 `COPY` for efficient writes.

### [cross_query.py](cross_query.py) &mdash; Cross-Pipeline Queries

Demonstrates querying both databases together. Example: for known pollinator interactions (Neo4j), find where those species have been observed (PostgreSQL). Links the two datasets via GBIF taxon keys stored on Neo4j Taxon nodes.

### MCP Integration

The Neo4j graph can be exposed to AI agents via the [Neo4j MCP Server](https://github.com/neo4j-contrib/mcp-neo4j). See [mcp/](mcp/) for configuration.

## Prerequisites

- Docker and Docker Compose
- Python 3.10+
- Google Cloud service account with BigQuery access (for GBIF pipeline)

## Quick Start

### Full stack (both databases)

```bash
cp .env.example .env   # edit passwords
docker compose up -d   # starts Neo4j + PostgreSQL (table auto-created)
```

Then run the import pipelines and cross-query:

1. **GloBI graph:** `cd globi-neo4j && pip install -r requirements.txt && python import_neo4j.py`
2. **GBIF occurrences:** `cd gbif-postgres && cp .env.example .env` &rarr; configure BQ credentials &rarr; `pip install -r requirements.txt && python bq_to_postgres.py`
3. **Cross-query:** `pip install -r requirements.txt && python cross_query.py`
4. **MCP:** Point an MCP-compatible client at the Neo4j instance

### Individual components

Each component also has its own README and can run standalone.

## Data Sources

| Source | URL | License |
|--------|-----|---------|
| GloBI | https://www.globalbioticinteractions.org/ | [CC0](https://creativecommons.org/publicdomain/zero/1.0/) |
| GloBI Zenodo export | https://zenodo.org/records/11552565 | CC0 |
| GBIF on BigQuery | https://www.gbif.org/tool/6vNTlS1OQF260C4IAGIJKQ | [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/) |

## License

[MIT](LICENSE)