# globi-neo4j

Import [GloBI](https://www.globalbioticinteractions.org/) species interaction data into a Neo4j 5.x graph database.

## Data

The dataset is `interactions.tsv.gz` (~2.5 GB compressed, ~14M rows) from [Zenodo](https://zenodo.org/records/11552565).

## Setup

> To run Neo4j alongside PostgreSQL, use the root `docker-compose.yml` instead. The standalone compose file here works the same way for Neo4j-only use.

```bash
# 1. Configure
cp .env.example .env
# Edit .env with your Neo4j password

# 2. Start Neo4j
docker compose up -d

# 3. Install Python dependencies
pip install -r requirements.txt

# 4. Download data
python download_data.py

# 5. Run import
python import_neo4j.py
```

## Import Options

**Python driver (recommended):** Streams from gzipped TSV, async batch processing with configurable concurrency and automatic deadlock retry.

```bash
python import_neo4j.py
```

**Pure Cypher:** For use in Neo4j Browser or cypher-shell. Requires preprocessing first:

```bash
python preprocess_tsv.py  # Clean TSV quoting for LOAD CSV
# Then paste import_globi.cypher into Neo4j Browser (http://localhost:7474)
```

## Connection

| Property | Value |
|----------|-------|
| Browser | http://localhost:7474 |
| Bolt | bolt://localhost:7687 |

## Sample Queries

```cypher
-- Interaction types and counts
MATCH ()-[r:INTERACTS_WITH]->()
RETURN r.type, count(*) ORDER BY count(*) DESC LIMIT 10;

-- What does the honeybee interact with?
MATCH (s:Taxon)-[r:INTERACTS_WITH]->(t:Taxon)
WHERE s.name CONTAINS 'Apis mellifera'
RETURN s.name, r.type, t.name LIMIT 20;

-- Predator-prey relationships
MATCH (predator:Taxon)-[r:INTERACTS_WITH {type: 'preysOn'}]->(prey:Taxon)
RETURN predator.name, prey.name LIMIT 20;
```

## Configuration

All settings via environment variables (see `.env.example`):

| Variable | Default | Description |
|----------|---------|-------------|
| `NEO4J_URI` | `bolt://localhost:7687` | Neo4j connection URI |
| `NEO4J_USER` | `neo4j` | Neo4j username |
| `NEO4J_PASSWORD` | - | Neo4j password (required) |
| `BATCH_SIZE` | `10000` | Rows per import batch |
| `MAX_CONCURRENT` | `8` | Concurrent batch imports |
| `INPUT_FILE` | `data/import/interactions.tsv.gz` | Input file path |