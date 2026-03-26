#!/usr/bin/env python3
"""
Cross-database query: find recent observations of species involved in interactions.

Connects to both Neo4j (GloBI interaction graph) and PostgreSQL (GBIF occurrences)
to answer: "For known pollinator interactions, where have those species been observed?"

Prerequisites:
    - Neo4j loaded with GloBI data (including gbifKeys on Taxon nodes)
    - PostgreSQL loaded with GBIF occurrence data
    - Both databases running (via root docker-compose or standalone)

Environment variables (set in .env file):
    NEO4J_URI, NEO4J_USER, NEO4J_PASSWORD
    PG_HOST, PG_PORT, PG_DB, PG_USER, PG_PASSWORD

Usage:
    python cross_query.py
"""

import os
from pathlib import Path
from dotenv import load_dotenv
from neo4j import GraphDatabase
import psycopg

SCRIPT_DIR = Path(__file__).parent
load_dotenv(SCRIPT_DIR / '.env')


def get_pollinators(neo4j_driver, limit=10):
    """Find pollination interactions where both taxa have GBIF keys."""
    query = """
    MATCH (pollinator:Taxon)-[r:INTERACTS_WITH]->(plant:Taxon)
    WHERE r.type IN ['pollinates', 'pollinatedBy']
      AND pollinator.gbifKeys IS NOT NULL AND size(pollinator.gbifKeys) > 0
      AND plant.gbifKeys IS NOT NULL AND size(plant.gbifKeys) > 0
    RETURN pollinator.name AS pollinator,
           pollinator.gbifKeys AS pollinatorKeys,
           plant.name AS plant,
           plant.gbifKeys AS plantKeys
    LIMIT $limit
    """
    with neo4j_driver.session() as session:
        result = session.run(query, limit=limit)
        return [dict(record) for record in result]


def find_observations(pg_conn, gbif_keys, limit=5):
    """Find recent GBIF observations for a set of GBIF taxon keys."""
    query = """
    SELECT species, countrycode, stateprovince, decimallatitude, decimallongitude,
           eventdate, year
    FROM gbif_occurrences
    WHERE taxonkey = ANY(%s)
    ORDER BY year DESC NULLS LAST, eventdate DESC NULLS LAST
    LIMIT %s
    """
    with pg_conn.cursor() as cur:
        cur.execute(query, (gbif_keys, limit))
        columns = [desc[0] for desc in cur.description]
        return [dict(zip(columns, row)) for row in cur.fetchall()]


def main():
    neo4j_uri = os.getenv('NEO4J_URI', 'bolt://localhost:7687')
    neo4j_user = os.getenv('NEO4J_USER', 'neo4j')
    neo4j_password = os.getenv('NEO4J_PASSWORD')
    if not neo4j_password:
        print("Error: NEO4J_PASSWORD required")
        return 1

    pg_conninfo = (
        f"host={os.getenv('PG_HOST', 'localhost')} "
        f"port={os.getenv('PG_PORT', '5432')} "
        f"dbname={os.getenv('PG_DB', 'biodiversity')} "
        f"user={os.getenv('PG_USER', 'postgres')} "
        f"password={os.getenv('PG_PASSWORD', '')}"
    )

    neo4j_driver = GraphDatabase.driver(neo4j_uri, auth=(neo4j_user, neo4j_password))
    neo4j_driver.verify_connectivity()

    with psycopg.connect(pg_conninfo) as pg_conn:
        print("Finding pollination interactions with GBIF cross-references...\n")
        interactions = get_pollinators(neo4j_driver, limit=10)

        if not interactions:
            print("No pollination interactions with GBIF keys found.")
            print("Ensure GloBI data was imported with gbifKeys parsing enabled.")
            neo4j_driver.close()
            return 1

        for interaction in interactions:
            pollinator = interaction['pollinator']
            plant = interaction['plant']
            print(f"  {pollinator}  -[pollinates]->  {plant}")

            for label, name, keys in [
                ("Pollinator", pollinator, interaction['pollinatorKeys']),
                ("Plant", plant, interaction['plantKeys']),
            ]:
                obs = find_observations(pg_conn, keys)
                if obs:
                    print(f"    {label} observations ({len(obs)} most recent):")
                    for o in obs:
                        loc = ', '.join(filter(None, [o['stateprovince'], o['countrycode']]))
                        coords = ""
                        if o['decimallatitude'] and o['decimallongitude']:
                            coords = f" ({o['decimallatitude']:.2f}, {o['decimallongitude']:.2f})"
                        print(f"      {o['eventdate'] or o['year'] or '?'} | {loc}{coords}")
                else:
                    print(f"    {label}: no GBIF observations found (keys: {keys})")
            print()

    neo4j_driver.close()
    print("Done.")
    return 0


if __name__ == "__main__":
    exit(main())
