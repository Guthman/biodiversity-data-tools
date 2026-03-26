// GloBI Data Import for Neo4j 5.x
// Run this after placing interactions.tsv in the import folder
//
// Download: https://zenodo.org/records/14640564/files/interactions.tsv.gz
// Extract to: data/import/interactions.tsv

// ============================================
// STEP 0: Clear existing data (if re-importing)
// ============================================
// Run this first if you need to start fresh:

CALL apoc.periodic.iterate(
  'MATCH (n) RETURN n',
  'DETACH DELETE n',
  {batchSize: 10000}
) YIELD batches, total
RETURN batches, total;

// ============================================
// STEP 1: Create constraints and indexes
// ============================================

CREATE CONSTRAINT taxon_id IF NOT EXISTS FOR (t:Taxon) REQUIRE t.id IS UNIQUE;
CREATE INDEX taxon_name IF NOT EXISTS FOR (t:Taxon) ON (t.name);
CREATE INDEX taxon_rank IF NOT EXISTS FOR (t:Taxon) ON (t.rank);
CREATE INDEX taxon_gbif_keys IF NOT EXISTS FOR (t:Taxon) ON (t.gbifKeys);
CREATE INDEX interaction_type IF NOT EXISTS FOR ()-[r:INTERACTS_WITH]-() ON (r.type);

// ============================================
// STEP 2: Load interactions (run in batches)
// ============================================
// Requires preprocessed file: python preprocess_tsv.py
// Run with :auto prefix in Neo4j Browser

:auto LOAD CSV WITH HEADERS FROM 'file:///interactions-clean.tsv.gz' AS row
FIELDTERMINATOR '\t'
CALL {
  WITH row
  MERGE (source:Taxon {id: coalesce(row.sourceTaxonId, row.sourceTaxonName)})
  ON CREATE SET
    source.name = row.sourceTaxonName,
    source.rank = row.sourceTaxonRank,
    source.kingdom = row.sourceTaxonKingdomName,
    source.phylum = row.sourceTaxonPhylumName,
    source.class = row.sourceTaxonClassName,
    source.order = row.sourceTaxonOrderName,
    source.family = row.sourceTaxonFamilyName,
    source.genus = row.sourceTaxonGenusName,
    source.species = row.sourceTaxonSpeciesName,
    source.gbifKeys = [x IN split(coalesce(row.sourceTaxonIds, ''), ' | ')
                       WHERE x STARTS WITH 'GBIF:'
                       | toInteger(substring(x, 5))]

  // Create or merge target taxon
  MERGE (target:Taxon {id: coalesce(row.targetTaxonId, row.targetTaxonName)})
  ON CREATE SET
    target.name = row.targetTaxonName,
    target.rank = row.targetTaxonRank,
    target.kingdom = row.targetTaxonKingdomName,
    target.phylum = row.targetTaxonPhylumName,
    target.class = row.targetTaxonClassName,
    target.order = row.targetTaxonOrderName,
    target.family = row.targetTaxonFamilyName,
    target.genus = row.targetTaxonGenusName,
    target.species = row.targetTaxonSpeciesName,
    target.gbifKeys = [x IN split(coalesce(row.targetTaxonIds, ''), ' | ')
                       WHERE x STARTS WITH 'GBIF:'
                       | toInteger(substring(x, 5))]

  // Create interaction relationship
  CREATE (source)-[r:INTERACTS_WITH {
    type: row.interactionTypeName,
    typeId: row.interactionTypeId,
    citation: row.referenceCitation,
    locality: row.localityName,
    localityId: row.localityId,
    latitude: toFloat(row.decimalLatitude),
    longitude: toFloat(row.decimalLongitude),
    eventDate: row.eventDate
  }]->(target)
} IN TRANSACTIONS OF 10000 ROWS;

// ============================================
// STEP 3: Verify import
// ============================================

// Check node counts
MATCH (t:Taxon) RETURN 'Taxon nodes' AS type, count(t) AS count
UNION ALL
MATCH ()-[r:INTERACTS_WITH]->() RETURN 'Interactions' AS type, count(r) AS count;