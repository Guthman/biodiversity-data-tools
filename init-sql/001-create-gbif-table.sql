CREATE TABLE IF NOT EXISTS gbif_occurrences (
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

CREATE INDEX IF NOT EXISTS idx_gbif_taxonkey ON gbif_occurrences (taxonkey);
