#!/bin/bash

echo "🔧 Initialisation Cassandra..."

# Attendre que Cassandra soit prêt
sleep 30

# Créer keyspace et table
docker exec cassandra cqlsh -e "
CREATE KEYSPACE IF NOT EXISTS nasdaq
WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1};

USE nasdaq;

CREATE TABLE IF NOT EXISTS stock_prices (
    symbol text,
    date date,
    timestamp timestamp,
    open double,
    high double,
    low double,
    close double,
    volume bigint,
    price_change double,
    price_change_pct double,
    hour int,
    PRIMARY KEY ((symbol, date), timestamp)
) WITH CLUSTERING ORDER BY (timestamp DESC);

CREATE INDEX IF NOT EXISTS idx_timestamp ON stock_prices (timestamp);
"

echo "✅ Cassandra initialisé !"