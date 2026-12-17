#!/bin/bash
set -e

psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" <<-EOSQL
  CREATE USER repl WITH REPLICATION LOGIN PASSWORD 'repl';
EOSQL

cp /etc/postgresql/pg_hba.conf "$PGDATA/pg_hba.conf"
