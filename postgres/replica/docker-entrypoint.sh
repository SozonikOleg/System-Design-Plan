#!/bin/bash
set -euo pipefail

PRIMARY_HOST="${PRIMARY_HOST:-postgres}"
PRIMARY_PORT="${PRIMARY_PORT:-5432}"
REPL_USER="${REPL_USER:-repl}"
REPL_PASSWORD="${REPL_PASSWORD:-repl}"
PGDATA="${PGDATA:-/var/lib/postgresql/data}"

until pg_isready -h "$PRIMARY_HOST" -p "$PRIMARY_PORT" -U app; do
  echo "Waiting for primary $PRIMARY_HOST..."
  sleep 2
done

if [ ! -s "$PGDATA/PG_VERSION" ]; then
  echo "Taking base backup from primary..."
  rm -rf "$PGDATA"/*
  export PGPASSWORD="$REPL_PASSWORD"
  pg_basebackup \
    -h "$PRIMARY_HOST" \
    -p "$PRIMARY_PORT" \
    -U "$REPL_USER" \
    -D "$PGDATA" \
    -Fp -Xs -P -R
  unset PGPASSWORD
  chmod 700 "$PGDATA"
  echo "Replica initialized."
fi

exec docker-entrypoint.sh postgres \
  -c hot_standby=on \
  -c primary_conninfo="host=${PRIMARY_HOST} port=${PRIMARY_PORT} user=${REPL_USER} password=${REPL_PASSWORD}"
