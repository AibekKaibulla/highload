#!/bin/sh
set -e

if [ ! -s "$PGDATA/PG_VERSION" ]; then
    echo "Waiting for postgres-primary..."
    until pg_isready -h postgres-primary -p 5432 -U polls; do
        sleep 1
    done

    echo "Running pg_basebackup from postgres-primary..."
    rm -rf "$PGDATA"/*
    PGPASSWORD=replicator pg_basebackup \
        -h postgres-primary \
        -p 5432 \
        -U replicator \
        -D "$PGDATA" \
        -Fp -Xs -P -R \
        -S replica_1_slot

    chown -R postgres:postgres "$PGDATA"
    chmod 0700 "$PGDATA"
fi

exec docker-entrypoint.sh postgres \
    -c hot_standby=on \
    -c max_standby_streaming_delay=30s \
    -c shared_preload_libraries=pg_stat_statements \
    -c max_connections=200
