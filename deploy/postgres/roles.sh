#!/bin/sh
# Creates the login roles. The migration grants rights to the two group roles.
set -eu
psql -v ON_ERROR_STOP=1 -v api="$API_PASSWORD" -v worker="$WORKER_PASSWORD" --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" <<'SQL'
CREATE ROLE vectordb_app NOLOGIN;
CREATE ROLE vectordb_worker NOLOGIN;
CREATE ROLE vectordb_api LOGIN PASSWORD :'api' IN ROLE vectordb_app;
CREATE ROLE vectordb_jobs LOGIN PASSWORD :'worker' IN ROLE vectordb_worker;
SQL
