#!/bin/bash
set -e

create_user_and_database() {
  local database=$1
  local user=$2
  local password=$3

  echo "Tao user '$user' va database '$database'..."

  psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$POSTGRES_USER" <<-EOSQL
    DO
    \$\$
    BEGIN
      IF NOT EXISTS (SELECT FROM pg_catalog.pg_roles WHERE rolname = '$user') THEN
        CREATE USER "$user" WITH PASSWORD '$password';
      END IF;
    END
    \$\$;
EOSQL

  psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$POSTGRES_USER" <<-EOSQL
    SELECT 'CREATE DATABASE "$database" OWNER "$user"'
    WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname = '$database')\gexec
EOSQL
}

#                        database         user      password
create_user_and_database airflow          airflow   "$AIRFLOW_DB_PASSWORD"
create_user_and_database superset         superset  "$SUPERSET_DB_PASSWORD"
create_user_and_database iceberg_catalog_lakehouse  iceberg  "$ICEBERG_CATALOG_DB_PASSWORD"

echo "Da tao xong database: airflow, superset, iceberg_catalog_lakehouse"
