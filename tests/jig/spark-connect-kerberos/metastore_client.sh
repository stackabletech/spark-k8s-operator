#!/usr/bin/env bash
# Logs in from the keytab and runs `SHOW DATABASES` against the kerberized metastore with spark-sql
# in local mode, which has to list the database the Connect client created. This is what shows the
# Hive catalog's DDL reached the metastore: with `spark.sql.catalogImplementation` dropped from the
# server, the client's statements land in an in-memory catalog and run-client still passes.
set -euo pipefail

export KRB5CCNAME=FILE:/tmp/krb5cc
kinit -kt /stackable/kerberos/keytab "$CLIENT_PRINCIPAL"

set +e
out=$(/stackable/spark/bin/spark-sql --master 'local[1]' --driver-memory 512m \
  --driver-java-options "-Djava.security.krb5.conf=$KRB5_CONFIG -Djavax.security.auth.useSubjectCredsOnly=false" \
  --conf spark.sql.catalogImplementation=hive \
  --conf spark.hadoop.hive.metastore.uris=thrift://hive-metastore:9083 \
  --conf spark.hadoop.hive.metastore.connect.retries=1 \
  --conf spark.hadoop.hadoop.security.authentication=kerberos \
  --conf spark.hadoop.hive.metastore.sasl.enabled=true \
  --conf "spark.hadoop.hive.metastore.kerberos.principal=$METASTORE_PRINCIPAL" \
  --conf spark.sql.warehouse.dir=/tmp/warehouse \
  -e 'SHOW DATABASES' 2>&1)
status=$?
set -e

if [ $status -ne 0 ] || ! grep -qx 'kerb' <<<"$out"; then
  grep -E 'Exception|Error' <<<"$out" | sort -u | tail -n 5 >&2 || true
  echo "spark-sql exited $status, and the metastore listed no database 'kerb'" >&2
  exit 1
fi
echo "the metastore lists: $(grep -xE '[a-z_]+' <<<"$out" | tr '\n' ' ')"
