#!/usr/bin/env bash
# Copy (or build) Flink CDC jars into this playground's lib/.
set -euo pipefail

HERE="$(cd "$(dirname "$0")" && pwd)"
ROOT="$(cd "$HERE/../../.." && pwd)"
LIB="$HERE/flink-cdc/lib"
BIN="$HERE/flink-cdc/bin"
CONF="$HERE/flink-cdc/conf"

TIDB_JAR="$ROOT/flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-tidb/target/flink-cdc-pipeline-connector-tidb-3.7-SNAPSHOT.jar"
MONGO_JAR="$ROOT/flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-mongodb/target/flink-cdc-pipeline-connector-mongodb-3.7-SNAPSHOT.jar"
DIST_JAR="$ROOT/flink-cdc-dist/target/flink-cdc-dist-3.7-SNAPSHOT.jar"
DIST_SH="$ROOT/flink-cdc-dist/target/flink-cdc-3.7-SNAPSHOT-bin/flink-cdc-3.7-SNAPSHOT/bin/flink-cdc.sh"

mkdir -p "$LIB" "$BIN" "$CONF" "$HERE/flink-cdc/log"

if [[ "${1:-}" == "--build" ]] || [[ ! -f "$TIDB_JAR" ]] || [[ ! -f "$MONGO_JAR" ]] || [[ ! -f "$DIST_JAR" ]]; then
  echo "Building TiDB + Mongo pipeline connectors and flink-cdc-dist..."
  mvn -f "$ROOT/pom.xml" \
    -pl flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-tidb,flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-mongodb,flink-cdc-dist \
    -am package -DskipTests -Dspotless.check.skip=true -Dcheckstyle.skip=true -Drat.skip=true
fi

cp "$DIST_JAR" "$LIB/"
cp "$TIDB_JAR" "$LIB/"
cp "$MONGO_JAR" "$LIB/"
cp "$DIST_SH" "$BIN/flink-cdc.sh"
chmod +x "$BIN/flink-cdc.sh"

echo "Jars in $LIB:"
ls -1 "$LIB"
echo "Done."
