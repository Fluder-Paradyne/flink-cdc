#!/usr/bin/env bash
# Submit the TiDB -> Mongo YAML pipeline (or another yaml under flink-cdc/).
set -euo pipefail

HERE="$(cd "$(dirname "$0")" && pwd)"
YAML="${1:-tidb-to-mongo.yaml}"
if [[ "$YAML" != /* ]]; then
  YAML="/opt/flink-cdc/${YAML}"
fi

cd "$HERE"
docker compose exec jobmanager /opt/flink-cdc/bin/flink-cdc.sh "$YAML" --flink-home /opt/flink
echo
echo "Flink UI: http://localhost:8082"
echo "Mongo:    mongosh mongodb://127.0.0.1:27018/inventory"
echo "TiDB:     mysql -h 127.0.0.1 -P 4000 -uroot inventory"
