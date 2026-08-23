#!/usr/bin/env bash
# Interactive TiDB (MySQL protocol) shell.
# Extra args are passed to mysql, e.g. ./tidb.sh -e "SELECT * FROM products;"
set -euo pipefail
HERE="$(cd "$(dirname "$0")" && pwd)"
cd "$HERE"
exec docker compose run --rm --no-deps --entrypoint mysql tidb-init \
  -h tidb -P 4000 -uroot inventory "$@"
