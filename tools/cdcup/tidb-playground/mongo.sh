#!/usr/bin/env bash
# Interactive Mongo shell on the playground database.
# Extra args are passed to mongosh, e.g. ./mongo.sh --eval 'db.products.countDocuments()'
set -euo pipefail
HERE="$(cd "$(dirname "$0")" && pwd)"
cd "$HERE"
exec docker compose exec mongo mongosh inventory "$@"
