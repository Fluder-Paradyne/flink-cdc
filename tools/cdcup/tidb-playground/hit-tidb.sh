#!/usr/bin/env bash
# Insert N rows into inventory.products.
#
#   ./hit-tidb.sh 100
#   ./hit-tidb.sh 100 --print
#   ./hit-tidb.sh 100 --start 200
set -euo pipefail

HERE="$(cd "$(dirname "$0")" && pwd)"

N="${1:-}"
if [[ -z "${N}" || "${N}" == -* || ! "${N}" =~ ^[0-9]+$ ]]; then
  echo "Usage: $0 <n> [--print] [--start <id>]" >&2
  exit 1
fi
shift

PRINT=0
START=""
while [[ $# -gt 0 ]]; do
  case "$1" in
    --print) PRINT=1; shift ;;
    --start)
      START="${2:-}"
      if [[ -z "${START}" || ! "${START}" =~ ^[0-9]+$ ]]; then
        echo "--start requires a positive integer" >&2
        exit 1
      fi
      shift 2
      ;;
    *)
      echo "Unknown argument: $1" >&2
      exit 1
      ;;
  esac
done

MYSQL=(docker compose -f "$HERE/docker-compose.yaml" run --rm --no-deps --entrypoint mysql tidb-init -h tidb -P 4000 -uroot inventory)

if [[ -z "${START}" ]]; then
  START="$("${MYSQL[@]}" -N -e "SELECT COALESCE(MAX(id), 0) + 1 FROM products;" 2>/dev/null | tail -n1)"
fi

END=$((START + N - 1))

sql() {
  echo "INSERT INTO products (id, name, description, weight) VALUES"
  local first=1
  local i
  for ((i = START; i <= END; i++)); do
    if [[ ${first} -eq 1 ]]; then
      first=0
    else
      echo ","
    fi
    printf "(%s, 'load-%s', 'generated row %s', 1.2300)" "${i}" "${i}" "${i}"
  done
  echo ";"
}

if [[ ${PRINT} -eq 1 ]]; then
  sql
  exit 0
fi

echo "Inserting ${N} rows, id ${START}..${END}" >&2
sql | "${MYSQL[@]}"
echo "Done." >&2
