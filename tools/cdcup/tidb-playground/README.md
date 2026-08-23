# TiDB pipeline playground

Local stack to exercise the YAML TiDB source: PD + TiKV + TiDB 6.5, MongoDB 7, and Flink 1.20.3 (Java 17).

The source talks to **PD / TiKV** on the Docker network (`pd:2379`), not the TiDB SQL port. SQL on port `4000` is only for you to insert / update / delete rows.

## Start

```bash
cd tools/cdcup/tidb-playground
./setup.sh          # copies already-built jars; add --build to compile
docker compose up -d
```

Wait until `tidb-init` exits 0 (it loads `inventory.products`). Then:

```bash
./submit.sh
```

- Flink UI: http://localhost:8082 (8081 is left for the MySQL mongo-playground)
- TiDB SQL: `./tidb.sh`
- Mongo: `./mongo.sh`

## Check the snapshot

After the job is running, Mongo should have the 9 seed products:

```bash
docker compose exec mongo mongosh --quiet --eval \
  'db.getSiblingDB("inventory").products.find().sort({_id:1}).toArray()'
# or from the host: mongosh mongodb://127.0.0.1:27018/inventory
```

## Change events

From this directory:

```bash
# one-off SQL
docker compose run --rm --no-deps --entrypoint mysql tidb-init \
  -h tidb -P 4000 -uroot inventory \
  -e "UPDATE products SET description='18oz carpenter hammer' WHERE id=106;
      INSERT INTO products VALUES (default,'jacket','white wind breaker',0.2);
      DELETE FROM products WHERE id=109;"

# N generated inserts
./hit-tidb.sh 50
```

Then re-check Mongo.

## YAML

`flink-cdc/tidb-to-mongo.yaml` captures every table in `inventory` (`tables: inventory.\.*`).

Restart the job after you change the YAML:

```bash
# Flink UI -> Cancel, then:
./submit.sh
```

## Stop

```bash
docker compose down          # keep volumes
docker compose down -v       # wipe PD / TiKV data
```
