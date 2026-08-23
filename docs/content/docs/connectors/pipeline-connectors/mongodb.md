---
title: "MongoDB"
weight: 8
type: docs
aliases:
- /connectors/pipeline-connectors/mongodb
---
<!--
Licensed to the Apache Software Foundation (ASF) under one
or more contributor license agreements.  See the NOTICE file
distributed with this work for additional information
regarding copyright ownership.  The ASF licenses this file
to you under the Apache License, Version 2.0 (the
"License"); you may not use this file except in compliance
with the License.  You may obtain a copy of the License at

  http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing,
software distributed under the License is distributed on an
"AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
KIND, either express or implied.  See the License for the
specific language governing permissions and limitations
under the License.
-->

# MongoDB Pipeline Connector

The MongoDB Pipeline connector can be used as the *Data Sink* of the pipeline, and write data to MongoDB. This document describes how to set up the MongoDB Pipeline connector.

How to create Pipeline
----------------

The pipeline for reading data from MySQL and sink to MongoDB can be defined as follows:

```yaml
source:
   type: mysql
   name: MySQL Source
   hostname: 127.0.0.1
   port: 3306
   username: admin
   password: pass
   tables: inventory.products
   server-id: 5401-5404

sink:
  type: mongodb
  name: MongoDB Sink
  hosts: 127.0.0.1:27017
  username: admin
  password: pass
  connection.options: authSource=admin

pipeline:
  name: MySQL to MongoDB Pipeline
  parallelism: 2
```

You can also pass a full connection URI instead of `hosts`:

```yaml
sink:
  type: mongodb
  uri: mongodb://admin:pass@127.0.0.1:27017/?authSource=admin
```

Pipeline Connector Options
----------------
<div class="highlight">
<table class="colwidths-auto docutils">
   <thead>
      <tr>
        <th class="text-left" style="width: 25%">Option</th>
        <th class="text-left" style="width: 8%">Required</th>
        <th class="text-left" style="width: 7%">Default</th>
        <th class="text-left" style="width: 10%">Type</th>
        <th class="text-left" style="width: 50%">Description</th>
      </tr>
    </thead>
    <tbody>
    <tr>
      <td>type</td>
      <td>required</td>
      <td style="word-wrap: break-word;">(none)</td>
      <td>String</td>
      <td>Specify what connector to use, here should be <code>'mongodb'</code>.</td>
    </tr>
    <tr>
      <td>name</td>
      <td>optional</td>
      <td style="word-wrap: break-word;">(none)</td>
      <td>String</td>
      <td>The name of the sink.</td>
    </tr>
    <tr>
      <td>uri</td>
      <td>optional</td>
      <td style="word-wrap: break-word;">(none)</td>
      <td>String</td>
      <td>MongoDB connection URI (<code>mongodb://</code> or <code>mongodb+srv://</code>). Either <code>uri</code> or <code>hosts</code> must be set.</td>
    </tr>
    <tr>
      <td>hosts</td>
      <td>optional</td>
      <td style="word-wrap: break-word;">(none)</td>
      <td>String</td>
      <td>Comma-separated <code>host:port</code> list. Either <code>uri</code> or <code>hosts</code> must be set.</td>
    </tr>
    <tr>
      <td>username</td>
      <td>optional</td>
      <td style="word-wrap: break-word;">(none)</td>
      <td>String</td>
      <td>The username for MongoDB authentication.</td>
    </tr>
    <tr>
      <td>password</td>
      <td>optional</td>
      <td style="word-wrap: break-word;">(none)</td>
      <td>String</td>
      <td>The password for MongoDB authentication.</td>
    </tr>
    <tr>
      <td>database</td>
      <td>optional</td>
      <td style="word-wrap: break-word;">(none)</td>
      <td>String</td>
      <td>Override the MongoDB database for every table. When unset, the source schema name is used as the database and the table name is used as the collection.</td>
    </tr>
    <tr>
      <td>connection.options</td>
      <td>optional</td>
      <td style="word-wrap: break-word;">(none)</td>
      <td>String</td>
      <td>Extra MongoDB URI options, e.g. <code>authSource=admin&amp;ssl=true</code>.</td>
    </tr>
    <tr>
      <td>batch.size.max</td>
      <td>optional</td>
      <td style="word-wrap: break-word;">500</td>
      <td>Integer</td>
      <td>Maximum number of write models to buffer before flushing a bulk write.</td>
    </tr>
    <tr>
      <td>buffer.time.max.ms</td>
      <td>optional</td>
      <td style="word-wrap: break-word;">5000</td>
      <td>Long</td>
      <td>Maximum time to wait before flushing an incomplete batch.</td>
    </tr>
    <tr>
      <td>max-retries</td>
      <td>optional</td>
      <td style="word-wrap: break-word;">3</td>
      <td>Integer</td>
      <td>Maximum retry attempts for a failed bulk write.</td>
    </tr>
    <tr>
      <td>write.concern</td>
      <td>optional</td>
      <td style="word-wrap: break-word;">majority</td>
      <td>String</td>
      <td>MongoDB write concern, e.g. <code>acknowledged</code>, <code>w1</code>, <code>majority</code>.</td>
    </tr>
    <tr>
      <td>connection.pool.max.size</td>
      <td>optional</td>
      <td style="word-wrap: break-word;">20</td>
      <td>Integer</td>
      <td>Maximum size of the MongoDB connection pool per writer.</td>
    </tr>
    </tbody>
</table>
</div>

Usage Notes
--------

* Source tables must have a primary key. The sink fails if a table has none.
* A single primary-key column becomes the MongoDB `_id`. Integer primary keys (TINYINT / SMALLINT / INT / BIGINT) are stored as BSON Int64 so INT→BIGINT schema changes keep the same document. Composite primary keys become a sub-document `_id`, e.g. `{col1: ..., col2: ...}`. Primary-key columns are not duplicated as regular fields.
* `INSERT` / `UPDATE` / `REPLACE` are written as `replaceOne` with upsert. `DELETE` is written as `deleteOne`. Writes are at-least-once and idempotent by `_id`.
* All rows of a table are shuffled to the same sink subtask so a primary-key update can delete the old `_id` and upsert the new `_id` in order. A hot table therefore cannot use sink parallelism.
* Schema mapping: source schema name → MongoDB database, table name → collection. Set `database` to override the database for all tables. Pipeline `route` can remap table ids.
* `CreateTable` creates the collection if it does not exist. `DropTable` drops the collection. `TruncateTable` deletes all documents. Column-level schema changes are ignored because collections are schemaless. Pipeline `include.schema.changes` / `exclude.schema.changes` is honored (for example excluding `drop.table` and `truncate.table`). Renaming a primary-key column is remapped; dropping a primary-key column fails.
* `buffer.time.max.ms` flushes an incomplete batch on a background timer, on the next record after the bound, or on checkpoint / close.
* Failed bulk writes retry only network / labeled retryable errors. Authentication and other command errors fail immediately.
* Supported MongoDB versions: 6.x and 7.x.

Data Type Mapping
----------------
<div class="wy-table-responsive">
<table class="colwidths-auto docutils">
    <thead>
      <tr>
        <th class="text-left">CDC type</th>
        <th class="text-left">BSON type</th>
        <th class="text-left" style="width:60%;">NOTE</th>
      </tr>
    </thead>
    <tbody>
    <tr>
      <td>TINYINT / SMALLINT / INT</td>
      <td>Int32</td>
      <td></td>
    </tr>
    <tr>
      <td>BIGINT</td>
      <td>Int64</td>
      <td></td>
    </tr>
    <tr>
      <td>FLOAT / DOUBLE</td>
      <td>Double</td>
      <td></td>
    </tr>
    <tr>
      <td>DECIMAL(p, s)</td>
      <td>Decimal128</td>
      <td>Fails if the value is outside the BSON Decimal128 range.</td>
    </tr>
    <tr>
      <td>BOOLEAN</td>
      <td>Boolean</td>
      <td></td>
    </tr>
    <tr>
      <td>CHAR / VARCHAR / STRING</td>
      <td>String</td>
      <td></td>
    </tr>
    <tr>
      <td>BINARY / VARBINARY / BYTES</td>
      <td>Binary</td>
      <td></td>
    </tr>
    <tr>
      <td>DATE</td>
      <td>Date</td>
      <td>Midnight UTC of that calendar date.</td>
    </tr>
    <tr>
      <td>TIME</td>
      <td>String</td>
      <td>ISO local time.</td>
    </tr>
    <tr>
      <td>TIMESTAMP / TIMESTAMP_LTZ / TIMESTAMP_TZ</td>
      <td>Date</td>
      <td>UTC milliseconds.</td>
    </tr>
    <tr>
      <td>ARRAY</td>
      <td>Array</td>
      <td></td>
    </tr>
    <tr>
      <td>MAP</td>
      <td>Document or Array</td>
      <td>Document when keys are strings; otherwise an array of `{key, value}` documents.</td>
    </tr>
    <tr>
      <td>ROW</td>
      <td>Document</td>
      <td></td>
    </tr>
    </tbody>
</table>
</div>
