---
title: "TiDB"
weight: 2
type: docs
aliases:
- /connectors/pipeline-connectors/tidb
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

# TiDB Connector

The TiDB Pipeline connector can be used as the *Data Source* of a YAML pipeline. It reads a snapshot of one TiDB table from TiKV and then consumes change events from TiKV CDC.

This connector wraps the existing Flink SQL TiDB source. It is **not** a MySQL binlog source: TiDB is captured through PD / TiKV, so you configure `pd-addresses` rather than a MySQL hostname.

Unlike the Flink SQL `tidb-cdc` connector, the YAML source can capture **multiple tables** in one job (`tables: inventory.\\.*` or a comma-separated list).

## Example

An example of the pipeline for reading data from TiDB and sink to Values can be defined as follows:

```yaml
source:
  type: tidb
  name: TiDB Source
  pd-addresses: 127.0.0.1:2379
  tables: inventory.\.*
  scan.startup.mode: initial

sink:
  type: values

pipeline:
  name: TiDB to Values Pipeline
  parallelism: 1
```

## Connector Options

<div class="highlight">
<table class="colwidths-auto docutils">
    <thead>
      <tr>
        <th class="text-left" style="width: 10%">Option</th>
        <th class="text-left" style="width: 8%">Required</th>
        <th class="text-left" style="width: 7%">Default</th>
        <th class="text-left" style="width: 10%">Type</th>
        <th class="text-left" style="width: 65%">Description</th>
      </tr>
    </thead>
    <tbody>
    <tr>
      <td>pd-addresses</td>
      <td>required</td>
      <td style="word-wrap: break-word;">(none)</td>
      <td>String</td>
      <td>TiKV cluster PD address, for example <code>127.0.0.1:2379</code>.</td>
    </tr>
    <tr>
      <td>tables</td>
      <td>required</td>
      <td style="word-wrap: break-word;">(none)</td>
      <td>String</td>
      <td>TiDB tables to capture, in the form <code>database.table</code>. Regular expressions are supported and multiple tables may be captured in one job, for example <code>inventory.\.*</code> or <code>db.t1,db.t2</code>. The dot (<code>.</code>) is treated as a delimiter for database and table names. Escape a regex dot with a backslash.</td>
    </tr>
    <tr>
      <td>tables.exclude</td>
      <td>optional</td>
      <td style="word-wrap: break-word;">(none)</td>
      <td>String</td>
      <td>Tables to exclude after applying <code>tables</code>. Regular expressions are supported. The usage is the same as the tables option.</td>
    </tr>
    <tr>
      <td>scan.startup.mode</td>
      <td>optional</td>
      <td style="word-wrap: break-word;">initial</td>
      <td>String</td>
      <td>Startup mode. <code>initial</code> reads a snapshot then change events. <code>latest-offset</code> skips the snapshot and only reads new change events.</td>
    </tr>
    <tr>
      <td>host-mapping</td>
      <td>optional</td>
      <td style="word-wrap: break-word;">(none)</td>
      <td>String</td>
      <td>TiKV host mapping from intranet IP to public IP when Flink is outside the TiKV network. Format: <code>{Intranet IP1}:{Public IP1};{Intranet IP2}:{Public IP2}</code>.</td>
    </tr>
    <tr>
      <td>tikv.grpc.timeout_in_ms</td>
      <td>optional</td>
      <td style="word-wrap: break-word;">(none)</td>
      <td>Long</td>
      <td>TiKV gRPC timeout in milliseconds.</td>
    </tr>
    <tr>
      <td>tikv.grpc.scan_timeout_in_ms</td>
      <td>optional</td>
      <td style="word-wrap: break-word;">(none)</td>
      <td>Long</td>
      <td>TiKV gRPC scan timeout in milliseconds.</td>
    </tr>
    <tr>
      <td>tikv.batch_get_concurrency</td>
      <td>optional</td>
      <td style="word-wrap: break-word;">(none)</td>
      <td>Integer</td>
      <td>TiKV batch get concurrency.</td>
    </tr>
    <tr>
      <td>tikv.batch_scan_concurrency</td>
      <td>optional</td>
      <td style="word-wrap: break-word;">(none)</td>
      <td>Integer</td>
      <td>TiKV batch scan concurrency.</td>
    </tr>
    </tbody>
</table>
</div>

## Data Type Mapping

TiDB types follow MySQL types. The pipeline source maps them as follows:

| TiDB type | CDC type |
|-----------|----------|
| TINYINT(1) | BOOLEAN |
| TINYINT / TINYINT UNSIGNED | TINYINT / SMALLINT |
| SMALLINT / SMALLINT UNSIGNED | SMALLINT / INT |
| INT / INT UNSIGNED | INT / BIGINT |
| BIGINT | BIGINT |
| BIGINT UNSIGNED | DECIMAL(20, 0) |
| FLOAT / DOUBLE | FLOAT / DOUBLE |
| DECIMAL(p, s) | DECIMAL(p, s) |
| DATE | DATE |
| TIME | TIME |
| DATETIME | TIMESTAMP |
| TIMESTAMP | TIMESTAMP_LTZ |
| CHAR / VARCHAR / TEXT / JSON / ENUM / SET | CHAR / VARCHAR / STRING |
| BINARY / VARBINARY / BLOB | BINARY / VARBINARY / BYTES |

## Usage Notes

* Capture path is TiKV snapshot + TiKV CDC, not MySQL binlog. Point the job at PD, not the TiDB SQL port.
* `TRUNCATE TABLE` is not in the TiKV row stream. The source polls the catalog about once a second; if the physical table id changes it emits `TruncateTableEvent` (the sink wipes the table) and rebinds CDC to the new id. The pipeline must allow `truncate.table` (`schema.change.behavior: evolve` or `exception`). Other DDL is not captured.

{{< top >}}
