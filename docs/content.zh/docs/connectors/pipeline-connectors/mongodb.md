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

# MongoDB Pipeline 连接器

MongoDB Pipeline 连接器可作为 Pipeline 的 *Data Sink*，将数据写入 MongoDB。本文说明如何配置该连接器。

如何创建 Pipeline
----------------

从 MySQL 读取并写入 MongoDB 的 Pipeline 可以定义为：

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

也可以使用完整连接 URI，而不使用 `hosts`：

```yaml
sink:
  type: mongodb
  uri: mongodb://admin:pass@127.0.0.1:27017/?authSource=admin
```

连接器参数
----------------
<div class="highlight">
<table class="colwidths-auto docutils">
   <thead>
      <tr>
        <th class="text-left" style="width: 25%">参数</th>
        <th class="text-left" style="width: 8%">是否必选</th>
        <th class="text-left" style="width: 7%">默认值</th>
        <th class="text-left" style="width: 10%">类型</th>
        <th class="text-left" style="width: 50%">说明</th>
      </tr>
    </thead>
    <tbody>
    <tr>
      <td>type</td>
      <td>必选</td>
      <td style="word-wrap: break-word;">(none)</td>
      <td>String</td>
      <td>连接器类型，此处应为 <code>'mongodb'</code>。</td>
    </tr>
    <tr>
      <td>name</td>
      <td>可选</td>
      <td style="word-wrap: break-word;">(none)</td>
      <td>String</td>
      <td>Sink 名称。</td>
    </tr>
    <tr>
      <td>uri</td>
      <td>可选</td>
      <td style="word-wrap: break-word;">(none)</td>
      <td>String</td>
      <td>MongoDB 连接 URI（<code>mongodb://</code> 或 <code>mongodb+srv://</code>）。<code>uri</code> 与 <code>hosts</code> 必须设置其中一个。</td>
    </tr>
    <tr>
      <td>hosts</td>
      <td>可选</td>
      <td style="word-wrap: break-word;">(none)</td>
      <td>String</td>
      <td>逗号分隔的 <code>host:port</code> 列表。<code>uri</code> 与 <code>hosts</code> 必须设置其中一个。</td>
    </tr>
    <tr>
      <td>username</td>
      <td>可选</td>
      <td style="word-wrap: break-word;">(none)</td>
      <td>String</td>
      <td>MongoDB 用户名。</td>
    </tr>
    <tr>
      <td>password</td>
      <td>可选</td>
      <td style="word-wrap: break-word;">(none)</td>
      <td>String</td>
      <td>MongoDB 密码。</td>
    </tr>
    <tr>
      <td>database</td>
      <td>可选</td>
      <td style="word-wrap: break-word;">(none)</td>
      <td>String</td>
      <td>覆盖所有表写入的 MongoDB 数据库。未设置时，使用源表 schema 名作为数据库、表名作为集合。</td>
    </tr>
    <tr>
      <td>connection.options</td>
      <td>可选</td>
      <td style="word-wrap: break-word;">(none)</td>
      <td>String</td>
      <td>额外的 MongoDB URI 参数，例如 <code>authSource=admin&amp;ssl=true</code>。</td>
    </tr>
    <tr>
      <td>batch.size.max</td>
      <td>可选</td>
      <td style="word-wrap: break-word;">500</td>
      <td>Integer</td>
      <td>触发 bulk write 前缓存的最大写入条数。</td>
    </tr>
    <tr>
      <td>buffer.time.max.ms</td>
      <td>可选</td>
      <td style="word-wrap: break-word;">5000</td>
      <td>Long</td>
      <td>不完整批次最长等待时间。</td>
    </tr>
    <tr>
      <td>max-retries</td>
      <td>可选</td>
      <td style="word-wrap: break-word;">3</td>
      <td>Integer</td>
      <td>bulk write 失败后的最大重试次数。</td>
    </tr>
    <tr>
      <td>write.concern</td>
      <td>可选</td>
      <td style="word-wrap: break-word;">majority</td>
      <td>String</td>
      <td>MongoDB write concern，例如 <code>acknowledged</code>、<code>w1</code>、<code>majority</code>。</td>
    </tr>
    <tr>
      <td>connection.pool.max.size</td>
      <td>可选</td>
      <td style="word-wrap: break-word;">20</td>
      <td>Integer</td>
      <td>每个 writer 的最大连接池大小。</td>
    </tr>
    </tbody>
</table>
</div>

使用说明
--------

* 源表必须有主键，否则作业失败。
* 单列主键会成为 MongoDB `_id`。整型主键（TINYINT / SMALLINT / INT / BIGINT）以 BSON Int64 存储，因此 INT→BIGINT 变更仍对应同一文档。复合主键会成为子文档 `_id`，例如 `{col1: ..., col2: ...}`。主键列不会再作为普通字段重复写入。
* `INSERT` / `UPDATE` / `REPLACE` 使用带 upsert 的 `replaceOne`。`DELETE` 使用 `deleteOne`。语义为至少一次，并通过 `_id` 保证幂等。
* 同一张表的所有行会路由到同一个 sink 子任务，以便主键变更时按序删除旧 `_id` 并 upsert 新 `_id`。热点表因此无法利用 sink 并行度。
* 映射规则：源 schema 名 → MongoDB 数据库，表名 → 集合。可用 `database` 覆盖数据库。Pipeline 的 `route` 可以改写 TableId。
* `CreateTable` 会在集合不存在时创建集合。`DropTable` 删除集合。`TruncateTable` 删除全部文档。列级 schema 变更会被忽略，因为集合是无模式的。Pipeline 的 `include.schema.changes` / `exclude.schema.changes` 会生效（例如排除 `drop.table`、`truncate.table`）。重命名主键列会被重映射；删除主键列会失败。
* `buffer.time.max.ms` 会通过后台定时器、下一条记录到达、或 checkpoint / close 刷新未满批次。
* 批量写入失败时仅重试网络错误和带重试标签的错误。鉴权和其他命令错误会立即失败。
* 支持的 MongoDB 版本：6.x 和 7.x。

数据类型映射
----------------
<div class="wy-table-responsive">
<table class="colwidths-auto docutils">
    <thead>
      <tr>
        <th class="text-left">CDC 类型</th>
        <th class="text-left">BSON 类型</th>
        <th class="text-left" style="width:60%;">说明</th>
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
      <td>超出 BSON Decimal128 范围时作业失败。</td>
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
      <td>该日期 UTC 零点。</td>
    </tr>
    <tr>
      <td>TIME</td>
      <td>String</td>
      <td>ISO 本地时间。</td>
    </tr>
    <tr>
      <td>TIMESTAMP / TIMESTAMP_LTZ / TIMESTAMP_TZ</td>
      <td>Date</td>
      <td>UTC 毫秒。</td>
    </tr>
    <tr>
      <td>ARRAY</td>
      <td>Array</td>
      <td></td>
    </tr>
    <tr>
      <td>MAP</td>
      <td>Document 或 Array</td>
      <td>键为字符串时写成 Document；否则写成 `{key, value}` 文档数组。</td>
    </tr>
    <tr>
      <td>ROW</td>
      <td>Document</td>
      <td></td>
    </tr>
    </tbody>
</table>
</div>
