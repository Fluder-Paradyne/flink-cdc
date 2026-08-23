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

# TiDB 连接器

TiDB Pipeline 连接器可以用作 YAML 管道的 *Data Source*。它先从 TiKV 读取一张表的快照，再消费 TiKV CDC 变更事件。

该连接器封装了现有的 Flink SQL TiDB Source。它**不是** MySQL binlog 源：TiDB 通过 PD / TiKV 捕获，因此需要配置 `pd-addresses`，而不是 MySQL 主机名。

与 Flink SQL 的 `tidb-cdc` 连接器不同，YAML Source 可以在一个作业中捕获**多张表**（例如 `tables: inventory.\\.*` 或逗号分隔的列表）。

## 示例

从 TiDB 读取数据并写入 Values 的管道可以定义如下：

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

## 连接器参数

<div class="highlight">
<table class="colwidths-auto docutils">
    <thead>
      <tr>
        <th class="text-left" style="width: 10%">参数</th>
        <th class="text-left" style="width: 8%">是否必选</th>
        <th class="text-left" style="width: 7%">默认值</th>
        <th class="text-left" style="width: 10%">类型</th>
        <th class="text-left" style="width: 65%">描述</th>
      </tr>
    </thead>
    <tbody>
    <tr>
      <td>pd-addresses</td>
      <td>必选</td>
      <td style="word-wrap: break-word;">(none)</td>
      <td>String</td>
      <td>TiKV 集群的 PD 地址，例如 <code>127.0.0.1:2379</code>。</td>
    </tr>
    <tr>
      <td>tables</td>
      <td>必选</td>
      <td style="word-wrap: break-word;">(none)</td>
      <td>String</td>
      <td>要捕获的 TiDB 表，格式为 <code>database.table</code>。支持正则表达式，一个作业可以捕获多张表，例如 <code>inventory.\.*</code> 或 <code>db.t1,db.t2</code>。点号（<code>.</code>）被当作库名和表名的分隔符。正则中的点号需要用反斜杠转义。</td>
    </tr>
    <tr>
      <td>tables.exclude</td>
      <td>可选</td>
      <td style="word-wrap: break-word;">(none)</td>
      <td>String</td>
      <td>在应用 <code>tables</code> 之后排除的表。支持正则表达式，用法与 tables 相同。</td>
    </tr>
    <tr>
      <td>scan.startup.mode</td>
      <td>可选</td>
      <td style="word-wrap: break-word;">initial</td>
      <td>String</td>
      <td>启动模式。<code>initial</code> 先读快照再读变更；<code>latest-offset</code> 跳过快照，只读新的变更事件。</td>
    </tr>
    <tr>
      <td>host-mapping</td>
      <td>可选</td>
      <td style="word-wrap: break-word;">(none)</td>
      <td>String</td>
      <td>当 Flink 在 TiKV 内网之外时，用于将内网 IP 映射为公网 IP。格式：<code>{内网 IP1}:{公网 IP1};{内网 IP2}:{公网 IP2}</code>。</td>
    </tr>
    <tr>
      <td>tikv.grpc.timeout_in_ms</td>
      <td>可选</td>
      <td style="word-wrap: break-word;">(none)</td>
      <td>Long</td>
      <td>TiKV gRPC 超时时间（毫秒）。</td>
    </tr>
    <tr>
      <td>tikv.grpc.scan_timeout_in_ms</td>
      <td>可选</td>
      <td style="word-wrap: break-word;">(none)</td>
      <td>Long</td>
      <td>TiKV gRPC scan 超时时间（毫秒）。</td>
    </tr>
    <tr>
      <td>tikv.batch_get_concurrency</td>
      <td>可选</td>
      <td style="word-wrap: break-word;">(none)</td>
      <td>Integer</td>
      <td>TiKV batch get 并发度。</td>
    </tr>
    <tr>
      <td>tikv.batch_scan_concurrency</td>
      <td>可选</td>
      <td style="word-wrap: break-word;">(none)</td>
      <td>Integer</td>
      <td>TiKV batch scan 并发度。</td>
    </tr>
    </tbody>
</table>
</div>

## 数据类型映射

TiDB 类型与 MySQL 类型一致，Pipeline Source 的映射如下：

| TiDB 类型 | CDC 类型 |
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

## 使用注意

* 捕获路径是 TiKV 快照 + TiKV CDC，不是 MySQL binlog。作业需要指向 PD，而不是 TiDB SQL 端口。
* `TRUNCATE TABLE` 不会出现在 TiKV 行变更里。Source 大约每秒检查一次 catalog；若物理 table id 变了，会发送 `TruncateTableEvent`（下游清空表）并改绑到新 id。Pipeline 需要允许 `truncate.table`（`schema.change.behavior: evolve` 或 `exception`）。其它 DDL 仍不捕获。

{{< top >}}
