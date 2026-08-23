/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.flink.cdc.connectors.tidb.source;

import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.cdc.common.event.DataChangeEvent;
import org.apache.flink.cdc.common.event.Event;
import org.apache.flink.cdc.common.event.TableId;
import org.apache.flink.cdc.common.schema.Schema;
import org.apache.flink.cdc.connectors.tidb.TiKVChangeEventDeserializationSchema;
import org.apache.flink.cdc.connectors.tidb.utils.TiDBRecordConverter;
import org.apache.flink.util.Collector;

import org.tikv.common.TiConfiguration;
import org.tikv.common.TiSession;
import org.tikv.common.key.RowKey;
import org.tikv.common.meta.TiTableInfo;
import org.tikv.kvproto.Cdcpb.Event.Row;

import static org.tikv.common.codec.TableCodec.decodeObjects;

/** Deserializes TiKV change rows into pipeline {@link Event}s. */
public class TiDBPipelineChangeEventDeserializer
        implements TiKVChangeEventDeserializationSchema<Event> {

    private static final long serialVersionUID = 1L;

    private final TiConfiguration tiConf;
    private final String database;
    private final String tableName;
    private final TableId tableId;
    private final TiDBRecordConverter recordConverter;

    private transient TiTableInfo tableInfo;

    public TiDBPipelineChangeEventDeserializer(
            TiConfiguration tiConf, TableId tableId, Schema schema) {
        this.tiConf = tiConf;
        this.tableId = tableId;
        this.database = tableId.getSchemaName();
        this.tableName = tableId.getTableName();
        this.recordConverter = new TiDBRecordConverter(schema);
    }

    @Override
    public void deserialize(Row row, Collector<Event> out) throws Exception {
        ensureTableInfo();
        long handle = RowKey.decode(row.getKey().toByteArray()).getHandle();
        switch (row.getOpType()) {
            case DELETE:
                Object[] beforeValues =
                        decodeObjects(row.getOldValue().toByteArray(), handle, tableInfo);
                out.collect(
                        DataChangeEvent.deleteEvent(
                                tableId, recordConverter.convert(beforeValues, tableInfo)));
                break;
            case PUT:
                Object[] afterValues =
                        decodeObjects(row.getValue().toByteArray(), handle, tableInfo);
                if (row.getOldValue() == null || row.getOldValue().isEmpty()) {
                    out.collect(
                            DataChangeEvent.insertEvent(
                                    tableId, recordConverter.convert(afterValues, tableInfo)));
                } else {
                    Object[] oldValues =
                            decodeObjects(row.getOldValue().toByteArray(), handle, tableInfo);
                    out.collect(
                            DataChangeEvent.updateEvent(
                                    tableId,
                                    recordConverter.convert(oldValues, tableInfo),
                                    recordConverter.convert(afterValues, tableInfo)));
                }
                break;
            default:
                throw new IllegalArgumentException("Unknown Row Op Type: " + row.getOpType());
        }
    }

    @Override
    public TypeInformation<Event> getProducedType() {
        return TypeInformation.of(Event.class);
    }

    private void ensureTableInfo() {
        if (tableInfo != null) {
            return;
        }
        try (TiSession session = TiSession.create(tiConf)) {
            tableInfo = session.getCatalog().getTable(database, tableName);
        } catch (Exception e) {
            throw new IllegalStateException(
                    String.format("Failed to fetch TiDB table %s.%s.", database, tableName), e);
        }
        if (tableInfo == null) {
            throw new IllegalStateException(
                    String.format("Table %s.%s does not exist.", database, tableName));
        }
    }
}
