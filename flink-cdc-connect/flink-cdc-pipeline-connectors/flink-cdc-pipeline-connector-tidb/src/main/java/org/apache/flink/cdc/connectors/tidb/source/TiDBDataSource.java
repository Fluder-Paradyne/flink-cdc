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

import org.apache.flink.cdc.common.annotation.Internal;
import org.apache.flink.cdc.common.annotation.VisibleForTesting;
import org.apache.flink.cdc.common.event.TableId;
import org.apache.flink.cdc.common.schema.Schema;
import org.apache.flink.cdc.common.source.DataSource;
import org.apache.flink.cdc.common.source.EventSourceProvider;
import org.apache.flink.cdc.common.source.FlinkSourceFunctionProvider;
import org.apache.flink.cdc.common.source.MetadataAccessor;
import org.apache.flink.cdc.connectors.tidb.source.TiDBPipelineSourceFunction.TableCaptureSpec;
import org.apache.flink.cdc.connectors.tidb.table.StartupOptions;
import org.apache.flink.cdc.connectors.tidb.utils.TiDBSchemaUtils;

import org.tikv.common.TiConfiguration;

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** A {@link DataSource} for the TiDB YAML pipeline connector. */
@Internal
public class TiDBDataSource implements DataSource {

    private final TiConfiguration tiConf;
    private final List<TableId> capturedTables;
    private final StartupOptions startupOptions;
    private final Map<TableId, Schema> schemas;

    public TiDBDataSource(
            TiConfiguration tiConf, List<TableId> capturedTables, StartupOptions startupOptions) {
        this.tiConf = tiConf;
        this.capturedTables = Collections.unmodifiableList(new ArrayList<>(capturedTables));
        this.startupOptions = startupOptions;
        Map<TableId, Schema> schemaMap = new LinkedHashMap<>();
        for (TableId tableId : this.capturedTables) {
            schemaMap.put(tableId, TiDBSchemaUtils.getTableSchema(tiConf, tableId));
        }
        this.schemas = Collections.unmodifiableMap(schemaMap);
    }

    @Override
    public EventSourceProvider getEventSourceProvider() {
        List<TableCaptureSpec> specs = new ArrayList<>(capturedTables.size());
        for (TableId tableId : capturedTables) {
            Schema schema = schemas.get(tableId);
            specs.add(
                    new TableCaptureSpec(
                            tableId,
                            schema,
                            new TiDBPipelineSnapshotEventDeserializer(tiConf, tableId, schema),
                            new TiDBPipelineChangeEventDeserializer(tiConf, tableId, schema)));
        }
        return FlinkSourceFunctionProvider.of(
                new TiDBPipelineSourceFunction(tiConf, startupOptions.startupMode, specs));
    }

    @Override
    public MetadataAccessor getMetadataAccessor() {
        return new TiDBMetadataAccessor(tiConf);
    }

    @VisibleForTesting
    public List<TableId> getCapturedTables() {
        return capturedTables;
    }

    @VisibleForTesting
    public TableId getTableId() {
        return capturedTables.get(0);
    }

    @VisibleForTesting
    public Schema getSchema() {
        return schemas.get(capturedTables.get(0));
    }

    @VisibleForTesting
    public Schema getSchema(TableId tableId) {
        return schemas.get(tableId);
    }

    @VisibleForTesting
    public StartupOptions getStartupOptions() {
        return startupOptions;
    }
}
