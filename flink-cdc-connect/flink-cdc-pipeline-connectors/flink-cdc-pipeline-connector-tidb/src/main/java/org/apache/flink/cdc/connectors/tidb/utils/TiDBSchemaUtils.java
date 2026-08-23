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

package org.apache.flink.cdc.connectors.tidb.utils;

import org.apache.flink.cdc.common.event.TableId;
import org.apache.flink.cdc.common.schema.Schema;
import org.apache.flink.cdc.connectors.tidb.TDBSourceOptions;

import org.tikv.common.TiConfiguration;
import org.tikv.common.TiSession;
import org.tikv.common.catalog.Catalog;
import org.tikv.common.meta.TiColumnInfo;
import org.tikv.common.meta.TiDBInfo;
import org.tikv.common.meta.TiTableInfo;

import javax.annotation.Nullable;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

/** Utilities for reading TiDB metadata through the TiKV catalog. */
public class TiDBSchemaUtils {

    private static final Set<String> SYSTEM_DATABASES =
            Collections.unmodifiableSet(
                    new HashSet<>(
                            Arrays.asList(
                                    "mysql",
                                    "information_schema",
                                    "performance_schema",
                                    "metrics_schema",
                                    "inspection_schema",
                                    "sys")));

    private TiDBSchemaUtils() {}

    public static TiConfiguration createTiConfiguration(
            String pdAddresses, @Nullable String hostMapping, Map<String, String> options) {
        return TDBSourceOptions.getTiConfiguration(
                pdAddresses, hostMapping == null ? "" : hostMapping, options);
    }

    public static List<String> listDatabases(TiConfiguration tiConf) {
        try (TiSession session = TiSession.create(tiConf)) {
            return listDatabases(session.getCatalog());
        } catch (Exception e) {
            throw new IllegalStateException("Failed to list TiDB databases.", e);
        }
    }

    public static List<TableId> listTables(TiConfiguration tiConf, @Nullable String databaseName) {
        try (TiSession session = TiSession.create(tiConf)) {
            Catalog catalog = session.getCatalog();
            List<String> databases =
                    databaseName == null
                            ? listDatabases(catalog)
                            : Collections.singletonList(databaseName);
            List<TableId> tableIds = new ArrayList<>();
            for (String database : databases) {
                TiDBInfo dbInfo = catalog.getDatabase(database);
                if (dbInfo == null) {
                    continue;
                }
                for (TiTableInfo table : catalog.listTables(dbInfo)) {
                    tableIds.add(TableId.tableId(dbInfo.getName(), table.getName()));
                }
            }
            return tableIds;
        } catch (Exception e) {
            throw new IllegalStateException("Failed to list TiDB tables.", e);
        }
    }

    public static Schema getTableSchema(TiConfiguration tiConf, TableId tableId) {
        try (TiSession session = TiSession.create(tiConf)) {
            return getTableSchema(session.getCatalog(), tableId);
        } catch (Exception e) {
            throw new IllegalStateException("Failed to get schema for table " + tableId + ".", e);
        }
    }

    public static Schema getTableSchema(Catalog catalog, TableId tableId) {
        String databaseName = requireDatabase(tableId);
        TiTableInfo tableInfo = catalog.getTable(databaseName, tableId.getTableName());
        if (tableInfo == null) {
            throw new IllegalArgumentException(
                    String.format(
                            "Table %s.%s does not exist.", databaseName, tableId.getTableName()));
        }
        return toSchema(tableInfo);
    }

    public static Schema toSchema(TiTableInfo tableInfo) {
        Schema.Builder builder = Schema.newBuilder();
        List<String> primaryKeys = new ArrayList<>();
        for (TiColumnInfo column : tableInfo.getColumns()) {
            builder.physicalColumn(column.getName(), TiDBTypeUtils.toDataType(column));
            if (column.isPrimaryKey()) {
                primaryKeys.add(column.getName());
            }
        }
        if (!primaryKeys.isEmpty()) {
            builder.primaryKey(primaryKeys);
        }
        if (tableInfo.getComment() != null && !tableInfo.getComment().isEmpty()) {
            builder.comment(tableInfo.getComment());
        }
        return builder.build();
    }

    public static String requireDatabase(TableId tableId) {
        if (tableId.getNamespace() != null) {
            throw new IllegalArgumentException(
                    "TiDB TableId must be database.table, but was: " + tableId);
        }
        if (tableId.getSchemaName() == null || tableId.getSchemaName().isEmpty()) {
            throw new IllegalArgumentException(
                    "TiDB TableId must include a database name, but was: " + tableId);
        }
        return tableId.getSchemaName();
    }

    private static List<String> listDatabases(Catalog catalog) {
        return catalog.listDatabases().stream()
                .map(TiDBInfo::getName)
                .filter(name -> !SYSTEM_DATABASES.contains(name.toLowerCase()))
                .collect(Collectors.toList());
    }
}
