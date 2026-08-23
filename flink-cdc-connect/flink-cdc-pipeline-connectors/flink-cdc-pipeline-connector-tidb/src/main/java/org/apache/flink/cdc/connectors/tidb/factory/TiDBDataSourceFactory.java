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

package org.apache.flink.cdc.connectors.tidb.factory;

import org.apache.flink.cdc.common.annotation.Internal;
import org.apache.flink.cdc.common.configuration.ConfigOption;
import org.apache.flink.cdc.common.configuration.Configuration;
import org.apache.flink.cdc.common.event.TableId;
import org.apache.flink.cdc.common.factories.DataSourceFactory;
import org.apache.flink.cdc.common.factories.Factory;
import org.apache.flink.cdc.common.factories.FactoryHelper;
import org.apache.flink.cdc.common.schema.Selectors;
import org.apache.flink.cdc.common.source.DataSource;
import org.apache.flink.cdc.connectors.tidb.source.TiDBDataSource;
import org.apache.flink.cdc.connectors.tidb.table.StartupOptions;
import org.apache.flink.cdc.connectors.tidb.utils.TiDBSchemaUtils;
import org.apache.flink.table.api.ValidationException;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.tikv.common.TiConfiguration;

import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;

import static org.apache.flink.cdc.connectors.tidb.source.TiDBDataSourceOptions.HOST_MAPPING;
import static org.apache.flink.cdc.connectors.tidb.source.TiDBDataSourceOptions.PD_ADDRESSES;
import static org.apache.flink.cdc.connectors.tidb.source.TiDBDataSourceOptions.SCAN_STARTUP_MODE;
import static org.apache.flink.cdc.connectors.tidb.source.TiDBDataSourceOptions.TABLES;
import static org.apache.flink.cdc.connectors.tidb.source.TiDBDataSourceOptions.TABLES_EXCLUDE;
import static org.apache.flink.cdc.connectors.tidb.source.TiDBDataSourceOptions.TIKV_BATCH_GET_CONCURRENCY;
import static org.apache.flink.cdc.connectors.tidb.source.TiDBDataSourceOptions.TIKV_BATCH_SCAN_CONCURRENCY;
import static org.apache.flink.cdc.connectors.tidb.source.TiDBDataSourceOptions.TIKV_GRPC_SCAN_TIMEOUT;
import static org.apache.flink.cdc.connectors.tidb.source.TiDBDataSourceOptions.TIKV_GRPC_TIMEOUT;

/** A {@link Factory} to create {@link TiDBDataSource}. */
@Internal
public class TiDBDataSourceFactory implements DataSourceFactory {

    private static final Logger LOG = LoggerFactory.getLogger(TiDBDataSourceFactory.class);

    public static final String IDENTIFIER = "tidb";

    private static final String SCAN_STARTUP_MODE_VALUE_INITIAL = "initial";
    private static final String SCAN_STARTUP_MODE_VALUE_LATEST = "latest-offset";
    private static final String TIKV_OPTIONS_PREFIX = "tikv.";

    @Override
    public DataSource createDataSource(Context context) {
        FactoryHelper.createFactoryHelper(this, context).validateExcept(TIKV_OPTIONS_PREFIX);

        Configuration config = context.getFactoryConfiguration();
        String pdAddresses = config.get(PD_ADDRESSES);
        String tables = config.get(TABLES);
        String tablesExclude = config.get(TABLES_EXCLUDE);
        String hostMapping = config.get(HOST_MAPPING);
        StartupOptions startupOptions = getStartupOptions(config);

        TiConfiguration tiConf =
                TiDBSchemaUtils.createTiConfiguration(pdAddresses, hostMapping, config.toMap());

        List<TableId> capturedTables = resolveCapturedTables(tiConf, tables, tablesExclude);
        LOG.info("TiDB source capturing {} table(s): {}", capturedTables.size(), capturedTables);
        return new TiDBDataSource(tiConf, capturedTables, startupOptions);
    }

    @Override
    public Set<ConfigOption<?>> requiredOptions() {
        Set<ConfigOption<?>> options = new HashSet<>();
        options.add(PD_ADDRESSES);
        options.add(TABLES);
        return options;
    }

    @Override
    public Set<ConfigOption<?>> optionalOptions() {
        Set<ConfigOption<?>> options = new HashSet<>();
        options.add(TABLES_EXCLUDE);
        options.add(SCAN_STARTUP_MODE);
        options.add(HOST_MAPPING);
        options.add(TIKV_GRPC_TIMEOUT);
        options.add(TIKV_GRPC_SCAN_TIMEOUT);
        options.add(TIKV_BATCH_GET_CONCURRENCY);
        options.add(TIKV_BATCH_SCAN_CONCURRENCY);
        return options;
    }

    @Override
    public String identifier() {
        return IDENTIFIER;
    }

    private static List<TableId> resolveCapturedTables(
            TiConfiguration tiConf, String tables, String tablesExclude) {
        List<TableId> allTables = TiDBSchemaUtils.listTables(tiConf, null);
        Selectors selectors = new Selectors.SelectorsBuilder().includeTables(tables).build();
        List<TableId> captured =
                allTables.stream()
                        .filter(selectors::isMatch)
                        .sorted(Comparator.comparing(TableId::toString))
                        .collect(Collectors.toList());
        if (captured.isEmpty()) {
            throw new IllegalArgumentException(
                    "Cannot find any table by the option 'tables' = " + tables);
        }
        if (tablesExclude != null) {
            Selectors excludeSelectors =
                    new Selectors.SelectorsBuilder().includeTables(tablesExclude).build();
            captured =
                    captured.stream()
                            .filter(tableId -> !excludeSelectors.isMatch(tableId))
                            .sorted(Comparator.comparing(TableId::toString))
                            .collect(Collectors.toList());
            if (captured.isEmpty()) {
                throw new IllegalArgumentException(
                        "Cannot find any table by the option 'tables' = "
                                + tables
                                + " after applying 'tables.exclude' = "
                                + tablesExclude);
            }
        }
        return captured;
    }

    private static StartupOptions getStartupOptions(Configuration config) {
        String modeString = config.get(SCAN_STARTUP_MODE);
        switch (modeString.toLowerCase()) {
            case SCAN_STARTUP_MODE_VALUE_INITIAL:
                return StartupOptions.initial();
            case SCAN_STARTUP_MODE_VALUE_LATEST:
                return StartupOptions.latest();
            default:
                throw new ValidationException(
                        String.format(
                                "Invalid value for option '%s'. Supported values are [%s, %s], but was: %s",
                                SCAN_STARTUP_MODE.key(),
                                SCAN_STARTUP_MODE_VALUE_INITIAL,
                                SCAN_STARTUP_MODE_VALUE_LATEST,
                                modeString));
        }
    }
}
