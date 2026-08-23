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

import org.apache.flink.cdc.common.configuration.Configuration;
import org.apache.flink.cdc.common.event.CreateTableEvent;
import org.apache.flink.cdc.common.event.DataChangeEvent;
import org.apache.flink.cdc.common.event.Event;
import org.apache.flink.cdc.common.event.OperationType;
import org.apache.flink.cdc.common.event.TableId;
import org.apache.flink.cdc.common.factories.Factory;
import org.apache.flink.cdc.common.source.FlinkSourceFunctionProvider;
import org.apache.flink.cdc.connectors.tidb.TiDBTestBase;
import org.apache.flink.cdc.connectors.tidb.factory.TiDBDataSourceFactory;
import org.apache.flink.cdc.runtime.typeutils.EventTypeInfo;
import org.apache.flink.streaming.api.datastream.DataStreamSource;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.util.CloseableIterator;

import org.junit.jupiter.api.Test;

import java.sql.Connection;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.apache.flink.cdc.connectors.tidb.source.TiDBDataSourceOptions.PD_ADDRESSES;
import static org.apache.flink.cdc.connectors.tidb.source.TiDBDataSourceOptions.TABLES;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Integration tests for the TiDB YAML pipeline source. */
class TiDBDataSourceITCase extends TiDBTestBase {

    @Test
    void testFactoryAndSnapshotPlusBinlog() throws Exception {
        initializeTidbTable("inventory");

        Map<String, String> options = baseOptions("inventory.products");
        TiDBDataSourceFactory factory = new TiDBDataSourceFactory();
        TiDBDataSource dataSource =
                (TiDBDataSource) factory.createDataSource(new MockContext(options));

        assertThat(dataSource.getCapturedTables())
                .containsExactly(TableId.tableId("inventory", "products"));
        assertThat(dataSource.getTableId()).isEqualTo(TableId.tableId("inventory", "products"));
        assertThat(dataSource.getSchema().primaryKeys()).containsExactly("id");
        assertThat(dataSource.getMetadataAccessor().listSchemas(null)).contains("inventory");
        assertThat(dataSource.getMetadataAccessor().listTables(null, "inventory"))
                .contains(TableId.tableId("inventory", "products"));
        assertThatThrownBy(() -> dataSource.getMetadataAccessor().listNamespaces())
                .isInstanceOf(UnsupportedOperationException.class);

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);
        FlinkSourceFunctionProvider provider =
                (FlinkSourceFunctionProvider) dataSource.getEventSourceProvider();
        DataStreamSource<Event> stream =
                env.addSource(provider.getSourceFunction(), new EventTypeInfo());
        CloseableIterator<Event> iterator = stream.executeAndCollect();

        List<Event> snapshotEvents = collectNext(iterator, 10);
        assertThat(snapshotEvents.get(0)).isInstanceOf(CreateTableEvent.class);
        CreateTableEvent createTableEvent = (CreateTableEvent) snapshotEvents.get(0);
        assertThat(createTableEvent.tableId()).isEqualTo(TableId.tableId("inventory", "products"));
        assertThat(createTableEvent.getSchema().getColumnNames())
                .containsExactly("id", "name", "description", "weight");

        long snapshotInserts =
                snapshotEvents.stream()
                        .filter(event -> event instanceof DataChangeEvent)
                        .map(DataChangeEvent.class::cast)
                        .filter(event -> event.op() == OperationType.INSERT)
                        .count();
        assertThat(snapshotInserts).isEqualTo(9);

        try (Connection connection = getJdbcConnection("inventory");
                Statement statement = connection.createStatement()) {
            statement.execute(
                    "UPDATE products SET description='18oz carpenter hammer' WHERE id=106;");
            statement.execute(
                    "INSERT INTO products VALUES (default,'jacket','water resistent white wind breaker',0.2);");
            statement.execute("DELETE FROM products WHERE id=109;");
        }

        List<Event> changeEvents = collectNext(iterator, 3);
        assertThat(
                        changeEvents.stream()
                                .filter(event -> event instanceof DataChangeEvent)
                                .map(DataChangeEvent.class::cast)
                                .map(DataChangeEvent::op))
                .contains(OperationType.UPDATE, OperationType.INSERT, OperationType.DELETE);
        iterator.close();
    }

    @Test
    void testNoMatchedTable() {
        initializeTidbTable("inventory");
        Map<String, String> options = baseOptions("inventory.missing");
        TiDBDataSourceFactory factory = new TiDBDataSourceFactory();
        assertThatThrownBy(() -> factory.createDataSource(new MockContext(options)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Cannot find any table");
    }

    @Test
    void testMultipleTablesSnapshotAndBinlog() throws Exception {
        initializeTidbTable("inventory");
        try (Connection connection = getJdbcConnection("inventory");
                Statement statement = connection.createStatement()) {
            statement.execute(
                    "CREATE TABLE customers (id INT PRIMARY KEY, name VARCHAR(64) NOT NULL)");
            statement.execute("INSERT INTO customers VALUES (1, 'alice'), (2, 'bob')");
        }

        Map<String, String> options = baseOptions("inventory.\\.*");
        TiDBDataSourceFactory factory = new TiDBDataSourceFactory();
        TiDBDataSource dataSource =
                (TiDBDataSource) factory.createDataSource(new MockContext(options));
        assertThat(dataSource.getCapturedTables())
                .containsExactly(
                        TableId.tableId("inventory", "customers"),
                        TableId.tableId("inventory", "products"));

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);
        FlinkSourceFunctionProvider provider =
                (FlinkSourceFunctionProvider) dataSource.getEventSourceProvider();
        CloseableIterator<Event> iterator =
                env.addSource(provider.getSourceFunction(), new EventTypeInfo())
                        .executeAndCollect();

        // 2 CreateTable + 2 customer inserts + 9 product inserts
        List<Event> snapshotEvents = collectNext(iterator, 13);
        assertThat(
                        snapshotEvents.stream()
                                .filter(event -> event instanceof CreateTableEvent)
                                .map(event -> ((CreateTableEvent) event).tableId()))
                .containsExactly(
                        TableId.tableId("inventory", "customers"),
                        TableId.tableId("inventory", "products"));
        assertThat(
                        snapshotEvents.stream()
                                .filter(event -> event instanceof DataChangeEvent)
                                .map(DataChangeEvent.class::cast)
                                .filter(event -> event.op() == OperationType.INSERT)
                                .count())
                .isEqualTo(11);

        try (Connection connection = getJdbcConnection("inventory");
                Statement statement = connection.createStatement()) {
            statement.execute("INSERT INTO customers VALUES (3, 'carol')");
            statement.execute(
                    "UPDATE products SET description='18oz carpenter hammer' WHERE id=106;");
        }

        List<Event> changeEvents = collectNext(iterator, 2);
        List<DataChangeEvent> dataChanges =
                changeEvents.stream()
                        .filter(event -> event instanceof DataChangeEvent)
                        .map(DataChangeEvent.class::cast)
                        .collect(java.util.stream.Collectors.toList());
        assertThat(dataChanges)
                .anyMatch(
                        event ->
                                event.tableId().equals(TableId.tableId("inventory", "customers"))
                                        && event.op() == OperationType.INSERT);
        assertThat(dataChanges)
                .anyMatch(
                        event ->
                                event.tableId().equals(TableId.tableId("inventory", "products"))
                                        && event.op() == OperationType.UPDATE);
        iterator.close();
    }

    private static Map<String, String> baseOptions(String tables) {
        Map<String, String> options = new HashMap<>();
        options.put(
                PD_ADDRESSES.key(),
                PD.getContainerIpAddress() + ":" + PD.getMappedPort(PD_PORT_ORIGIN));
        options.put(TABLES.key(), tables);
        options.put("tikv.grpc.timeout_in_ms", "20000");
        return options;
    }

    private static List<Event> collectNext(CloseableIterator<Event> iterator, int expected) {
        List<Event> events = new ArrayList<>();
        for (int i = 0; i < expected; i++) {
            events.add(iterator.next());
        }
        return events;
    }

    private static final class MockContext implements Factory.Context {

        private final Configuration factoryConfiguration;

        private MockContext(Map<String, String> options) {
            this.factoryConfiguration = Configuration.fromMap(options);
        }

        @Override
        public Configuration getFactoryConfiguration() {
            return factoryConfiguration;
        }

        @Override
        public Configuration getPipelineConfiguration() {
            return new Configuration();
        }

        @Override
        public ClassLoader getClassLoader() {
            return Thread.currentThread().getContextClassLoader();
        }
    }
}
