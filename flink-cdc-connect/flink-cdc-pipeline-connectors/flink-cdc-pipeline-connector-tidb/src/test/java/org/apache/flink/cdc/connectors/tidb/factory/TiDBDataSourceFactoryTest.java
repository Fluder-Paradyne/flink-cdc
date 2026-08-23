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

import org.apache.flink.cdc.common.configuration.Configuration;
import org.apache.flink.cdc.common.factories.Factory;
import org.apache.flink.table.api.ValidationException;

import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.Map;

import static org.apache.flink.cdc.connectors.tidb.source.TiDBDataSourceOptions.HOST_MAPPING;
import static org.apache.flink.cdc.connectors.tidb.source.TiDBDataSourceOptions.PD_ADDRESSES;
import static org.apache.flink.cdc.connectors.tidb.source.TiDBDataSourceOptions.SCAN_STARTUP_MODE;
import static org.apache.flink.cdc.connectors.tidb.source.TiDBDataSourceOptions.TABLES;
import static org.apache.flink.cdc.connectors.tidb.source.TiDBDataSourceOptions.TABLES_EXCLUDE;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for {@link TiDBDataSourceFactory}. */
class TiDBDataSourceFactoryTest {

    @Test
    void testIdentifierAndOptions() {
        TiDBDataSourceFactory factory = new TiDBDataSourceFactory();
        assertThat(factory.identifier()).isEqualTo(TiDBDataSourceFactory.IDENTIFIER);
        assertThat(factory.requiredOptions()).containsExactlyInAnyOrder(PD_ADDRESSES, TABLES);
        assertThat(factory.optionalOptions())
                .contains(TABLES_EXCLUDE, SCAN_STARTUP_MODE, HOST_MAPPING);
    }

    @Test
    void testMissingRequiredOption() {
        Map<String, String> options = new HashMap<>();
        options.put(TABLES.key(), "inventory.products");
        TiDBDataSourceFactory factory = new TiDBDataSourceFactory();
        assertThatThrownBy(() -> factory.createDataSource(new MockContext(options)))
                .isInstanceOf(ValidationException.class)
                .hasMessageContaining(PD_ADDRESSES.key());
    }

    @Test
    void testUnsupportedOption() {
        Map<String, String> options = new HashMap<>();
        options.put(PD_ADDRESSES.key(), "127.0.0.1:2379");
        options.put(TABLES.key(), "inventory.products");
        options.put("unsupported_key", "value");
        TiDBDataSourceFactory factory = new TiDBDataSourceFactory();
        assertThatThrownBy(() -> factory.createDataSource(new MockContext(options)))
                .isInstanceOf(ValidationException.class)
                .hasMessageContaining("unsupported_key");
    }

    @Test
    void testInvalidStartupMode() {
        Map<String, String> options = new HashMap<>();
        options.put(PD_ADDRESSES.key(), "127.0.0.1:2379");
        options.put(TABLES.key(), "inventory.products");
        options.put(SCAN_STARTUP_MODE.key(), "snapshot");
        TiDBDataSourceFactory factory = new TiDBDataSourceFactory();
        assertThatThrownBy(() -> factory.createDataSource(new MockContext(options)))
                .isInstanceOf(ValidationException.class)
                .hasMessageContaining("scan.startup.mode");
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
