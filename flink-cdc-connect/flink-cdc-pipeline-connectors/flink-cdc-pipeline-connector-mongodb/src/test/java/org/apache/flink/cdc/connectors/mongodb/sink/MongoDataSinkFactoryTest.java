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

package org.apache.flink.cdc.connectors.mongodb.sink;

import org.apache.flink.cdc.common.configuration.Configuration;
import org.apache.flink.cdc.common.factories.DataSinkFactory;
import org.apache.flink.cdc.common.factories.FactoryHelper;
import org.apache.flink.cdc.common.sink.DataSink;
import org.apache.flink.cdc.composer.utils.FactoryDiscoveryUtils;
import org.apache.flink.table.api.ValidationException;

import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for {@link MongoDataSinkFactory}. */
class MongoDataSinkFactoryTest {

    @Test
    void testCreateDataSinkFromHosts() {
        DataSink sink = createSink(validHostsOptions());
        assertThat(sink).isInstanceOf(MongoDataSink.class);
        MongoSinkSettings settings = ((MongoDataSink) sink).getSettings();
        assertThat(settings.getConnectionString()).contains("localhost:27017");
        assertThat(settings.getDefaultDatabase()).isEqualTo("cdc");
    }

    @Test
    void testCreateDataSinkFromUri() {
        Map<String, String> options = new HashMap<>();
        options.put("uri", "mongodb://localhost:27017");
        DataSink sink = createSink(options);
        assertThat(sink).isInstanceOf(MongoDataSink.class);
    }

    @Test
    void testMissingConnection() {
        assertThatThrownBy(() -> createSink(new HashMap<>()))
                .isInstanceOf(ValidationException.class)
                .hasMessageContaining("uri")
                .hasMessageContaining("hosts");
    }

    @Test
    void testUnsupportedOption() {
        Map<String, String> options = validHostsOptions();
        options.put("unsupported_key", "x");
        assertThatThrownBy(() -> createSink(options))
                .isInstanceOf(ValidationException.class)
                .hasMessageContaining("unsupported_key");
    }

    private DataSink createSink(Map<String, String> options) {
        DataSinkFactory factory =
                FactoryDiscoveryUtils.getFactoryByIdentifier(
                        MongoDataSinkFactory.IDENTIFIER, DataSinkFactory.class);
        Configuration conf = Configuration.fromMap(options);
        return factory.createDataSink(
                new FactoryHelper.DefaultContext(
                        conf, conf, Thread.currentThread().getContextClassLoader()));
    }

    private Map<String, String> validHostsOptions() {
        Map<String, String> options = new HashMap<>();
        options.put("hosts", "localhost:27017");
        options.put("username", "user");
        options.put("password", "pwd");
        options.put("database", "cdc");
        return options;
    }
}
