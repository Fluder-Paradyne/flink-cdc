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

package org.apache.flink.cdc.connectors.mongodb.utils;

import org.apache.flink.cdc.common.event.TableId;
import org.apache.flink.cdc.connectors.mongodb.sink.MongoSinkSettings;

import com.mongodb.ConnectionString;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for {@link MongoUtils}. */
class MongoUtilsTest {

    @Test
    void testBuildConnectionStringFromHosts() {
        String uri =
                MongoUtils.buildConnectionString(
                        null,
                        "localhost:27017,localhost:27018",
                        "user",
                        "p@ss",
                        "authSource=admin");
        assertThat(uri)
                .startsWith("mongodb://user:p%40ss@localhost:27017,localhost:27018/")
                .contains("authSource=admin");
    }

    @Test
    void testBuildConnectionStringFromUri() {
        String uri =
                MongoUtils.buildConnectionString(
                        "mongodb://localhost:27017", null, null, null, "replicaSet=rs0");
        assertThat(uri).isEqualTo("mongodb://localhost:27017?replicaSet=rs0");
    }

    @Test
    void testRequireUriOrHosts() {
        assertThatThrownBy(() -> MongoUtils.buildConnectionString(null, null, null, null, null))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("uri");
    }

    @Test
    void testResolveNamespaceUsesSchemaAsDatabase() {
        MongoSinkSettings settings = settings(null);
        MongoNamespace namespace =
                MongoUtils.resolveNamespace(TableId.tableId("inventory", "products"), settings);
        assertThat(namespace.getDatabase()).isEqualTo("inventory");
        assertThat(namespace.getCollection()).isEqualTo("products");
    }

    @Test
    void testResolveNamespaceHonorsDatabaseOverride() {
        MongoSinkSettings settings = settings("cdc");
        MongoNamespace namespace =
                MongoUtils.resolveNamespace(TableId.tableId("inventory", "products"), settings);
        assertThat(namespace.getDatabase()).isEqualTo("cdc");
        assertThat(namespace.getCollection()).isEqualTo("products");
    }

    @Test
    void testResolveNamespaceFailsWithoutDatabase() {
        MongoSinkSettings settings = settings(null);
        assertThatThrownBy(
                        () -> MongoUtils.resolveNamespace(TableId.tableId("only_table"), settings))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("database");
    }

    @Test
    void testDoNotOverlayCredentialWhenUriAlreadyHasUser() {
        String uri =
                MongoUtils.buildConnectionString(
                        null, "localhost:27017", "user", "secret", "authMechanism=SCRAM-SHA-1");
        MongoSinkSettings settings =
                new MongoSinkSettings(uri, "user", "secret", null, 500, 5000L, 3, "majority", 20);
        assertThat(MongoUtils.shouldAttachCredential(new ConnectionString(uri), settings))
                .isFalse();
    }

    @Test
    void testOverlayCredentialWhenUriHasNoUser() {
        MongoSinkSettings settings =
                new MongoSinkSettings(
                        "mongodb://localhost:27017",
                        "user",
                        "secret",
                        null,
                        500,
                        5000L,
                        3,
                        "majority",
                        20);
        assertThat(
                        MongoUtils.shouldAttachCredential(
                                new ConnectionString("mongodb://localhost:27017"), settings))
                .isTrue();
    }

    private static MongoSinkSettings settings(String database) {
        return new MongoSinkSettings(
                "mongodb://localhost:27017", null, null, database, 500, 5000L, 3, "majority", 20);
    }
}
