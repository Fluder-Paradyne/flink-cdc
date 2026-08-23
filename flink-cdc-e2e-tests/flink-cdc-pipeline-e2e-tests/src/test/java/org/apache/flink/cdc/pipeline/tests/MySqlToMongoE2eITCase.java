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

package org.apache.flink.cdc.pipeline.tests;

import org.apache.flink.cdc.common.test.utils.TestUtils;
import org.apache.flink.cdc.connectors.mysql.testutils.UniqueDatabase;
import org.apache.flink.cdc.pipeline.tests.utils.PipelineTestEnvironment;

import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoCollection;
import org.bson.Document;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.output.Slf4jLogConsumer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.utility.DockerImageName;

import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.Statement;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/** E2E test for MySQL to MongoDB pipeline. */
class MySqlToMongoE2eITCase extends PipelineTestEnvironment {

    private static final Logger LOG = LoggerFactory.getLogger(MySqlToMongoE2eITCase.class);

    private static final String INTER_CONTAINER_MONGO_ALIAS = "mongodb";

    @Container
    private static final GenericContainer<?> MONGO =
            new GenericContainer<>(DockerImageName.parse("mongo:7.0.14"))
                    .withNetwork(NETWORK)
                    .withNetworkAliases(INTER_CONTAINER_MONGO_ALIAS)
                    .withExposedPorts(27017)
                    .withCommand("mongod", "--bind_ip_all")
                    .waitingFor(Wait.forLogMessage(".*Waiting for connections.*", 1))
                    .withLogConsumer(new Slf4jLogConsumer(LOG));

    private final UniqueDatabase mysqlInventoryDatabase =
            new UniqueDatabase(MYSQL, "inventory", MYSQL_TEST_USER, MYSQL_TEST_PASSWORD);

    private MongoClient mongoClient;

    @BeforeEach
    public void before() throws Exception {
        super.before();
        mysqlInventoryDatabase.createAndInitialize();
        mongoClient = MongoClients.create(mongoConnectionString());
    }

    @AfterEach
    public void after() {
        if (mongoClient != null) {
            mongoClient.close();
        }
        mysqlInventoryDatabase.dropDatabase();
        super.after();
    }

    @Test
    void testMySqlToMongo() throws Exception {
        String database = mysqlInventoryDatabase.getDatabaseName();
        String pipelineJob =
                String.format(
                        "source:\n"
                                + "  type: mysql\n"
                                + "  hostname: %s\n"
                                + "  port: 3306\n"
                                + "  username: %s\n"
                                + "  password: %s\n"
                                + "  tables: %s.products\n"
                                + "  server-id: 5400-5404\n"
                                + "  server-time-zone: UTC\n\n"
                                + "sink:\n"
                                + "  type: mongodb\n"
                                + "  hosts: %s:27017\n\n"
                                + "pipeline:\n"
                                + "  name: mysql-to-mongodb\n"
                                + "  parallelism: 1\n",
                        INTER_CONTAINER_MYSQL_ALIAS,
                        MYSQL_TEST_USER,
                        MYSQL_TEST_PASSWORD,
                        database,
                        INTER_CONTAINER_MONGO_ALIAS);
        Path mongoJar = TestUtils.getResource("mongodb-cdc-pipeline-connector.jar");
        submitPipelineJob(pipelineJob, mongoJar);
        waitUntilJobRunning(Duration.ofSeconds(30));

        waitForCount(database, "products", 9);
        List<Document> snapshot = readAll(database, "products");
        assertThat(findName(snapshot, 101)).isEqualTo("scooter");
        assertThat(findName(snapshot, 109)).isEqualTo("spare tire");

        String mysqlJdbcUrl =
                String.format(
                        "jdbc:mysql://%s:%s/%s",
                        MYSQL.getHost(), MYSQL.getDatabasePort(), database);
        try (Connection conn =
                        DriverManager.getConnection(
                                mysqlJdbcUrl, MYSQL_TEST_USER, MYSQL_TEST_PASSWORD);
                Statement stmt = conn.createStatement()) {
            stmt.execute("UPDATE products SET name='updated-scooter' WHERE id=101");
            stmt.execute("DELETE FROM products_on_hand WHERE product_id=109");
            stmt.execute("DELETE FROM orders WHERE product_id=109");
            stmt.execute("DELETE FROM products WHERE id=109");
            stmt.execute(
                    "INSERT INTO products VALUES (default,'new-item','freshly inserted',1.23)");
        }

        waitForChangelog(database, "products");
        List<Document> after = readAll(database, "products");
        assertThat(findName(after, 101)).isEqualTo("updated-scooter");
        assertThat(
                        after.stream()
                                .noneMatch(
                                        doc ->
                                                doc.get("_id") instanceof Number
                                                        && ((Number) doc.get("_id")).longValue()
                                                                == 109))
                .isTrue();
        assertThat(after.stream().anyMatch(doc -> "new-item".equals(doc.get("name")))).isTrue();
    }

    private void waitForCount(String database, String collection, int expected) throws Exception {
        long deadline = System.currentTimeMillis() + EVENT_WAITING_TIMEOUT.toMillis();
        long actual = -1;
        while (System.currentTimeMillis() < deadline) {
            actual = mongoClient.getDatabase(database).getCollection(collection).countDocuments();
            if (actual == expected) {
                return;
            }
            Thread.sleep(500);
        }
        throw new AssertionError(
                "Timed out waiting for "
                        + expected
                        + " documents in "
                        + database
                        + "."
                        + collection
                        + ", last count="
                        + actual);
    }

    private void waitForChangelog(String database, String collection) throws Exception {
        long deadline = System.currentTimeMillis() + EVENT_WAITING_TIMEOUT.toMillis();
        List<Document> docs = Collections.emptyList();
        while (System.currentTimeMillis() < deadline) {
            docs = readAll(database, collection);
            boolean updated = "updated-scooter".equals(findName(docs, 101));
            boolean deleted =
                    docs.stream()
                            .noneMatch(
                                    doc ->
                                            doc.get("_id") instanceof Number
                                                    && ((Number) doc.get("_id")).longValue()
                                                            == 109);
            boolean inserted = docs.stream().anyMatch(doc -> "new-item".equals(doc.get("name")));
            if (updated && deleted && inserted) {
                return;
            }
            Thread.sleep(500);
        }
        throw new AssertionError(
                "Timed out waiting for changelog in "
                        + database
                        + "."
                        + collection
                        + ", last documents="
                        + docs);
    }

    private List<Document> readAll(String database, String collection) {
        List<Document> docs = new ArrayList<>();
        MongoCollection<Document> mongoCollection =
                mongoClient.getDatabase(database).getCollection(collection);
        mongoCollection.find().into(docs);
        return docs;
    }

    private static String findName(List<Document> docs, int id) {
        return docs.stream()
                .filter(
                        doc ->
                                doc.get("_id") instanceof Number
                                        && ((Number) doc.get("_id")).longValue() == id)
                .map(doc -> doc.getString("name"))
                .findFirst()
                .orElse(null);
    }

    private static String mongoConnectionString() {
        return "mongodb://" + MONGO.getHost() + ":" + MONGO.getMappedPort(27017);
    }
}
