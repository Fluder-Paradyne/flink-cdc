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
import org.apache.flink.cdc.connectors.postgres.testutils.UniqueDatabase;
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
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.containers.output.Slf4jLogConsumer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.utility.DockerImageName;

import java.nio.file.Path;
import java.sql.Connection;
import java.sql.Statement;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

import static org.apache.flink.cdc.connectors.postgres.PostgresTestBase.getJdbcConnection;
import static org.apache.flink.cdc.connectors.postgres.PostgresTestBase.getSlotName;
import static org.assertj.core.api.Assertions.assertThat;

/** E2E test for PostgreSQL to MongoDB pipeline. */
class PostgresToMongoE2eITCase extends PipelineTestEnvironment {

    private static final Logger LOG = LoggerFactory.getLogger(PostgresToMongoE2eITCase.class);

    private static final String POSTGRES_TEST_USER = "postgres";
    private static final String POSTGRES_TEST_PASSWORD = "postgres";
    private static final String INTER_CONTAINER_POSTGRES_ALIAS = "postgres";
    private static final String INTER_CONTAINER_MONGO_ALIAS = "mongodb";
    private static final String MONGO_DATABASE = "inventory";
    private static final String MONGO_COLLECTION = "products";

    private static final DockerImageName PG_IMAGE =
            DockerImageName.parse("postgres:14").asCompatibleSubstituteFor("postgres");

    @Container
    private static final PostgreSQLContainer<?> POSTGRES =
            new PostgreSQLContainer<>(PG_IMAGE)
                    .withNetworkAliases(INTER_CONTAINER_POSTGRES_ALIAS)
                    .withNetwork(NETWORK)
                    .withUsername(POSTGRES_TEST_USER)
                    .withPassword(POSTGRES_TEST_PASSWORD)
                    .withLogConsumer(new Slf4jLogConsumer(LOG))
                    .withCommand(
                            "postgres",
                            "-c",
                            "fsync=off",
                            "-c",
                            "max_replication_slots=20",
                            "-c",
                            "wal_level=logical")
                    .waitingFor(Wait.forListeningPort())
                    .withStartupTimeout(Duration.ofSeconds(30L));

    @Container
    private static final GenericContainer<?> MONGO =
            new GenericContainer<>(DockerImageName.parse("mongo:7.0.14"))
                    .withNetwork(NETWORK)
                    .withNetworkAliases(INTER_CONTAINER_MONGO_ALIAS)
                    .withExposedPorts(27017)
                    .withCommand("mongod", "--bind_ip_all")
                    .waitingFor(Wait.forLogMessage(".*Waiting for connections.*", 1))
                    .withLogConsumer(new Slf4jLogConsumer(LOG));

    private final UniqueDatabase postgresInventoryDatabase =
            new UniqueDatabase(
                    POSTGRES,
                    "postgres",
                    "postgres_inventory",
                    POSTGRES_TEST_USER,
                    POSTGRES_TEST_PASSWORD);

    private MongoClient mongoClient;
    private String slotName;

    @BeforeEach
    public void before() throws Exception {
        super.before();
        slotName = getSlotName();
        postgresInventoryDatabase.createAndInitialize();
        mongoClient = MongoClients.create(mongoConnectionString());
    }

    @AfterEach
    public void after() {
        if (mongoClient != null) {
            mongoClient.close();
        }
        if (slotName != null) {
            postgresInventoryDatabase.removeSlot(slotName);
        }
        postgresInventoryDatabase.dropDatabase();
        super.after();
    }

    @Test
    void testPostgresToMongo() throws Exception {
        String pipelineJob =
                String.format(
                        "source:\n"
                                + "  type: postgres\n"
                                + "  hostname: %s\n"
                                + "  port: 5432\n"
                                + "  username: %s\n"
                                + "  password: %s\n"
                                + "  tables: %s.inventory.products\n"
                                + "  slot.name: %s\n"
                                + "  scan.startup.mode: initial\n"
                                + "  server-time-zone: UTC\n"
                                + "  connect.timeout: 120s\n\n"
                                + "sink:\n"
                                + "  type: mongodb\n"
                                + "  hosts: %s:27017\n\n"
                                + "pipeline:\n"
                                + "  name: postgres-to-mongodb\n"
                                + "  parallelism: 1\n",
                        INTER_CONTAINER_POSTGRES_ALIAS,
                        POSTGRES_TEST_USER,
                        POSTGRES_TEST_PASSWORD,
                        postgresInventoryDatabase.getDatabaseName(),
                        slotName,
                        INTER_CONTAINER_MONGO_ALIAS);
        Path postgresJar = TestUtils.getResource("postgres-cdc-pipeline-connector.jar");
        Path mongoJar = TestUtils.getResource("mongodb-cdc-pipeline-connector.jar");
        submitPipelineJob(pipelineJob, postgresJar, mongoJar);
        waitUntilJobRunning(Duration.ofSeconds(30));

        waitForCount(9);
        List<Document> snapshot = readAll();
        assertThat(findName(snapshot, 101)).isEqualTo("scooter");
        assertThat(findName(snapshot, 109)).isEqualTo("spare tire");

        try (Connection conn =
                        getJdbcConnection(POSTGRES, postgresInventoryDatabase.getDatabaseName());
                Statement stmt = conn.createStatement()) {
            stmt.execute("UPDATE inventory.products SET name='updated-scooter' WHERE id=101");
            stmt.execute("DELETE FROM inventory.products WHERE id=109");
            stmt.execute(
                    "INSERT INTO inventory.products VALUES (default,'new-item','freshly inserted',1.23,'2024-01-10 19:00:00+00')");
        }

        waitForChangelog();
        List<Document> after = readAll();
        assertThat(findName(after, 101)).isEqualTo("updated-scooter");
        assertThat(after.stream().noneMatch(doc -> idEquals(doc, 109))).isTrue();
        assertThat(after.stream().anyMatch(doc -> "new-item".equals(doc.get("name")))).isTrue();
    }

    private void waitForCount(int expected) throws Exception {
        long deadline = System.currentTimeMillis() + EVENT_WAITING_TIMEOUT.toMillis();
        long actual = -1;
        while (System.currentTimeMillis() < deadline) {
            actual =
                    mongoClient
                            .getDatabase(MONGO_DATABASE)
                            .getCollection(MONGO_COLLECTION)
                            .countDocuments();
            if (actual == expected) {
                return;
            }
            Thread.sleep(500);
        }
        throw new AssertionError(
                "Timed out waiting for "
                        + expected
                        + " documents in "
                        + MONGO_DATABASE
                        + "."
                        + MONGO_COLLECTION
                        + ", last count="
                        + actual);
    }

    private void waitForChangelog() throws Exception {
        long deadline = System.currentTimeMillis() + EVENT_WAITING_TIMEOUT.toMillis();
        List<Document> docs = Collections.emptyList();
        while (System.currentTimeMillis() < deadline) {
            docs = readAll();
            boolean updated = "updated-scooter".equals(findName(docs, 101));
            boolean deleted = docs.stream().noneMatch(doc -> idEquals(doc, 109));
            boolean inserted = docs.stream().anyMatch(doc -> "new-item".equals(doc.get("name")));
            if (updated && deleted && inserted) {
                return;
            }
            Thread.sleep(500);
        }
        throw new AssertionError(
                "Timed out waiting for changelog in "
                        + MONGO_DATABASE
                        + "."
                        + MONGO_COLLECTION
                        + ", last documents="
                        + docs);
    }

    private List<Document> readAll() {
        List<Document> docs = new ArrayList<>();
        MongoCollection<Document> mongoCollection =
                mongoClient.getDatabase(MONGO_DATABASE).getCollection(MONGO_COLLECTION);
        mongoCollection.find().into(docs);
        return docs;
    }

    private static String findName(List<Document> docs, int id) {
        return docs.stream()
                .filter(doc -> idEquals(doc, id))
                .map(doc -> doc.getString("name"))
                .findFirst()
                .orElse(null);
    }

    private static boolean idEquals(Document doc, int id) {
        Object raw = doc.get("_id");
        return raw instanceof Number && ((Number) raw).longValue() == id;
    }

    private static String mongoConnectionString() {
        return "mongodb://" + MONGO.getHost() + ":" + MONGO.getMappedPort(27017);
    }
}
