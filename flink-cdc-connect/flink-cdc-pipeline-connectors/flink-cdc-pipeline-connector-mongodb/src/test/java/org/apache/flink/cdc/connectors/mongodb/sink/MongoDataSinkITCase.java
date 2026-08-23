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

import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.connector.sink2.Sink;
import org.apache.flink.cdc.common.event.CreateTableEvent;
import org.apache.flink.cdc.common.event.DropTableEvent;
import org.apache.flink.cdc.common.event.Event;
import org.apache.flink.cdc.common.event.TableId;
import org.apache.flink.cdc.common.event.TruncateTableEvent;
import org.apache.flink.cdc.common.sink.FlinkSinkProvider;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoCollection;
import org.bson.Document;
import org.bson.types.Decimal128;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.MongoDBContainer;

import java.math.BigDecimal;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.Date;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/** IT cases for {@link MongoDataSink} against MongoDB 6 and 7. */
abstract class MongoDataSinkITCase {

    protected abstract MongoDBContainer mongo();

    private MongoClient client;

    @AfterEach
    void tearDown() {
        if (client != null) {
            client.close();
        }
    }

    @Test
    void testInsert() throws Exception {
        TableId tableId = TableId.tableId("inventory", "products");
        runJob(MongoTestUtils.insertEvents(tableId));

        List<Document> docs = readAll("inventory", "products");
        assertThat(docs).hasSize(2);
        Document first = findById(docs, 1);
        assertThat(first.get("name")).isEqualTo("value1");
        assertThat(first.get("number")).isEqualTo(1.0d);
        assertThat(first.get("flag")).isEqualTo(true);
        assertThat(first.get("amount")).isEqualTo(new Decimal128(new BigDecimal("10.00")));
        assertThat(first.get("ts")).isInstanceOf(Date.class);
        assertThat(first.containsKey("id")).isFalse();
        assertThat(findById(docs, 2).get("name")).isEqualTo("value2");
    }

    @Test
    void testUpsertAndDelete() throws Exception {
        TableId tableId = TableId.tableId("inventory", "changelog");
        runJob(MongoTestUtils.insertUpdateDeleteEvents(tableId));

        List<Document> docs = readAll("inventory", "changelog");
        assertThat(docs).hasSize(1);
        Document remaining = findById(docs, 1);
        assertThat(remaining.get("name")).isEqualTo("updated");
        assertThat(remaining.get("number")).isEqualTo(9.0d);
        assertThat(remaining.get("flag")).isEqualTo(false);
        assertThat(findByIdOrNull(docs, 2)).isNull();
    }

    @Test
    void testPrimaryKeyUpdateDeletesOldId() throws Exception {
        TableId tableId = TableId.tableId("inventory", "pk_move");
        runJob(MongoTestUtils.primaryKeyUpdateEvents(tableId));

        List<Document> docs = readAll("inventory", "pk_move");
        assertThat(docs).hasSize(1);
        assertThat(findByIdOrNull(docs, 1)).isNull();
        Document moved = findById(docs, 10);
        assertThat(moved.get("name")).isEqualTo("moved");
        assertThat(moved.get("number")).isEqualTo(1.5d);
    }

    @Test
    void testAddColumnIsNoOp() throws Exception {
        TableId tableId = TableId.tableId("inventory", "evolved");
        runJob(MongoTestUtils.addColumnEvents(tableId));

        List<Document> docs = readAll("inventory", "evolved");
        assertThat(docs).hasSize(1);
        Document doc = findById(docs, 3);
        assertThat(doc.get("name")).isEqualTo("value3");
        assertThat(doc.get("extra")).isEqualTo(true);
    }

    @Test
    void testMetadataCreateDropTruncate() throws Exception {
        TableId tableId = TableId.tableId("inventory", "meta");
        MongoSinkSettings settings = settings();
        try (MongoMetadataApplier applier = new MongoMetadataApplier(settings)) {
            applier.applySchemaChange(new CreateTableEvent(tableId, MongoTestUtils.baseSchema()));
            MongoCollection<Document> collection =
                    client().getDatabase("inventory").getCollection("meta");
            collection.insertOne(new Document("_id", 1).append("name", "tmp"));
            assertThat(collection.countDocuments()).isEqualTo(1);

            applier.applySchemaChange(new TruncateTableEvent(tableId));
            assertThat(collection.countDocuments()).isEqualTo(0);

            collection.insertOne(new Document("_id", 2).append("name", "again"));
            applier.applySchemaChange(new DropTableEvent(tableId));
            assertThat(collectionNames("inventory")).doesNotContain("meta");
        }
    }

    @Test
    void testUriConnection() throws Exception {
        TableId tableId = TableId.tableId("inventory", "via_uri");
        MongoSinkSettings settings =
                new MongoSinkSettings(
                        mongo().getConnectionString(),
                        null,
                        null,
                        null,
                        10,
                        1000L,
                        3,
                        "majority",
                        10);
        runJob(settings, MongoTestUtils.insertEvents(tableId));
        assertThat(readAll("inventory", "via_uri")).hasSize(2);
    }

    private void runJob(List<Event> events) throws Exception {
        runJob(settings(), events);
    }

    private void runJob(MongoSinkSettings settings, List<Event> events) throws Exception {
        runJob(settings, events, 1);
    }

    private void runJob(MongoSinkSettings settings, List<Event> events, int parallelism)
            throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(parallelism);
        env.enableCheckpointing(3000);
        MongoDataSink sink = new MongoDataSink(settings, ZoneId.of("UTC"));
        DataStream<Event> stream = env.fromCollection(events, TypeInformation.of(Event.class));
        Sink<Event> mongoSink = ((FlinkSinkProvider) sink.getEventSinkProvider()).getSink();
        stream.sinkTo(mongoSink);
        env.execute("Mongo Sink Test");
    }

    private MongoSinkSettings settings() {
        String hostPort = mongo().getHost() + ":" + mongo().getFirstMappedPort();
        return new MongoSinkSettings(
                "mongodb://" + hostPort, null, null, null, 10, 1000L, 3, "majority", 10);
    }

    private MongoClient client() {
        if (client == null) {
            client = MongoClients.create(mongo().getConnectionString());
        }
        return client;
    }

    private List<Document> readAll(String database, String collection) {
        List<Document> docs = new ArrayList<>();
        client().getDatabase(database).getCollection(collection).find().into(docs);
        return docs;
    }

    private List<String> collectionNames(String database) {
        List<String> names = new ArrayList<>();
        client().getDatabase(database).listCollectionNames().into(names);
        return names;
    }

    private static Document findById(List<Document> docs, int id) {
        Document found = findByIdOrNull(docs, id);
        assertThat(found).isNotNull();
        return found;
    }

    @Test
    void testAlterIntegerPkTypeKeepsSingleDocument() throws Exception {
        TableId tableId = TableId.tableId("inventory", "pk_type");
        runJob(MongoTestUtils.integerPkTypeChangeEvents(tableId));
        List<Document> docs = readAll("inventory", "pk_type");
        assertThat(docs).hasSize(1);
        Document doc = findById(docs, 1);
        assertThat(doc.get("_id")).isEqualTo(1L);
        assertThat(doc.get("name")).isEqualTo("after-alter");
    }

    private static Document findByIdOrNull(List<Document> docs, int id) {
        return docs.stream().filter(doc -> idEquals(doc.get("_id"), id)).findFirst().orElse(null);
    }

    private static boolean idEquals(Object raw, int id) {
        return raw instanceof Number && ((Number) raw).longValue() == id;
    }
}
