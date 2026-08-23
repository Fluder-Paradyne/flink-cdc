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

import org.apache.flink.cdc.common.data.binary.BinaryStringData;
import org.apache.flink.cdc.common.event.DataChangeEvent;
import org.apache.flink.cdc.common.event.DropColumnEvent;
import org.apache.flink.cdc.common.event.RenameColumnEvent;
import org.apache.flink.cdc.common.event.TableId;
import org.apache.flink.cdc.common.function.HashFunction;
import org.apache.flink.cdc.common.schema.PhysicalColumn;
import org.apache.flink.cdc.common.schema.Schema;
import org.apache.flink.cdc.common.types.DataTypes;
import org.apache.flink.cdc.common.types.RowType;
import org.apache.flink.cdc.connectors.mongodb.utils.MongoIdExtractor;
import org.apache.flink.cdc.runtime.typeutils.BinaryRecordDataGenerator;

import com.mongodb.MongoCommandException;
import com.mongodb.MongoSocketException;
import com.mongodb.ServerAddress;
import org.bson.BsonDocument;
import org.junit.jupiter.api.Test;

import java.util.Collections;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for schema remapping and table-level hashing. */
class MongoEventSinkWriterTest {

    @Test
    void testRenameRemapsPrimaryKey() {
        TableId tableId = TableId.tableId("db", "t");
        Schema original =
                Schema.newBuilder()
                        .column(new PhysicalColumn("id", DataTypes.INT().notNull(), null))
                        .column(new PhysicalColumn("name", DataTypes.STRING(), null))
                        .primaryKey("id")
                        .build();
        Schema updated =
                MongoEventSinkWriter.applyLocalSchemaChange(
                        original,
                        new RenameColumnEvent(tableId, Collections.singletonMap("id", "pk")));
        assertThat(updated.primaryKeys()).containsExactly("pk");
        assertThat(updated.getColumnNames()).containsExactly("pk", "name");
        MongoIdExtractor.validatePrimaryKey(tableId, updated);
    }

    @Test
    void testDropPrimaryKeyIsRejected() {
        TableId tableId = TableId.tableId("db", "t");
        Schema original =
                Schema.newBuilder()
                        .column(new PhysicalColumn("id", DataTypes.INT().notNull(), null))
                        .column(new PhysicalColumn("name", DataTypes.STRING(), null))
                        .primaryKey("id")
                        .build();
        assertThatThrownBy(
                        () ->
                                MongoEventSinkWriter.applyLocalSchemaChange(
                                        original,
                                        new DropColumnEvent(
                                                tableId, Collections.singletonList("id"))))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Cannot drop primary key column");
    }

    @Test
    void testHashFunctionPinsTable() {
        TableId tableId = TableId.tableId("inventory", "products");
        Schema schema = MongoTestUtils.baseSchema();
        HashFunction<DataChangeEvent> hash =
                new MongoHashFunctionProvider().getHashFunction(tableId, schema);
        BinaryRecordDataGenerator generator =
                new BinaryRecordDataGenerator(RowType.of(DataTypes.INT(), DataTypes.STRING()));
        Schema simple =
                Schema.newBuilder()
                        .column(new PhysicalColumn("id", DataTypes.INT().notNull(), null))
                        .column(new PhysicalColumn("name", DataTypes.STRING(), null))
                        .primaryKey("id")
                        .build();
        DataChangeEvent insert =
                DataChangeEvent.insertEvent(
                        tableId,
                        new BinaryRecordDataGenerator(
                                        RowType.of(DataTypes.INT(), DataTypes.STRING()))
                                .generate(new Object[] {1, BinaryStringData.fromString("a")}));
        DataChangeEvent moved =
                DataChangeEvent.updateEvent(
                        tableId,
                        generator.generate(new Object[] {1, BinaryStringData.fromString("a")}),
                        generator.generate(new Object[] {10, BinaryStringData.fromString("b")}));
        DataChangeEvent otherTable =
                DataChangeEvent.insertEvent(
                        TableId.tableId("inventory", "other"),
                        generator.generate(new Object[] {1, BinaryStringData.fromString("a")}));
        assertThat(hash.hashcode(insert)).isEqualTo(hash.hashcode(moved));
        assertThat(hash.hashcode(insert)).isNotEqualTo(hash.hashcode(otherTable));
        assertThat(simple.primaryKeys()).containsExactly("id");
    }

    @Test
    void testRetryableNetworkErrors() {
        assertThat(
                        MongoEventSinkWriter.isRetryable(
                                new MongoSocketException("broken", new ServerAddress())))
                .isTrue();
    }

    @Test
    void testAuthAndCommandErrorsAreNotRetryable() {
        MongoCommandException unauthorized =
                new MongoCommandException(
                        BsonDocument.parse("{ok: 0, errmsg: 'not authorized', code: 13}"),
                        new ServerAddress());
        assertThat(MongoEventSinkWriter.isRetryable(unauthorized)).isFalse();
    }
}
