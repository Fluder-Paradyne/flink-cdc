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

import org.apache.flink.cdc.common.data.DecimalData;
import org.apache.flink.cdc.common.data.GenericRecordData;
import org.apache.flink.cdc.common.data.LocalZonedTimestampData;
import org.apache.flink.cdc.common.data.TimestampData;
import org.apache.flink.cdc.common.data.binary.BinaryStringData;
import org.apache.flink.cdc.common.schema.PhysicalColumn;
import org.apache.flink.cdc.common.schema.Schema;
import org.apache.flink.cdc.common.types.DataTypes;
import org.apache.flink.cdc.common.types.RowType;
import org.apache.flink.cdc.runtime.typeutils.BinaryRecordDataGenerator;

import org.bson.Document;
import org.bson.types.Decimal128;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.Date;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for {@link MongoRowConverter} and {@link MongoIdExtractor}. */
class MongoRowConverterTest {

    private static final ZoneId UTC = ZoneId.of("UTC");

    @Test
    void testConvertPrimitivesAndPrimaryKeyAsId() {
        Schema schema =
                Schema.newBuilder()
                        .column(new PhysicalColumn("id", DataTypes.INT().notNull(), null))
                        .column(new PhysicalColumn("name", DataTypes.STRING(), null))
                        .column(new PhysicalColumn("amount", DataTypes.DECIMAL(10, 2), null))
                        .column(new PhysicalColumn("flag", DataTypes.BOOLEAN(), null))
                        .primaryKey("id")
                        .build();
        BinaryRecordDataGenerator generator =
                new BinaryRecordDataGenerator(
                        RowType.of(
                                DataTypes.INT(),
                                DataTypes.STRING(),
                                DataTypes.DECIMAL(10, 2),
                                DataTypes.BOOLEAN()));
        Document document =
                MongoRowConverter.toDocument(
                        generator.generate(
                                new Object[] {
                                    1,
                                    BinaryStringData.fromString("scooter"),
                                    DecimalData.fromBigDecimal(new BigDecimal("3.14"), 10, 2),
                                    true
                                }),
                        schema,
                        UTC);

        assertThat(document.get("_id")).isEqualTo(1L);
        assertThat(document.containsKey("id")).isFalse();
        assertThat(document.get("name")).isEqualTo("scooter");
        assertThat(document.get("amount")).isEqualTo(new Decimal128(new BigDecimal("3.14")));
        assertThat(document.get("flag")).isEqualTo(true);
    }

    @Test
    void testCompositePrimaryKey() {
        Schema schema =
                Schema.newBuilder()
                        .column(new PhysicalColumn("a", DataTypes.INT().notNull(), null))
                        .column(new PhysicalColumn("b", DataTypes.STRING().notNull(), null))
                        .column(new PhysicalColumn("val", DataTypes.INT(), null))
                        .primaryKey("a", "b")
                        .build();
        BinaryRecordDataGenerator generator =
                new BinaryRecordDataGenerator(
                        RowType.of(DataTypes.INT(), DataTypes.STRING(), DataTypes.INT()));
        Document document =
                MongoRowConverter.toDocument(
                        generator.generate(new Object[] {7, BinaryStringData.fromString("x"), 9}),
                        schema,
                        UTC);

        assertThat(document.get("_id")).isEqualTo(new Document("a", 7L).append("b", "x"));
        assertThat(document.containsKey("a")).isFalse();
        assertThat(document.containsKey("b")).isFalse();
        assertThat(document.get("val")).isEqualTo(9);
    }

    @Test
    void testTimestampAndDateMapping() {
        Schema schema =
                Schema.newBuilder()
                        .column(new PhysicalColumn("id", DataTypes.INT().notNull(), null))
                        .column(new PhysicalColumn("ts", DataTypes.TIMESTAMP(3), null))
                        .column(new PhysicalColumn("ltz", DataTypes.TIMESTAMP_LTZ(3), null))
                        .column(new PhysicalColumn("d", DataTypes.DATE(), null))
                        .primaryKey("id")
                        .build();
        long millis = 1_633_024_800_000L;
        BinaryRecordDataGenerator generator =
                new BinaryRecordDataGenerator(
                        RowType.of(
                                DataTypes.INT(),
                                DataTypes.TIMESTAMP(3),
                                DataTypes.TIMESTAMP_LTZ(3),
                                DataTypes.DATE()));
        Document document =
                MongoRowConverter.toDocument(
                        generator.generate(
                                new Object[] {
                                    1,
                                    TimestampData.fromMillis(millis),
                                    LocalZonedTimestampData.fromEpochMillis(millis),
                                    org.apache.flink.cdc.common.data.DateData.fromLocalDate(
                                            LocalDate.of(2021, 9, 30))
                                }),
                        schema,
                        UTC);

        assertThat(((Date) document.get("ts")).toInstant()).isEqualTo(Instant.ofEpochMilli(millis));
        assertThat(((Date) document.get("ltz")).toInstant())
                .isEqualTo(Instant.ofEpochMilli(millis));
        assertThat(((Date) document.get("d")).toInstant())
                .isEqualTo(LocalDate.of(2021, 9, 30).atStartOfDay().toInstant(ZoneOffset.UTC));
    }

    @Test
    void testRejectMissingPrimaryKey() {
        Schema schema =
                Schema.newBuilder().column(new PhysicalColumn("id", DataTypes.INT(), null)).build();
        assertThatThrownBy(
                        () ->
                                MongoIdExtractor.validatePrimaryKey(
                                        org.apache.flink.cdc.common.event.TableId.tableId(
                                                "db", "t"),
                                        schema))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("requires a primary key");
    }

    @Test
    void testRejectNonPrimaryKeyIdColumn() {
        Schema schema =
                Schema.newBuilder()
                        .column(new PhysicalColumn("pk", DataTypes.INT().notNull(), null))
                        .column(new PhysicalColumn("_id", DataTypes.STRING(), null))
                        .primaryKey("pk")
                        .build();
        assertThatThrownBy(
                        () ->
                                MongoIdExtractor.validatePrimaryKey(
                                        org.apache.flink.cdc.common.event.TableId.tableId(
                                                "db", "t"),
                                        schema))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("non-primary-key column named '_id'");
    }

    @Test
    void testIntegerPrimaryKeyIsCanonicalizedToLong() {
        assertThat(MongoIdExtractor.canonicalizeId(1)).isEqualTo(1L);
        assertThat(MongoIdExtractor.canonicalizeId((short) 2)).isEqualTo(2L);
        assertThat(MongoIdExtractor.canonicalizeId((byte) 3)).isEqualTo(3L);
        assertThat(MongoIdExtractor.canonicalizeId(4L)).isEqualTo(4L);
    }

    @Test
    void testRejectOutOfRangeDecimal() {
        assertThatThrownBy(() -> MongoRowConverter.toDecimal128(new BigDecimal("1E7000")))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Decimal128");
    }

    @Test
    void testSetStringFallbackForStringArray() {
        Schema schema =
                Schema.newBuilder()
                        .column(new PhysicalColumn("id", DataTypes.INT().notNull(), null))
                        .column(
                                new PhysicalColumn(
                                        "tags", DataTypes.ARRAY(DataTypes.STRING()), null))
                        .primaryKey("id")
                        .build();
        GenericRecordData record = new GenericRecordData(2);
        record.setField(0, 1);
        record.setField(1, BinaryStringData.fromString("red,green"));
        Document document = MongoRowConverter.toDocument(record, schema, UTC);
        assertThat(document.get("tags")).isInstanceOf(java.util.List.class);
        assertThat((java.util.List<Object>) document.get("tags")).containsExactly("red", "green");
    }

    @Test
    void testArrayFallbackRejectedForNonStringElement() {
        Schema schema =
                Schema.newBuilder()
                        .column(new PhysicalColumn("id", DataTypes.INT().notNull(), null))
                        .column(new PhysicalColumn("nums", DataTypes.ARRAY(DataTypes.INT()), null))
                        .primaryKey("id")
                        .build();
        GenericRecordData record = new GenericRecordData(2);
        record.setField(0, 1);
        record.setField(1, BinaryStringData.fromString("1,2"));
        assertThatThrownBy(() -> MongoRowConverter.toDocument(record, schema, UTC))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void testAllowPrimaryKeyNamedId() {
        Schema schema =
                Schema.newBuilder()
                        .column(new PhysicalColumn("_id", DataTypes.INT().notNull(), null))
                        .column(new PhysicalColumn("name", DataTypes.STRING(), null))
                        .primaryKey("_id")
                        .build();
        MongoIdExtractor.validatePrimaryKey(
                org.apache.flink.cdc.common.event.TableId.tableId("db", "t"), schema);
    }
}
