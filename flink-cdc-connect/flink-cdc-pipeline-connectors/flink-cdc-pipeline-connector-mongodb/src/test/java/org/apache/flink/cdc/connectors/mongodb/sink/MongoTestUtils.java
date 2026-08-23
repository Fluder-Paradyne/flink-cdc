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

import org.apache.flink.cdc.common.data.DecimalData;
import org.apache.flink.cdc.common.data.TimestampData;
import org.apache.flink.cdc.common.data.binary.BinaryStringData;
import org.apache.flink.cdc.common.event.AddColumnEvent;
import org.apache.flink.cdc.common.event.CreateTableEvent;
import org.apache.flink.cdc.common.event.DataChangeEvent;
import org.apache.flink.cdc.common.event.Event;
import org.apache.flink.cdc.common.event.TableId;
import org.apache.flink.cdc.common.schema.PhysicalColumn;
import org.apache.flink.cdc.common.schema.Schema;
import org.apache.flink.cdc.common.types.DataTypes;
import org.apache.flink.cdc.common.types.RowType;
import org.apache.flink.cdc.runtime.typeutils.BinaryRecordDataGenerator;

import java.math.BigDecimal;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

/** Event fixtures for MongoDB sink tests. */
public class MongoTestUtils {

    private MongoTestUtils() {}

    public static List<Event> insertEvents(TableId tableId) {
        Schema schema = baseSchema();
        BinaryRecordDataGenerator generator = generator();
        return Arrays.asList(
                new CreateTableEvent(tableId, schema),
                DataChangeEvent.insertEvent(
                        tableId,
                        generator.generate(
                                new Object[] {
                                    1,
                                    1.0,
                                    BinaryStringData.fromString("value1"),
                                    true,
                                    DecimalData.fromBigDecimal(new BigDecimal("10.00"), 10, 2),
                                    TimestampData.fromMillis(1633024800000L)
                                })),
                DataChangeEvent.insertEvent(
                        tableId,
                        generator.generate(
                                new Object[] {
                                    2,
                                    2.0,
                                    BinaryStringData.fromString("value2"),
                                    false,
                                    DecimalData.fromBigDecimal(new BigDecimal("20.00"), 10, 2),
                                    TimestampData.fromMillis(1633111200000L)
                                })));
    }

    public static List<Event> insertUpdateDeleteEvents(TableId tableId) {
        Schema schema = baseSchema();
        BinaryRecordDataGenerator generator = generator();
        return Arrays.asList(
                new CreateTableEvent(tableId, schema),
                DataChangeEvent.insertEvent(
                        tableId,
                        generator.generate(
                                new Object[] {
                                    1,
                                    1.0,
                                    BinaryStringData.fromString("value1"),
                                    true,
                                    DecimalData.fromBigDecimal(new BigDecimal("10.00"), 10, 2),
                                    TimestampData.fromMillis(1633024800000L)
                                })),
                DataChangeEvent.updateEvent(
                        tableId,
                        generator.generate(
                                new Object[] {
                                    1,
                                    1.0,
                                    BinaryStringData.fromString("value1"),
                                    true,
                                    DecimalData.fromBigDecimal(new BigDecimal("10.00"), 10, 2),
                                    TimestampData.fromMillis(1633024800000L)
                                }),
                        generator.generate(
                                new Object[] {
                                    1,
                                    9.0,
                                    BinaryStringData.fromString("updated"),
                                    false,
                                    DecimalData.fromBigDecimal(new BigDecimal("11.00"), 10, 2),
                                    TimestampData.fromMillis(1633024800000L)
                                })),
                DataChangeEvent.insertEvent(
                        tableId,
                        generator.generate(
                                new Object[] {
                                    2,
                                    2.0,
                                    BinaryStringData.fromString("value2"),
                                    false,
                                    DecimalData.fromBigDecimal(new BigDecimal("20.00"), 10, 2),
                                    TimestampData.fromMillis(1633111200000L)
                                })),
                DataChangeEvent.deleteEvent(
                        tableId,
                        generator.generate(
                                new Object[] {
                                    2,
                                    2.0,
                                    BinaryStringData.fromString("value2"),
                                    false,
                                    DecimalData.fromBigDecimal(new BigDecimal("20.00"), 10, 2),
                                    TimestampData.fromMillis(1633111200000L)
                                })));
    }

    public static List<Event> addColumnEvents(TableId tableId) {
        Schema schema =
                Schema.newBuilder()
                        .column(new PhysicalColumn("id", DataTypes.INT().notNull(), null))
                        .column(new PhysicalColumn("name", DataTypes.STRING(), null))
                        .primaryKey("id")
                        .build();
        BinaryRecordDataGenerator generator =
                new BinaryRecordDataGenerator(
                        RowType.of(DataTypes.INT(), DataTypes.STRING(), DataTypes.BOOLEAN()));
        return Arrays.asList(
                new CreateTableEvent(tableId, schema),
                new AddColumnEvent(
                        tableId,
                        Collections.singletonList(
                                new AddColumnEvent.ColumnWithPosition(
                                        new PhysicalColumn("extra", DataTypes.BOOLEAN(), null)))),
                DataChangeEvent.insertEvent(
                        tableId,
                        generator.generate(
                                new Object[] {3, BinaryStringData.fromString("value3"), true})));
    }

    public static List<Event> primaryKeyUpdateEvents(TableId tableId) {
        Schema schema = baseSchema();
        BinaryRecordDataGenerator generator = generator();
        return Arrays.asList(
                new CreateTableEvent(tableId, schema),
                DataChangeEvent.insertEvent(
                        tableId,
                        generator.generate(
                                new Object[] {
                                    1,
                                    1.0,
                                    BinaryStringData.fromString("value1"),
                                    true,
                                    DecimalData.fromBigDecimal(new BigDecimal("10.00"), 10, 2),
                                    TimestampData.fromMillis(1633024800000L)
                                })),
                DataChangeEvent.updateEvent(
                        tableId,
                        generator.generate(
                                new Object[] {
                                    1,
                                    1.0,
                                    BinaryStringData.fromString("value1"),
                                    true,
                                    DecimalData.fromBigDecimal(new BigDecimal("10.00"), 10, 2),
                                    TimestampData.fromMillis(1633024800000L)
                                }),
                        generator.generate(
                                new Object[] {
                                    10,
                                    1.5,
                                    BinaryStringData.fromString("moved"),
                                    true,
                                    DecimalData.fromBigDecimal(new BigDecimal("10.00"), 10, 2),
                                    TimestampData.fromMillis(1633024800000L)
                                })));
    }

    public static List<Event> integerPkTypeChangeEvents(TableId tableId) {
        Schema intSchema =
                Schema.newBuilder()
                        .column(new PhysicalColumn("id", DataTypes.INT().notNull(), null))
                        .column(new PhysicalColumn("name", DataTypes.STRING(), null))
                        .primaryKey("id")
                        .build();
        BinaryRecordDataGenerator intGen =
                new BinaryRecordDataGenerator(RowType.of(DataTypes.INT(), DataTypes.STRING()));
        BinaryRecordDataGenerator longGen =
                new BinaryRecordDataGenerator(RowType.of(DataTypes.BIGINT(), DataTypes.STRING()));
        return Arrays.asList(
                new CreateTableEvent(tableId, intSchema),
                DataChangeEvent.insertEvent(
                        tableId,
                        intGen.generate(new Object[] {1, BinaryStringData.fromString("before")})),
                new org.apache.flink.cdc.common.event.AlterColumnTypeEvent(
                        tableId, Collections.singletonMap("id", DataTypes.BIGINT())),
                DataChangeEvent.updateEvent(
                        tableId,
                        longGen.generate(new Object[] {1L, BinaryStringData.fromString("before")}),
                        longGen.generate(
                                new Object[] {1L, BinaryStringData.fromString("after-alter")})));
    }

    public static Schema baseSchema() {
        return Schema.newBuilder()
                .column(new PhysicalColumn("id", DataTypes.INT().notNull(), null))
                .column(new PhysicalColumn("number", DataTypes.DOUBLE(), null))
                .column(new PhysicalColumn("name", DataTypes.STRING(), null))
                .column(new PhysicalColumn("flag", DataTypes.BOOLEAN(), null))
                .column(new PhysicalColumn("amount", DataTypes.DECIMAL(10, 2), null))
                .column(new PhysicalColumn("ts", DataTypes.TIMESTAMP(3), null))
                .primaryKey("id")
                .build();
    }

    private static BinaryRecordDataGenerator generator() {
        return new BinaryRecordDataGenerator(
                RowType.of(
                        DataTypes.INT(),
                        DataTypes.DOUBLE(),
                        DataTypes.STRING(),
                        DataTypes.BOOLEAN(),
                        DataTypes.DECIMAL(10, 2),
                        DataTypes.TIMESTAMP(3)));
    }
}
