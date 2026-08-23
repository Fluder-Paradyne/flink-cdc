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

import org.apache.flink.cdc.common.data.RecordData;
import org.apache.flink.cdc.common.event.TableId;
import org.apache.flink.cdc.common.schema.Column;
import org.apache.flink.cdc.common.schema.Schema;

import org.bson.Document;

import java.time.ZoneId;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

/** Extracts a MongoDB {@code _id} value from a record's primary key. */
public class MongoIdExtractor {

    private MongoIdExtractor() {}

    public static void validatePrimaryKey(TableId tableId, Schema schema) {
        if (schema.primaryKeys() == null || schema.primaryKeys().isEmpty()) {
            throw new IllegalArgumentException(
                    "MongoDB sink requires a primary key to form document _id, but table "
                            + tableId
                            + " has none.");
        }
        for (String pk : schema.primaryKeys()) {
            if (schema.getColumnNames().indexOf(pk) < 0) {
                throw new IllegalArgumentException(
                        "Primary key column '" + pk + "' is not present in schema of " + tableId);
            }
        }
        for (String columnName : schema.getColumnNames()) {
            if ("_id".equals(columnName) && !schema.primaryKeys().contains(columnName)) {
                throw new IllegalArgumentException(
                        "MongoDB sink uses _id as the document key. Table "
                                + tableId
                                + " has a non-primary-key column named '_id'.");
            }
        }
    }

    public static Object extractId(RecordData record, Schema schema, ZoneId zoneId) {
        List<String> primaryKeys = schema.primaryKeys();
        if (primaryKeys.size() == 1) {
            Object value = convertPrimaryKey(record, schema, primaryKeys.get(0), zoneId);
            if (value == null) {
                throw new IllegalArgumentException(
                        "Primary key column '" + primaryKeys.get(0) + "' is null.");
            }
            return canonicalizeId(value);
        }
        Document composite = new Document();
        for (String pk : primaryKeys) {
            Object value = convertPrimaryKey(record, schema, pk, zoneId);
            if (value == null) {
                throw new IllegalArgumentException("Primary key column '" + pk + "' is null.");
            }
            composite.append(pk, canonicalizeId(value));
        }
        return composite;
    }

    /**
     * Integer PKs are stored as BSON Int64 so INT→BIGINT (and similar) schema changes keep the same
     * {@code _id}.
     */
    static Object canonicalizeId(Object value) {
        if (value instanceof Byte || value instanceof Short || value instanceof Integer) {
            return ((Number) value).longValue();
        }
        return value;
    }

    public static Set<String> primaryKeySet(Schema schema) {
        return new HashSet<>(schema.primaryKeys());
    }

    private static Object convertPrimaryKey(
            RecordData record, Schema schema, String columnName, ZoneId zoneId) {
        int index = schema.getColumnNames().indexOf(columnName);
        Column column = schema.getColumns().get(index);
        return MongoRowConverter.convertField(record, index, column.getType(), zoneId);
    }
}
