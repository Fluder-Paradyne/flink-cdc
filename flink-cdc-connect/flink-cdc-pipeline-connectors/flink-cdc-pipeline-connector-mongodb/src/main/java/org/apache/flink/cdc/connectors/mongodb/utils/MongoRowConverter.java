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

import org.apache.flink.cdc.common.data.ArrayData;
import org.apache.flink.cdc.common.data.DateData;
import org.apache.flink.cdc.common.data.DecimalData;
import org.apache.flink.cdc.common.data.LocalZonedTimestampData;
import org.apache.flink.cdc.common.data.MapData;
import org.apache.flink.cdc.common.data.RecordData;
import org.apache.flink.cdc.common.data.TimeData;
import org.apache.flink.cdc.common.data.TimestampData;
import org.apache.flink.cdc.common.data.ZonedTimestampData;
import org.apache.flink.cdc.common.schema.Column;
import org.apache.flink.cdc.common.schema.Schema;
import org.apache.flink.cdc.common.types.ArrayType;
import org.apache.flink.cdc.common.types.DataField;
import org.apache.flink.cdc.common.types.DataType;
import org.apache.flink.cdc.common.types.DataTypeChecks;
import org.apache.flink.cdc.common.types.DecimalType;
import org.apache.flink.cdc.common.types.MapType;
import org.apache.flink.cdc.common.types.RowType;
import org.apache.flink.cdc.common.types.ZonedTimestampType;

import org.bson.BsonBinary;
import org.bson.Document;
import org.bson.types.Decimal128;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Date;
import java.util.List;
import java.util.Set;

/** Converts Flink CDC {@link RecordData} rows to BSON documents. */
public class MongoRowConverter {

    private MongoRowConverter() {}

    public static Document toDocument(RecordData record, Schema schema, ZoneId zoneId) {
        Set<String> primaryKeys = MongoIdExtractor.primaryKeySet(schema);
        Document document = new Document();
        List<Column> columns = schema.getColumns();
        for (int i = 0; i < columns.size(); i++) {
            Column column = columns.get(i);
            if (primaryKeys.contains(column.getName())) {
                continue;
            }
            try {
                document.append(
                        column.getName(), convertField(record, i, column.getType(), zoneId));
            } catch (RuntimeException e) {
                throw new IllegalArgumentException(
                        "Failed to convert column '"
                                + column.getName()
                                + "' (pos="
                                + i
                                + ", type="
                                + column.getType()
                                + ", recordArity="
                                + record.getArity()
                                + ")",
                        e);
            }
        }
        document.put("_id", MongoIdExtractor.extractId(record, schema, zoneId));
        return document;
    }

    public static Object convertField(RecordData data, int pos, DataType type, ZoneId zoneId) {
        if (data == null || data.isNullAt(pos)) {
            return null;
        }
        switch (type.getTypeRoot()) {
            case CHAR:
            case VARCHAR:
                return data.getString(pos).toString();
            case BOOLEAN:
                return data.getBoolean(pos);
            case BINARY:
            case VARBINARY:
                return new BsonBinary(data.getBinary(pos));
            case DECIMAL:
                DecimalType decimalType = (DecimalType) type;
                DecimalData decimal =
                        data.getDecimal(pos, decimalType.getPrecision(), decimalType.getScale());
                return toDecimal128(decimal.toBigDecimal());
            case TINYINT:
                return (int) data.getByte(pos);
            case SMALLINT:
                return (int) data.getShort(pos);
            case INTEGER:
                return data.getInt(pos);
            case BIGINT:
                return data.getLong(pos);
            case FLOAT:
                return (double) data.getFloat(pos);
            case DOUBLE:
                return data.getDouble(pos);
            case DATE:
                LocalDate localDate = data.getDate(pos).toLocalDate();
                return Date.from(localDate.atStartOfDay(ZoneOffset.UTC).toInstant());
            case TIME_WITHOUT_TIME_ZONE:
                return data.getTime(pos).toLocalTime().toString();
            case TIMESTAMP_WITHOUT_TIME_ZONE:
                TimestampData timestamp = data.getTimestamp(pos, DataTypeChecks.getPrecision(type));
                LocalDateTime localDateTime = timestamp.toLocalDateTime();
                return Date.from(localDateTime.atZone(zoneId).toInstant());
            case TIMESTAMP_WITH_LOCAL_TIME_ZONE:
                LocalZonedTimestampData ltz =
                        data.getLocalZonedTimestampData(pos, DataTypeChecks.getPrecision(type));
                return Date.from(Instant.ofEpochMilli(ltz.getEpochMillisecond()));
            case TIMESTAMP_WITH_TIME_ZONE:
                int zonedPrecision = ((ZonedTimestampType) type).getPrecision();
                ZonedTimestampData zoned = data.getZonedTimestamp(pos, zonedPrecision);
                return Date.from(zoned.toInstant());
            case ARRAY:
                return convertArrayField(data, pos, (ArrayType) type, zoneId);
            case MAP:
                return convertMap(data.getMap(pos), (MapType) type, zoneId);
            case ROW:
                return convertRow(
                        data.getRow(pos, ((RowType) type).getFieldCount()), (RowType) type, zoneId);
            case VARIANT:
                return data.getVariant(pos).toString();
            default:
                throw new UnsupportedOperationException(
                        "Unsupported type for MongoDB sink: " + type);
        }
    }

    private static Object convertArrayField(
            RecordData data, int pos, ArrayType arrayType, ZoneId zoneId) {
        try {
            return convertArray(data.getArray(pos), arrayType.getElementType(), zoneId);
        } catch (RuntimeException arrayReadFailed) {
            return convertSetStringFallback(data, pos, arrayType, arrayReadFailed);
        }
    }

    private static Object convertSetStringFallback(
            RecordData data, int pos, ArrayType arrayType, RuntimeException arrayReadFailed) {
        switch (arrayType.getElementType().getTypeRoot()) {
            case CHAR:
            case VARCHAR:
                break;
            default:
                throw arrayReadFailed;
        }
        try {
            String raw = data.getString(pos).toString();
            if (raw == null || raw.isEmpty()) {
                return new ArrayList<Object>();
            }
            List<Object> values = new ArrayList<>();
            for (String part : raw.split(",")) {
                values.add(part);
            }
            return values;
        } catch (RuntimeException ignored) {
            throw arrayReadFailed;
        }
    }

    static Object toDecimal128(BigDecimal value) {
        try {
            return new Decimal128(value);
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException(
                    "DECIMAL value is outside the BSON Decimal128 range: " + value, e);
        }
    }

    private static List<Object> convertArray(ArrayData array, DataType elementType, ZoneId zoneId) {
        List<Object> values = new ArrayList<>(array.size());
        for (int i = 0; i < array.size(); i++) {
            values.add(convertArrayElement(array, i, elementType, zoneId));
        }
        return values;
    }

    private static Object convertArrayElement(
            ArrayData array, int pos, DataType type, ZoneId zoneId) {
        if (array.isNullAt(pos)) {
            return null;
        }
        switch (type.getTypeRoot()) {
            case CHAR:
            case VARCHAR:
                return array.getString(pos).toString();
            case BOOLEAN:
                return array.getBoolean(pos);
            case BINARY:
            case VARBINARY:
                return new BsonBinary(array.getBinary(pos));
            case DECIMAL:
                DecimalType decimalType = (DecimalType) type;
                return toDecimal128(
                        array.getDecimal(pos, decimalType.getPrecision(), decimalType.getScale())
                                .toBigDecimal());
            case TINYINT:
                return (int) array.getByte(pos);
            case SMALLINT:
                return (int) array.getShort(pos);
            case INTEGER:
                return array.getInt(pos);
            case BIGINT:
                return array.getLong(pos);
            case FLOAT:
                return (double) array.getFloat(pos);
            case DOUBLE:
                return array.getDouble(pos);
            case DATE:
                return Date.from(
                        DateData.fromEpochDay(array.getInt(pos))
                                .toLocalDate()
                                .atStartOfDay(ZoneOffset.UTC)
                                .toInstant());
            case TIME_WITHOUT_TIME_ZONE:
                return TimeData.fromMillisOfDay(array.getInt(pos)).toLocalTime().toString();
            case TIMESTAMP_WITHOUT_TIME_ZONE:
                return Date.from(
                        array.getTimestamp(pos, DataTypeChecks.getPrecision(type))
                                .toLocalDateTime()
                                .atZone(zoneId)
                                .toInstant());
            case TIMESTAMP_WITH_LOCAL_TIME_ZONE:
                return Date.from(
                        Instant.ofEpochMilli(
                                array.getLocalZonedTimestamp(pos, DataTypeChecks.getPrecision(type))
                                        .getEpochMillisecond()));
            case TIMESTAMP_WITH_TIME_ZONE:
                return Date.from(
                        array.getZonedTimestamp(pos, DataTypeChecks.getPrecision(type))
                                .toInstant());
            case ARRAY:
                return convertArray(
                        array.getArray(pos), ((ArrayType) type).getElementType(), zoneId);
            case MAP:
                return convertMap(array.getMap(pos), (MapType) type, zoneId);
            case ROW:
                return convertRow(
                        array.getRecord(pos, ((RowType) type).getFieldCount()),
                        (RowType) type,
                        zoneId);
            default:
                throw new UnsupportedOperationException(
                        "Unsupported array element type for MongoDB sink: " + type);
        }
    }

    private static Object convertMap(MapData map, MapType mapType, ZoneId zoneId) {
        ArrayData keys = map.keyArray();
        ArrayData values = map.valueArray();
        boolean stringKeys = isStringType(mapType.getKeyType());
        if (stringKeys) {
            Document document = new Document();
            for (int i = 0; i < map.size(); i++) {
                Object key = convertArrayElement(keys, i, mapType.getKeyType(), zoneId);
                Object value = convertArrayElement(values, i, mapType.getValueType(), zoneId);
                document.append(String.valueOf(key), value);
            }
            return document;
        }
        List<Document> entries = new ArrayList<>(map.size());
        for (int i = 0; i < map.size(); i++) {
            Document entry = new Document();
            entry.append("key", convertArrayElement(keys, i, mapType.getKeyType(), zoneId));
            entry.append("value", convertArrayElement(values, i, mapType.getValueType(), zoneId));
            entries.add(entry);
        }
        return entries;
    }

    private static Document convertRow(RecordData row, RowType rowType, ZoneId zoneId) {
        Document document = new Document();
        List<DataField> fields = rowType.getFields();
        for (int i = 0; i < fields.size(); i++) {
            DataField field = fields.get(i);
            document.append(field.getName(), convertField(row, i, field.getType(), zoneId));
        }
        return document;
    }

    private static boolean isStringType(DataType type) {
        switch (type.getTypeRoot()) {
            case CHAR:
            case VARCHAR:
                return true;
            default:
                return false;
        }
    }
}
