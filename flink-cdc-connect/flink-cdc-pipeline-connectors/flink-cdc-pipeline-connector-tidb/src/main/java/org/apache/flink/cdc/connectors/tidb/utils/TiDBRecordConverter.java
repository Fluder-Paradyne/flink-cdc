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

package org.apache.flink.cdc.connectors.tidb.utils;

import org.apache.flink.cdc.common.data.DateData;
import org.apache.flink.cdc.common.data.DecimalData;
import org.apache.flink.cdc.common.data.GenericRecordData;
import org.apache.flink.cdc.common.data.LocalZonedTimestampData;
import org.apache.flink.cdc.common.data.RecordData;
import org.apache.flink.cdc.common.data.TimeData;
import org.apache.flink.cdc.common.data.TimestampData;
import org.apache.flink.cdc.common.data.binary.BinaryStringData;
import org.apache.flink.cdc.common.schema.Schema;
import org.apache.flink.cdc.common.types.DataType;
import org.apache.flink.cdc.common.types.DecimalType;
import org.apache.flink.cdc.connectors.tidb.table.RowDataTiKVEventDeserializationSchemaBase;

import org.tikv.common.meta.TiColumnInfo;
import org.tikv.common.meta.TiTableInfo;

import java.io.Serializable;
import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.sql.Date;
import java.sql.Timestamp;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.util.List;

/** Converts TiKV decoded row values to pipeline {@link RecordData}. */
public class TiDBRecordConverter implements Serializable {

    private static final long serialVersionUID = 1L;

    private final Schema schema;

    public TiDBRecordConverter(Schema schema) {
        this.schema = schema;
    }

    public RecordData convert(Object[] tikvValues, TiTableInfo tableInfo) {
        List<org.apache.flink.cdc.common.schema.Column> columns = schema.getColumns();
        GenericRecordData record = new GenericRecordData(columns.size());
        for (int i = 0; i < columns.size(); i++) {
            org.apache.flink.cdc.common.schema.Column column = columns.get(i);
            TiColumnInfo columnInfo = tableInfo.getColumn(column.getName());
            if (columnInfo == null) {
                record.setField(i, null);
                continue;
            }
            Object raw = tikvValues[columnInfo.getOffset()];
            record.setField(i, convertField(raw, columnInfo, column.getType()));
        }
        return record;
    }

    private static Object convertField(Object raw, TiColumnInfo columnInfo, DataType pipelineType) {
        if (raw == null) {
            return null;
        }
        org.tikv.common.types.DataType tiType = columnInfo.getType();
        Object value = raw;
        if (tiType.isUnsigned()) {
            value =
                    RowDataTiKVEventDeserializationSchemaBase.dealUnsignedColumnValue(
                            tiType, value);
        }
        switch (pipelineType.getTypeRoot()) {
            case BOOLEAN:
                return toBoolean(value);
            case TINYINT:
                return Byte.parseByte(value.toString());
            case SMALLINT:
                return Short.parseShort(value.toString());
            case INTEGER:
                return toInt(value);
            case BIGINT:
                return toLong(value);
            case FLOAT:
                return toFloat(value);
            case DOUBLE:
                return toDouble(value);
            case CHAR:
            case VARCHAR:
                return toStringData(value);
            case BINARY:
            case VARBINARY:
                return toBytes(value);
            case DECIMAL:
                DecimalType decimalType = (DecimalType) pipelineType;
                return toDecimalData(value, decimalType.getPrecision(), decimalType.getScale());
            case DATE:
                return toDateData(value);
            case TIME_WITHOUT_TIME_ZONE:
                return toTimeData(value);
            case TIMESTAMP_WITHOUT_TIME_ZONE:
                return toTimestampData(value);
            case TIMESTAMP_WITH_LOCAL_TIME_ZONE:
                return toLocalZonedTimestampData(value);
            default:
                return toStringData(value);
        }
    }

    private static Boolean toBoolean(Object value) {
        if (value instanceof Boolean) {
            return (Boolean) value;
        }
        if (value instanceof Number) {
            return ((Number) value).longValue() != 0L;
        }
        return Boolean.parseBoolean(value.toString());
    }

    private static Integer toInt(Object value) {
        if (value instanceof Integer) {
            return (Integer) value;
        }
        if (value instanceof Number) {
            return ((Number) value).intValue();
        }
        return Integer.parseInt(value.toString());
    }

    private static Long toLong(Object value) {
        if (value instanceof Long) {
            return (Long) value;
        }
        if (value instanceof Number) {
            return ((Number) value).longValue();
        }
        return Long.parseLong(value.toString());
    }

    private static Float toFloat(Object value) {
        if (value instanceof Float) {
            return (Float) value;
        }
        if (value instanceof Number) {
            return ((Number) value).floatValue();
        }
        return Float.parseFloat(value.toString());
    }

    private static Double toDouble(Object value) {
        if (value instanceof Double) {
            return (Double) value;
        }
        if (value instanceof Number) {
            return ((Number) value).doubleValue();
        }
        return Double.parseDouble(value.toString());
    }

    private static BinaryStringData toStringData(Object value) {
        if (value instanceof byte[]) {
            return BinaryStringData.fromBytes((byte[]) value);
        }
        return BinaryStringData.fromString(value.toString());
    }

    private static byte[] toBytes(Object value) {
        if (value instanceof byte[]) {
            return (byte[]) value;
        }
        if (value instanceof ByteBuffer) {
            ByteBuffer buffer = (ByteBuffer) value;
            byte[] bytes = new byte[buffer.remaining()];
            buffer.get(bytes);
            return bytes;
        }
        if (value instanceof String) {
            return ((String) value).getBytes();
        }
        throw new UnsupportedOperationException(
                "Unsupported BYTES value type: " + value.getClass().getSimpleName());
    }

    private static DecimalData toDecimalData(Object value, int precision, int scale) {
        BigDecimal decimal;
        if (value instanceof BigDecimal) {
            decimal = (BigDecimal) value;
        } else if (value instanceof Number) {
            decimal = new BigDecimal(value.toString());
        } else {
            decimal = new BigDecimal(value.toString());
        }
        return DecimalData.fromBigDecimal(decimal, precision, scale);
    }

    private static DateData toDateData(Object value) {
        if (value instanceof Date) {
            return DateData.fromLocalDate(((Date) value).toLocalDate());
        }
        if (value instanceof LocalDate) {
            return DateData.fromLocalDate((LocalDate) value);
        }
        if (value instanceof Timestamp) {
            return DateData.fromLocalDate(((Timestamp) value).toLocalDateTime().toLocalDate());
        }
        if (value instanceof Number) {
            return DateData.fromEpochDay(((Number) value).intValue());
        }
        return DateData.fromIsoLocalDateString(value.toString());
    }

    private static TimeData toTimeData(Object value) {
        if (value instanceof Long) {
            return TimeData.fromMillisOfDay((int) ((Long) value / 1_000_000L));
        }
        if (value instanceof Integer) {
            return TimeData.fromMillisOfDay((Integer) value);
        }
        if (value instanceof LocalTime) {
            return TimeData.fromLocalTime((LocalTime) value);
        }
        if (value instanceof Timestamp) {
            return TimeData.fromLocalTime(((Timestamp) value).toLocalDateTime().toLocalTime());
        }
        return TimeData.fromIsoLocalTimeString(value.toString());
    }

    private static TimestampData toTimestampData(Object value) {
        if (value instanceof Timestamp) {
            return TimestampData.fromLocalDateTime(((Timestamp) value).toLocalDateTime());
        }
        if (value instanceof LocalDateTime) {
            return TimestampData.fromLocalDateTime((LocalDateTime) value);
        }
        throw new IllegalArgumentException(
                "Unable to convert to TimestampData from unexpected value '"
                        + value
                        + "' of type "
                        + value.getClass().getName());
    }

    private static LocalZonedTimestampData toLocalZonedTimestampData(Object value) {
        if (value instanceof Timestamp) {
            return LocalZonedTimestampData.fromInstant(((Timestamp) value).toInstant());
        }
        throw new IllegalArgumentException(
                "Unable to convert to LocalZonedTimestampData from unexpected value '"
                        + value
                        + "' of type "
                        + value.getClass().getName());
    }
}
