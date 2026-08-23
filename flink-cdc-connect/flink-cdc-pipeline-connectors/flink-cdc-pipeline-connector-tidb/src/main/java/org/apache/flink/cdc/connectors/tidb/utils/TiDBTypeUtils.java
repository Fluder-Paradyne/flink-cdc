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

import org.apache.flink.cdc.common.annotation.VisibleForTesting;
import org.apache.flink.cdc.common.types.DataType;
import org.apache.flink.cdc.common.types.DataTypes;
import org.apache.flink.cdc.common.types.DecimalType;

import org.tikv.common.meta.TiColumnInfo;
import org.tikv.common.types.MySQLType;

/** Converts TiDB / TiKV column types to Flink CDC {@link DataType}s. */
public class TiDBTypeUtils {

    private TiDBTypeUtils() {}

    public static DataType toDataType(TiColumnInfo column) {
        org.tikv.common.types.DataType tiType = column.getType();
        DataType dataType =
                fromMySQLType(
                        tiType.getType(),
                        tiType.isUnsigned(),
                        tiType.isBinary(),
                        tiType.getLength(),
                        tiType.getDecimal());
        return tiType.isNotNull() ? dataType.notNull() : dataType;
    }

    @VisibleForTesting
    static DataType fromMySQLType(
            MySQLType type, boolean unsigned, boolean binary, long length, int decimal) {
        int displayLength = saturateToInt(length);
        int scale = Math.max(decimal, 0);
        switch (type) {
            case TypeTiny:
                if (!unsigned && displayLength == 1) {
                    return DataTypes.BOOLEAN();
                }
                return unsigned ? DataTypes.SMALLINT() : DataTypes.TINYINT();
            case TypeShort:
                return unsigned ? DataTypes.INT() : DataTypes.SMALLINT();
            case TypeInt24:
                return DataTypes.INT();
            case TypeLong:
                return unsigned ? DataTypes.BIGINT() : DataTypes.INT();
            case TypeLonglong:
                return unsigned ? DataTypes.DECIMAL(20, 0) : DataTypes.BIGINT();
            case TypeFloat:
                return DataTypes.FLOAT();
            case TypeDouble:
                return DataTypes.DOUBLE();
            case TypeNewDecimal:
            case TypeDecimal:
                return toDecimalType(displayLength, scale);
            case TypeYear:
                return DataTypes.INT();
            case TypeDate:
            case TypeNewDate:
                return DataTypes.DATE();
            case TypeDuration:
                return DataTypes.TIME(cappedTemporalScale(scale));
            case TypeDatetime:
                return DataTypes.TIMESTAMP(cappedTemporalScale(scale));
            case TypeTimestamp:
                return DataTypes.TIMESTAMP_LTZ(cappedTemporalScale(scale));
            case TypeBit:
                return displayLength <= 1
                        ? DataTypes.BOOLEAN()
                        : DataTypes.BINARY(Math.max(1, (displayLength + 7) / 8));
            case TypeJSON:
            case TypeEnum:
            case TypeSet:
            case TypeGeometry:
                return DataTypes.STRING();
            case TypeVarchar:
            case TypeVarString:
                return binary ? toVarBinary(displayLength) : toVarChar(displayLength);
            case TypeString:
                return binary ? toBinary(displayLength) : toChar(displayLength);
            case TypeTinyBlob:
            case TypeBlob:
            case TypeMediumBlob:
            case TypeLongBlob:
                return binary ? DataTypes.BYTES() : DataTypes.STRING();
            case TypeNull:
                return DataTypes.STRING();
            default:
                throw new UnsupportedOperationException("Unsupported TiDB type: " + type);
        }
    }

    private static DataType toDecimalType(int precision, int scale) {
        int normalizedPrecision =
                precision <= 0 ? 10 : Math.min(precision, DecimalType.MAX_PRECISION);
        int normalizedScale = Math.min(scale, normalizedPrecision);
        return DataTypes.DECIMAL(normalizedPrecision, normalizedScale);
    }

    private static DataType toVarChar(int length) {
        if (length <= 0 || length >= Integer.MAX_VALUE) {
            return DataTypes.STRING();
        }
        return DataTypes.VARCHAR(length);
    }

    private static DataType toChar(int length) {
        if (length <= 0 || length >= Integer.MAX_VALUE) {
            return DataTypes.STRING();
        }
        return DataTypes.CHAR(length);
    }

    private static DataType toVarBinary(int length) {
        if (length <= 0 || length >= Integer.MAX_VALUE) {
            return DataTypes.BYTES();
        }
        return DataTypes.VARBINARY(length);
    }

    private static DataType toBinary(int length) {
        if (length <= 0 || length >= Integer.MAX_VALUE) {
            return DataTypes.BYTES();
        }
        return DataTypes.BINARY(length);
    }

    private static int cappedTemporalScale(int scale) {
        return Math.min(scale, 6);
    }

    private static int saturateToInt(long value) {
        if (value > Integer.MAX_VALUE) {
            return Integer.MAX_VALUE;
        }
        if (value < Integer.MIN_VALUE) {
            return Integer.MIN_VALUE;
        }
        return (int) value;
    }
}
