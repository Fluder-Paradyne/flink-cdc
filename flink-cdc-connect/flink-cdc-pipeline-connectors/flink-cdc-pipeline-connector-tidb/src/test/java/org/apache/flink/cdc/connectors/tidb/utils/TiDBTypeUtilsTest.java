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

import org.apache.flink.cdc.common.types.DataTypes;

import org.junit.jupiter.api.Test;
import org.tikv.common.types.MySQLType;

import static org.assertj.core.api.Assertions.assertThat;

/** Tests for {@link TiDBTypeUtils}. */
class TiDBTypeUtilsTest {

    @Test
    void testIntegerTypes() {
        assertThat(TiDBTypeUtils.fromMySQLType(MySQLType.TypeTiny, false, false, 4, 0))
                .isEqualTo(DataTypes.TINYINT());
        assertThat(TiDBTypeUtils.fromMySQLType(MySQLType.TypeTiny, false, false, 1, 0))
                .isEqualTo(DataTypes.BOOLEAN());
        assertThat(TiDBTypeUtils.fromMySQLType(MySQLType.TypeTiny, true, false, 4, 0))
                .isEqualTo(DataTypes.SMALLINT());
        assertThat(TiDBTypeUtils.fromMySQLType(MySQLType.TypeShort, false, false, 6, 0))
                .isEqualTo(DataTypes.SMALLINT());
        assertThat(TiDBTypeUtils.fromMySQLType(MySQLType.TypeShort, true, false, 5, 0))
                .isEqualTo(DataTypes.INT());
        assertThat(TiDBTypeUtils.fromMySQLType(MySQLType.TypeLong, false, false, 11, 0))
                .isEqualTo(DataTypes.INT());
        assertThat(TiDBTypeUtils.fromMySQLType(MySQLType.TypeLong, true, false, 10, 0))
                .isEqualTo(DataTypes.BIGINT());
        assertThat(TiDBTypeUtils.fromMySQLType(MySQLType.TypeLonglong, false, false, 20, 0))
                .isEqualTo(DataTypes.BIGINT());
        assertThat(TiDBTypeUtils.fromMySQLType(MySQLType.TypeLonglong, true, false, 20, 0))
                .isEqualTo(DataTypes.DECIMAL(20, 0));
    }

    @Test
    void testDecimalAndTemporalTypes() {
        assertThat(TiDBTypeUtils.fromMySQLType(MySQLType.TypeNewDecimal, false, false, 20, 10))
                .isEqualTo(DataTypes.DECIMAL(20, 10));
        assertThat(TiDBTypeUtils.fromMySQLType(MySQLType.TypeNewDecimal, false, false, 0, 0))
                .isEqualTo(DataTypes.DECIMAL(10, 0));
        assertThat(TiDBTypeUtils.fromMySQLType(MySQLType.TypeDate, false, false, -1, 0))
                .isEqualTo(DataTypes.DATE());
        assertThat(TiDBTypeUtils.fromMySQLType(MySQLType.TypeDatetime, false, false, -1, 3))
                .isEqualTo(DataTypes.TIMESTAMP(3));
        assertThat(TiDBTypeUtils.fromMySQLType(MySQLType.TypeTimestamp, false, false, -1, 6))
                .isEqualTo(DataTypes.TIMESTAMP_LTZ(6));
        assertThat(TiDBTypeUtils.fromMySQLType(MySQLType.TypeDuration, false, false, -1, 0))
                .isEqualTo(DataTypes.TIME(0));
    }

    @Test
    void testStringAndBinaryTypes() {
        assertThat(TiDBTypeUtils.fromMySQLType(MySQLType.TypeVarchar, false, false, 255, 0))
                .isEqualTo(DataTypes.VARCHAR(255));
        assertThat(TiDBTypeUtils.fromMySQLType(MySQLType.TypeJSON, false, false, 1024, 0))
                .isEqualTo(DataTypes.STRING());
        assertThat(TiDBTypeUtils.fromMySQLType(MySQLType.TypeBlob, false, true, 65535, 0))
                .isEqualTo(DataTypes.BYTES());
        assertThat(TiDBTypeUtils.fromMySQLType(MySQLType.TypeBlob, false, false, 65535, 0))
                .isEqualTo(DataTypes.STRING());
        assertThat(TiDBTypeUtils.fromMySQLType(MySQLType.TypeBit, false, false, 1, 0))
                .isEqualTo(DataTypes.BOOLEAN());
        assertThat(TiDBTypeUtils.fromMySQLType(MySQLType.TypeBit, false, false, 16, 0))
                .isEqualTo(DataTypes.BINARY(2));
    }
}
