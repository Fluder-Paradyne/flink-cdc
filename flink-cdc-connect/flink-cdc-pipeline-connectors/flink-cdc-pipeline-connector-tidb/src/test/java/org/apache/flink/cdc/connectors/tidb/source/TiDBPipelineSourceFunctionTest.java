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

package org.apache.flink.cdc.connectors.tidb.source;

import org.apache.flink.cdc.common.event.TableId;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/** Tests for offset encoding used when a TiDB table id changes. */
class TiDBPipelineSourceFunctionTest {

    @Test
    void testOffsetRoundTrip() {
        TableId tableId = TableId.tableId("inventory", "products");
        String encoded = TiDBPipelineSourceFunction.formatOffset(tableId, 87L, 12345L);
        TiDBPipelineSourceFunction.RestoredOffset offset =
                TiDBPipelineSourceFunction.parseOffset(encoded);
        assertThat(offset).isNotNull();
        assertThat(offset.tableKey).isEqualTo("inventory.products");
        assertThat(offset.physicalTableId).isEqualTo(87L);
        assertThat(offset.resolvedTs).isEqualTo(12345L);
    }

    @Test
    void testLegacyOffsetWithoutPhysicalId() {
        TiDBPipelineSourceFunction.RestoredOffset offset =
                TiDBPipelineSourceFunction.parseOffset("inventory.products\t99");
        assertThat(offset.tableKey).isEqualTo("inventory.products");
        assertThat(offset.physicalTableId).isNull();
        assertThat(offset.resolvedTs).isEqualTo(99L);
    }
}
