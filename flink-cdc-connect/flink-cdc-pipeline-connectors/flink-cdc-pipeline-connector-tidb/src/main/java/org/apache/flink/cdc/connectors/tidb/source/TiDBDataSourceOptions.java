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

import org.apache.flink.cdc.common.annotation.PublicEvolving;
import org.apache.flink.cdc.common.configuration.ConfigOption;
import org.apache.flink.cdc.common.configuration.ConfigOptions;
import org.apache.flink.cdc.connectors.tidb.TDBSourceOptions;

/** Configurations for {@link TiDBDataSource}. */
@PublicEvolving
public class TiDBDataSourceOptions {

    private TiDBDataSourceOptions() {}

    public static final ConfigOption<String> PD_ADDRESSES =
            ConfigOptions.key(TDBSourceOptions.PD_ADDRESSES.key())
                    .stringType()
                    .noDefaultValue()
                    .withDescription("TiKV cluster's PD address, for example 127.0.0.1:2379.");

    public static final ConfigOption<String> TABLES =
            ConfigOptions.key("tables")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "TiDB tables to capture, in the form database.table. Regular expressions "
                                    + "are supported and multiple tables may be captured in one job, "
                                    + "for example inventory.\\.* or db.t1,db.t2. The dot (.) is treated "
                                    + "as a delimiter for database and table names. Escape a regex "
                                    + "dot with a backslash.");

    public static final ConfigOption<String> TABLES_EXCLUDE =
            ConfigOptions.key("tables.exclude")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "TiDB tables to exclude after applying 'tables'. Regular expressions "
                                    + "are supported. The usage is the same as the tables option.");

    public static final ConfigOption<String> SCAN_STARTUP_MODE =
            ConfigOptions.key(TDBSourceOptions.SCAN_STARTUP_MODE.key())
                    .stringType()
                    .defaultValue("initial")
                    .withDescription(
                            "Optional startup mode for TiDB CDC consumer, valid enumerations are "
                                    + "\"initial\" and \"latest-offset\".");

    public static final ConfigOption<String> HOST_MAPPING =
            ConfigOptions.key(TDBSourceOptions.HOST_MAPPING.key())
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "TiKV cluster's host-mapping used to configure public IP and intranet "
                                    + "IP mapping. When the TiKV cluster is running on the intranet, "
                                    + "you can map a set of intranet IPs to public IPs for an outside "
                                    + "Flink cluster to access. The format is "
                                    + "{Intranet IP1}:{Public IP1};{Intranet IP2}:{Public IP2}, "
                                    + "e.g. 192.168.0.2:8.8.8.8;192.168.0.3:9.9.9.9.");

    public static final ConfigOption<Long> TIKV_GRPC_TIMEOUT =
            ConfigOptions.key(TDBSourceOptions.TIKV_GRPC_TIMEOUT.key())
                    .longType()
                    .noDefaultValue()
                    .withDescription("TiKV GRPC timeout in ms.");

    public static final ConfigOption<Long> TIKV_GRPC_SCAN_TIMEOUT =
            ConfigOptions.key(TDBSourceOptions.TIKV_GRPC_SCAN_TIMEOUT.key())
                    .longType()
                    .noDefaultValue()
                    .withDescription("TiKV GRPC scan timeout in ms.");

    public static final ConfigOption<Integer> TIKV_BATCH_GET_CONCURRENCY =
            ConfigOptions.key(TDBSourceOptions.TIKV_BATCH_GET_CONCURRENCY.key())
                    .intType()
                    .noDefaultValue()
                    .withDescription("TiKV GRPC batch get concurrency.");

    public static final ConfigOption<Integer> TIKV_BATCH_SCAN_CONCURRENCY =
            ConfigOptions.key(TDBSourceOptions.TIKV_BATCH_SCAN_CONCURRENCY.key())
                    .intType()
                    .noDefaultValue()
                    .withDescription("TiKV GRPC batch scan concurrency.");
}
