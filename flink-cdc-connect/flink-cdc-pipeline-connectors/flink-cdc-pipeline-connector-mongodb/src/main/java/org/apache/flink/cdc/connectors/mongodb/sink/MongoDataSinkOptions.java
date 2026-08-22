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

import org.apache.flink.cdc.common.configuration.ConfigOption;
import org.apache.flink.cdc.common.configuration.ConfigOptions;

/** Options for the MongoDB pipeline sink. */
public class MongoDataSinkOptions {

    public static final ConfigOption<String> URI =
            ConfigOptions.key("uri")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "MongoDB connection URI (mongodb:// or mongodb+srv://). "
                                    + "Either uri or hosts must be provided.");

    public static final ConfigOption<String> HOSTS =
            ConfigOptions.key("hosts")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "Comma-separated MongoDB hosts in host:port form. "
                                    + "Either uri or hosts must be provided.");

    public static final ConfigOption<String> USERNAME =
            ConfigOptions.key("username")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("The username used to authenticate with MongoDB.");

    public static final ConfigOption<String> PASSWORD =
            ConfigOptions.key("password")
                    .stringType()
                    .noDefaultValue()
                    .withDescription("The password used to authenticate with MongoDB.");

    public static final ConfigOption<String> DATABASE =
            ConfigOptions.key("database")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "Override the MongoDB database for every table. "
                                    + "When unset, the source schema name is used as the database.");

    public static final ConfigOption<String> CONNECTION_OPTIONS =
            ConfigOptions.key("connection.options")
                    .stringType()
                    .noDefaultValue()
                    .withDescription(
                            "Extra MongoDB connection string options, e.g. "
                                    + "'authSource=admin&ssl=true'. Applied when hosts is used, "
                                    + "or appended to uri when it has no query string.");

    public static final ConfigOption<Integer> MAX_BATCH_SIZE =
            ConfigOptions.key("batch.size.max")
                    .intType()
                    .defaultValue(500)
                    .withDescription(
                            "Maximum number of write models to buffer before flushing a bulk write.");

    public static final ConfigOption<Long> MAX_TIME_IN_BUFFER_MS =
            ConfigOptions.key("buffer.time.max.ms")
                    .longType()
                    .defaultValue(5000L)
                    .withDescription(
                            "Maximum time in milliseconds to wait before flushing an incomplete batch.");

    public static final ConfigOption<Integer> MAX_RETRIES =
            ConfigOptions.key("max-retries")
                    .intType()
                    .defaultValue(3)
                    .withDescription("Maximum retry attempts for a failed bulk write.");

    public static final ConfigOption<String> WRITE_CONCERN =
            ConfigOptions.key("write.concern")
                    .stringType()
                    .defaultValue("majority")
                    .withDescription(
                            "MongoDB write concern. Common values: acknowledged, w1, w2, w3, majority.");

    public static final ConfigOption<Integer> CONNECTION_POOL_MAX_SIZE =
            ConfigOptions.key("connection.pool.max.size")
                    .intType()
                    .defaultValue(20)
                    .withDescription("Maximum size of the MongoDB connection pool per writer.");

    private MongoDataSinkOptions() {}
}
