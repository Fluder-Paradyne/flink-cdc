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

import org.apache.flink.cdc.common.annotation.Internal;
import org.apache.flink.cdc.common.configuration.ConfigOption;
import org.apache.flink.cdc.common.configuration.Configuration;
import org.apache.flink.cdc.common.factories.DataSinkFactory;
import org.apache.flink.cdc.common.factories.FactoryHelper;
import org.apache.flink.cdc.common.pipeline.PipelineOptions;
import org.apache.flink.cdc.common.sink.DataSink;
import org.apache.flink.cdc.connectors.mongodb.utils.MongoUtils;
import org.apache.flink.table.api.ValidationException;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.ZoneId;
import java.util.HashSet;
import java.util.Objects;
import java.util.Set;

/** A {@link DataSinkFactory} to create {@link MongoDataSink}. */
@Internal
public class MongoDataSinkFactory implements DataSinkFactory {

    private static final Logger LOG = LoggerFactory.getLogger(MongoDataSinkFactory.class);

    public static final String IDENTIFIER = "mongodb";

    @Override
    public DataSink createDataSink(Context context) {
        FactoryHelper.createFactoryHelper(this, context).validate();
        Configuration config = context.getFactoryConfiguration();
        validateConnectionOptions(config);

        String uri = config.get(MongoDataSinkOptions.URI);
        String hosts = config.get(MongoDataSinkOptions.HOSTS);
        String username = config.get(MongoDataSinkOptions.USERNAME);
        String password = config.get(MongoDataSinkOptions.PASSWORD);
        String connectionOptions = config.get(MongoDataSinkOptions.CONNECTION_OPTIONS);
        String connectionString =
                MongoUtils.buildConnectionString(uri, hosts, username, password, connectionOptions);

        MongoSinkSettings settings =
                new MongoSinkSettings(
                        connectionString,
                        username,
                        password,
                        config.get(MongoDataSinkOptions.DATABASE),
                        config.get(MongoDataSinkOptions.MAX_BATCH_SIZE),
                        config.get(MongoDataSinkOptions.MAX_TIME_IN_BUFFER_MS),
                        config.get(MongoDataSinkOptions.MAX_RETRIES),
                        config.get(MongoDataSinkOptions.WRITE_CONCERN),
                        config.get(MongoDataSinkOptions.CONNECTION_POOL_MAX_SIZE));

        LOG.info(
                "Creating MongoDB sink (hosts/uri configured, database={}, batch.size.max={}, write.concern={})",
                settings.getDefaultDatabase(),
                settings.getMaxBatchSize(),
                settings.getWriteConcern());
        return new MongoDataSink(settings, determineZoneId(context));
    }

    @Override
    public String identifier() {
        return IDENTIFIER;
    }

    @Override
    public Set<ConfigOption<?>> requiredOptions() {
        return new HashSet<>();
    }

    @Override
    public Set<ConfigOption<?>> optionalOptions() {
        Set<ConfigOption<?>> options = new HashSet<>();
        options.add(MongoDataSinkOptions.URI);
        options.add(MongoDataSinkOptions.HOSTS);
        options.add(MongoDataSinkOptions.USERNAME);
        options.add(MongoDataSinkOptions.PASSWORD);
        options.add(MongoDataSinkOptions.DATABASE);
        options.add(MongoDataSinkOptions.CONNECTION_OPTIONS);
        options.add(MongoDataSinkOptions.MAX_BATCH_SIZE);
        options.add(MongoDataSinkOptions.MAX_TIME_IN_BUFFER_MS);
        options.add(MongoDataSinkOptions.MAX_RETRIES);
        options.add(MongoDataSinkOptions.WRITE_CONCERN);
        options.add(MongoDataSinkOptions.CONNECTION_POOL_MAX_SIZE);
        return options;
    }

    private void validateConnectionOptions(Configuration config) {
        boolean hasUri =
                config.contains(MongoDataSinkOptions.URI)
                        && isPresent(config.get(MongoDataSinkOptions.URI));
        boolean hasHosts =
                config.contains(MongoDataSinkOptions.HOSTS)
                        && isPresent(config.get(MongoDataSinkOptions.HOSTS));
        if (!hasUri && !hasHosts) {
            throw new ValidationException(
                    "MongoDB sink requires either 'uri' or 'hosts' to be set.");
        }
        if (config.get(MongoDataSinkOptions.MAX_BATCH_SIZE) <= 0) {
            throw new ValidationException("MongoDB sink option 'batch.size.max' must be > 0.");
        }
        if (config.get(MongoDataSinkOptions.MAX_TIME_IN_BUFFER_MS) <= 0) {
            throw new ValidationException("MongoDB sink option 'buffer.time.max.ms' must be > 0.");
        }
        if (config.get(MongoDataSinkOptions.MAX_RETRIES) < 0) {
            throw new ValidationException("MongoDB sink option 'max-retries' must be >= 0.");
        }
    }

    private ZoneId determineZoneId(Context context) {
        String configuredZone =
                context.getPipelineConfiguration().get(PipelineOptions.PIPELINE_LOCAL_TIME_ZONE);
        String defaultZone = PipelineOptions.PIPELINE_LOCAL_TIME_ZONE.defaultValue();
        return Objects.equals(configuredZone, defaultZone)
                ? ZoneId.systemDefault()
                : ZoneId.of(configuredZone);
    }

    private static boolean isPresent(String value) {
        return value != null && !value.isEmpty();
    }
}
