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

import org.apache.flink.cdc.common.event.TableId;
import org.apache.flink.cdc.connectors.mongodb.sink.MongoSinkSettings;

import com.mongodb.ConnectionString;
import com.mongodb.MongoClientSettings;
import com.mongodb.MongoCredential;
import com.mongodb.WriteConcern;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;

import java.io.UnsupportedEncodingException;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;

/** Helpers for MongoDB connection and namespace mapping. */
public class MongoUtils {

    private MongoUtils() {}

    public static MongoClient createClient(MongoSinkSettings settings) {
        ConnectionString connectionString = new ConnectionString(settings.getConnectionString());
        MongoClientSettings.Builder builder =
                MongoClientSettings.builder()
                        .applyConnectionString(connectionString)
                        .writeConcern(WriteConcern.valueOf(settings.getWriteConcern()))
                        .applyToConnectionPoolSettings(
                                pool -> pool.maxSize(settings.getMaxConnectionPoolSize()));
        if (shouldAttachCredential(connectionString, settings)) {
            String authSource = resolveAuthSource(settings.getConnectionString());
            builder.credential(
                    MongoCredential.createCredential(
                            settings.getUsername(),
                            authSource,
                            settings.getPassword().toCharArray()));
        }
        return MongoClients.create(builder.build());
    }

    /**
     * Overlay a discrete username/password only when the URI does not already carry credentials.
     * Otherwise {@link MongoCredential#createCredential} would replace the URI auth mechanism.
     */
    static boolean shouldAttachCredential(
            ConnectionString connectionString, MongoSinkSettings settings) {
        if (settings.getUsername() == null || settings.getPassword() == null) {
            return false;
        }
        return connectionString.getCredential() == null;
    }

    /**
     * Maps a source {@link TableId} to MongoDB database + collection.
     *
     * <p>The source schema name becomes the database (overridable via {@code database}), and the
     * table name becomes the collection.
     */
    public static MongoNamespace resolveNamespace(TableId tableId, MongoSinkSettings settings) {
        String database = settings.getDefaultDatabase();
        if (database == null || database.isEmpty()) {
            database = tableId.getSchemaName();
        }
        if (database == null || database.isEmpty()) {
            throw new IllegalArgumentException(
                    "Cannot resolve MongoDB database for table "
                            + tableId
                            + ". Set sink option 'database' or provide a schema name on the table id.");
        }
        String collection = tableId.getTableName();
        if (collection == null || collection.isEmpty()) {
            throw new IllegalArgumentException(
                    "Cannot resolve MongoDB collection for table " + tableId);
        }
        return new MongoNamespace(database, collection);
    }

    public static String buildConnectionString(
            String uri, String hosts, String username, String password, String connectionOptions) {
        if (uri != null && !uri.isEmpty()) {
            return appendOptions(uri, connectionOptions);
        }
        if (hosts == null || hosts.isEmpty()) {
            throw new IllegalArgumentException("Either 'uri' or 'hosts' must be provided.");
        }
        StringBuilder builder = new StringBuilder("mongodb://");
        if (username != null && !username.isEmpty()) {
            builder.append(encode(username));
            if (password != null) {
                builder.append(':').append(encode(password));
            }
            builder.append('@');
        }
        builder.append(hosts);
        builder.append('/');
        if (connectionOptions != null && !connectionOptions.isEmpty()) {
            builder.append('?').append(stripLeadingQuestion(connectionOptions));
        }
        return builder.toString();
    }

    private static String appendOptions(String uri, String connectionOptions) {
        if (connectionOptions == null || connectionOptions.isEmpty()) {
            return uri;
        }
        String options = stripLeadingQuestion(connectionOptions);
        if (uri.contains("?")) {
            return uri.endsWith("&") || uri.endsWith("?") ? uri + options : uri + "&" + options;
        }
        return uri + "?" + options;
    }

    private static String stripLeadingQuestion(String options) {
        return options.startsWith("?") ? options.substring(1) : options;
    }

    private static String resolveAuthSource(String connectionString) {
        ConnectionString parsed = new ConnectionString(connectionString);
        if (parsed.getCredential() != null && parsed.getCredential().getSource() != null) {
            return parsed.getCredential().getSource();
        }
        return "admin";
    }

    private static String encode(String value) {
        try {
            return URLEncoder.encode(value, StandardCharsets.UTF_8.name());
        } catch (UnsupportedEncodingException e) {
            throw new IllegalStateException("UTF-8 is not supported", e);
        }
    }
}
