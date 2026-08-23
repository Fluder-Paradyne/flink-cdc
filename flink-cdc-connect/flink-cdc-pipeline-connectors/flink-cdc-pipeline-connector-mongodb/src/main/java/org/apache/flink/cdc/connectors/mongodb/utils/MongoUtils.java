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
        return MongoClients.create(
                MongoClientSettings.builder()
                        .applyConnectionString(connectionString)
                        .writeConcern(WriteConcern.valueOf(settings.getWriteConcern()))
                        .applyToConnectionPoolSettings(
                                pool -> pool.maxSize(settings.getMaxConnectionPoolSize()))
                        .build());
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
            return appendOptions(injectUserInfo(uri, username, password), connectionOptions);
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

    static String injectUserInfo(String uri, String username, String password) {
        if (username == null || username.isEmpty()) {
            return uri;
        }
        int schemeEnd = uri.indexOf("://");
        if (schemeEnd < 0) {
            throw new IllegalArgumentException("Invalid MongoDB URI: " + uri);
        }
        int authorityStart = schemeEnd + 3;
        int authorityEnd = uri.length();
        int slash = uri.indexOf('/', authorityStart);
        int question = uri.indexOf('?', authorityStart);
        if (slash >= 0) {
            authorityEnd = Math.min(authorityEnd, slash);
        }
        if (question >= 0) {
            authorityEnd = Math.min(authorityEnd, question);
        }
        // Avoid ConnectionString parsing here: a URI with authMechanism=PLAIN and no
        // userinfo throws before we can inject credentials.
        if (uri.substring(authorityStart, authorityEnd).contains("@")) {
            return uri;
        }
        String userInfo = encode(username);
        if (password != null) {
            userInfo = userInfo + ':' + encode(password);
        }
        return uri.substring(0, authorityStart) + userInfo + '@' + uri.substring(authorityStart);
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

    private static String encode(String value) {
        try {
            return URLEncoder.encode(value, StandardCharsets.UTF_8.name()).replace("+", "%20");
        } catch (UnsupportedEncodingException e) {
            throw new IllegalStateException("UTF-8 is not supported", e);
        }
    }
}
