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

import org.apache.flink.cdc.common.event.CreateTableEvent;
import org.apache.flink.cdc.common.event.DropTableEvent;
import org.apache.flink.cdc.common.event.SchemaChangeEvent;
import org.apache.flink.cdc.common.event.SchemaChangeEventType;
import org.apache.flink.cdc.common.event.TruncateTableEvent;
import org.apache.flink.cdc.common.event.visitor.SchemaChangeEventVisitor;
import org.apache.flink.cdc.common.exceptions.SchemaEvolveException;
import org.apache.flink.cdc.common.sink.MetadataApplier;
import org.apache.flink.cdc.connectors.mongodb.utils.MongoIdExtractor;
import org.apache.flink.cdc.connectors.mongodb.utils.MongoNamespace;
import org.apache.flink.cdc.connectors.mongodb.utils.MongoUtils;

import com.mongodb.MongoCommandException;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoDatabase;
import org.bson.Document;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Arrays;
import java.util.HashSet;
import java.util.Set;

/**
 * Applies collection-level schema changes to MongoDB.
 *
 * <p>Column-level events are accepted and ignored because MongoDB collections are schemaless.
 */
public class MongoMetadataApplier implements MetadataApplier {

    private static final long serialVersionUID = 1L;

    private static final Logger LOG = LoggerFactory.getLogger(MongoMetadataApplier.class);

    private static final int NAMESPACE_EXISTS = 48;

    private static final Set<SchemaChangeEventType> SUPPORTED_TYPES =
            new HashSet<>(
                    Arrays.asList(
                            SchemaChangeEventType.CREATE_TABLE,
                            SchemaChangeEventType.DROP_TABLE,
                            SchemaChangeEventType.TRUNCATE_TABLE,
                            SchemaChangeEventType.ADD_COLUMN,
                            SchemaChangeEventType.DROP_COLUMN,
                            SchemaChangeEventType.RENAME_COLUMN,
                            SchemaChangeEventType.ALTER_COLUMN_TYPE,
                            SchemaChangeEventType.ALTER_TABLE_COMMENT));

    private final MongoSinkSettings settings;
    private Set<SchemaChangeEventType> enabledSchemaEvolutionTypes;
    private transient MongoClient client;

    public MongoMetadataApplier(MongoSinkSettings settings) {
        this.settings = settings;
        this.enabledSchemaEvolutionTypes = new HashSet<>(SUPPORTED_TYPES);
    }

    @Override
    public void applySchemaChange(SchemaChangeEvent schemaChangeEvent)
            throws SchemaEvolveException {
        openClient();
        try {
            SchemaChangeEventVisitor.voidVisit(
                    schemaChangeEvent,
                    addColumnEvent -> {},
                    alterColumnTypeEvent -> {},
                    this::applyCreateTable,
                    dropColumnEvent -> {},
                    this::applyDropTable,
                    renameColumnEvent -> {},
                    this::applyTruncateTable,
                    alterTableCommentEvent -> {});
        } catch (RuntimeException e) {
            throw new SchemaEvolveException(
                    schemaChangeEvent, "Failed to apply schema change to MongoDB.", e);
        }
    }

    @Override
    public Set<SchemaChangeEventType> getSupportedSchemaEvolutionTypes() {
        return SUPPORTED_TYPES;
    }

    @Override
    public MetadataApplier setAcceptedSchemaEvolutionTypes(
            Set<SchemaChangeEventType> schemaEvolutionTypes) {
        this.enabledSchemaEvolutionTypes = schemaEvolutionTypes;
        return this;
    }

    @Override
    public boolean acceptsSchemaEvolutionType(SchemaChangeEventType schemaChangeEventType) {
        return enabledSchemaEvolutionTypes.contains(schemaChangeEventType);
    }

    @Override
    public void close() {
        if (client != null) {
            client.close();
            client = null;
        }
    }

    private void applyCreateTable(CreateTableEvent event) {
        MongoIdExtractor.validatePrimaryKey(event.tableId(), event.getSchema());
        MongoNamespace namespace = MongoUtils.resolveNamespace(event.tableId(), settings);
        MongoDatabase database = client.getDatabase(namespace.getDatabase());
        try {
            database.createCollection(namespace.getCollection());
            LOG.info("Created MongoDB collection {}", namespace);
        } catch (MongoCommandException e) {
            if (e.getErrorCode() == NAMESPACE_EXISTS) {
                LOG.info("MongoDB collection {} already exists", namespace);
                return;
            }
            throw e;
        }
    }

    private void applyDropTable(DropTableEvent event) {
        MongoNamespace namespace = MongoUtils.resolveNamespace(event.tableId(), settings);
        collection(namespace).drop();
        LOG.info("Dropped MongoDB collection {}", namespace);
    }

    private void applyTruncateTable(TruncateTableEvent event) {
        MongoNamespace namespace = MongoUtils.resolveNamespace(event.tableId(), settings);
        collection(namespace).deleteMany(new Document());
        LOG.info("Truncated MongoDB collection {}", namespace);
    }

    private MongoCollection<Document> collection(MongoNamespace namespace) {
        return client.getDatabase(namespace.getDatabase()).getCollection(namespace.getCollection());
    }

    private void openClient() {
        if (client == null) {
            client = MongoUtils.createClient(settings);
        }
    }
}
