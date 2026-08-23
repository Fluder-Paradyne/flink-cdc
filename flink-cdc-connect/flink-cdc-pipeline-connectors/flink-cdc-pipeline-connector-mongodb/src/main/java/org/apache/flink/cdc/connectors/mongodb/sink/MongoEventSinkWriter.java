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

import org.apache.flink.api.connector.sink2.SinkWriter;
import org.apache.flink.cdc.common.event.CreateTableEvent;
import org.apache.flink.cdc.common.event.DataChangeEvent;
import org.apache.flink.cdc.common.event.DropColumnEvent;
import org.apache.flink.cdc.common.event.DropTableEvent;
import org.apache.flink.cdc.common.event.Event;
import org.apache.flink.cdc.common.event.OperationType;
import org.apache.flink.cdc.common.event.RenameColumnEvent;
import org.apache.flink.cdc.common.event.SchemaChangeEvent;
import org.apache.flink.cdc.common.event.TableId;
import org.apache.flink.cdc.common.schema.Column;
import org.apache.flink.cdc.common.schema.Schema;
import org.apache.flink.cdc.common.utils.SchemaUtils;
import org.apache.flink.cdc.connectors.mongodb.utils.MongoIdExtractor;
import org.apache.flink.cdc.connectors.mongodb.utils.MongoNamespace;
import org.apache.flink.cdc.connectors.mongodb.utils.MongoRowConverter;
import org.apache.flink.cdc.connectors.mongodb.utils.MongoUtils;

import com.mongodb.MongoException;
import com.mongodb.MongoSocketException;
import com.mongodb.MongoTimeoutException;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.model.BulkWriteOptions;
import com.mongodb.client.model.DeleteOneModel;
import com.mongodb.client.model.Filters;
import com.mongodb.client.model.ReplaceOneModel;
import com.mongodb.client.model.ReplaceOptions;
import com.mongodb.client.model.WriteModel;
import org.bson.Document;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.ZoneId;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/** Buffers CDC events and flushes them as MongoDB bulk writes. */
public class MongoEventSinkWriter implements SinkWriter<Event> {

    private static final Logger LOG = LoggerFactory.getLogger(MongoEventSinkWriter.class);

    private static final String RETRYABLE_WRITE_LABEL = "RetryableWriteError";

    private final MongoSinkSettings settings;
    private final ZoneId zoneId;
    private final MongoClient client;
    private final Object bufferLock = new Object();
    private final ScheduledExecutorService flushScheduler;
    private final Map<TableId, Schema> schemaMaps = new HashMap<>();
    private final Map<MongoNamespace, List<WriteModel<Document>>> buffer = new LinkedHashMap<>();
    private int buffered = 0;
    private long lastFlushTimeMs = System.currentTimeMillis();
    private volatile boolean closed;

    public MongoEventSinkWriter(MongoSinkSettings settings, ZoneId zoneId) {
        this.settings = settings;
        this.zoneId = zoneId;
        this.client = MongoUtils.createClient(settings);
        this.flushScheduler =
                Executors.newSingleThreadScheduledExecutor(
                        runnable -> {
                            Thread thread = new Thread(runnable, "mongo-sink-flush");
                            thread.setDaemon(true);
                            return thread;
                        });
        long intervalMs = Math.max(settings.getMaxTimeInBufferMs(), 1L);
        this.flushScheduler.scheduleWithFixedDelay(
                this::flushIfDue, intervalMs, intervalMs, TimeUnit.MILLISECONDS);
    }

    @Override
    public void write(Event event, Context context) {
        if (event instanceof SchemaChangeEvent) {
            applySchemaChange((SchemaChangeEvent) event);
            return;
        }
        if (event instanceof DataChangeEvent) {
            synchronized (bufferLock) {
                addWriteModel((DataChangeEvent) event);
                maybeFlush();
            }
        }
    }

    @Override
    public void flush(boolean endOfInput) {
        synchronized (bufferLock) {
            flushBuffer();
        }
    }

    @Override
    public void close() {
        closed = true;
        flushScheduler.shutdownNow();
        try {
            synchronized (bufferLock) {
                flushBuffer();
            }
        } finally {
            client.close();
        }
    }

    private void applySchemaChange(SchemaChangeEvent event) {
        TableId tableId = event.tableId();
        if (event instanceof CreateTableEvent) {
            Schema schema = ((CreateTableEvent) event).getSchema();
            MongoIdExtractor.validatePrimaryKey(tableId, schema);
            schemaMaps.put(tableId, schema);
            return;
        }
        if (event instanceof DropTableEvent) {
            schemaMaps.remove(tableId);
            return;
        }
        Schema current = schemaMaps.get(tableId);
        if (current == null) {
            throw new IllegalStateException("Schema of " + tableId + " does not exist.");
        }
        Schema updated = applyLocalSchemaChange(current, event);
        MongoIdExtractor.validatePrimaryKey(tableId, updated);
        schemaMaps.put(tableId, updated);
    }

    static Schema applyLocalSchemaChange(Schema current, SchemaChangeEvent event) {
        if (event instanceof DropColumnEvent) {
            List<String> dropped = ((DropColumnEvent) event).getDroppedColumnNames();
            for (String pk : current.primaryKeys()) {
                if (dropped.contains(pk)) {
                    throw new IllegalArgumentException(
                            "Cannot drop primary key column '"
                                    + pk
                                    + "' of table "
                                    + event.tableId()
                                    + " because the MongoDB sink uses it as document _id.");
                }
            }
        }
        Schema updated = SchemaUtils.applySchemaChangeEvent(current, event);
        if (event instanceof RenameColumnEvent) {
            Map<String, String> mapping = ((RenameColumnEvent) event).getNameMapping();
            List<String> remapped = new ArrayList<>();
            for (String pk : current.primaryKeys()) {
                remapped.add(mapping.getOrDefault(pk, pk));
            }
            return rebuildWithPrimaryKeys(updated, remapped);
        }
        return updated;
    }

    private static Schema rebuildWithPrimaryKeys(Schema schema, List<String> primaryKeys) {
        Schema.Builder builder = Schema.newBuilder();
        for (Column column : schema.getColumns()) {
            builder.column(column);
        }
        builder.primaryKey(primaryKeys);
        if (schema.comment() != null) {
            builder.comment(schema.comment());
        }
        builder.options(schema.options());
        return builder.build();
    }

    private void addWriteModel(DataChangeEvent event) {
        Schema schema = schemaMaps.get(event.tableId());
        if (schema == null) {
            throw new IllegalStateException(
                    "Received data change for " + event.tableId() + " before CreateTableEvent.");
        }
        MongoIdExtractor.validatePrimaryKey(event.tableId(), schema);
        MongoNamespace namespace = MongoUtils.resolveNamespace(event.tableId(), settings);
        if (event.op() == OperationType.DELETE) {
            Object id = MongoIdExtractor.extractId(event.before(), schema, zoneId);
            enqueue(namespace, new DeleteOneModel<>(Filters.eq("_id", id)));
            return;
        }
        Object newId = MongoIdExtractor.extractId(event.after(), schema, zoneId);
        if (event.before() != null
                && (event.op() == OperationType.UPDATE || event.op() == OperationType.REPLACE)) {
            Object oldId = MongoIdExtractor.extractId(event.before(), schema, zoneId);
            if (!Objects.equals(oldId, newId)) {
                enqueue(namespace, new DeleteOneModel<>(Filters.eq("_id", oldId)));
            }
        }
        Document document = MongoRowConverter.toDocument(event.after(), schema, zoneId);
        enqueue(
                namespace,
                new ReplaceOneModel<>(
                        Filters.eq("_id", newId), document, new ReplaceOptions().upsert(true)));
    }

    private void enqueue(MongoNamespace namespace, WriteModel<Document> model) {
        buffer.computeIfAbsent(namespace, key -> new ArrayList<>()).add(model);
        buffered++;
    }

    private void flushIfDue() {
        synchronized (bufferLock) {
            if (closed || buffered == 0) {
                return;
            }
            if (System.currentTimeMillis() - lastFlushTimeMs >= settings.getMaxTimeInBufferMs()) {
                flushBuffer();
            }
        }
    }

    private void maybeFlush() {
        long now = System.currentTimeMillis();
        if (buffered >= settings.getMaxBatchSize()
                || now - lastFlushTimeMs >= settings.getMaxTimeInBufferMs()) {
            flushBuffer();
        }
    }

    private void flushBuffer() {
        if (buffered == 0) {
            lastFlushTimeMs = System.currentTimeMillis();
            return;
        }
        for (Map.Entry<MongoNamespace, List<WriteModel<Document>>> entry : buffer.entrySet()) {
            bulkWrite(entry.getKey(), entry.getValue());
        }
        buffer.clear();
        buffered = 0;
        lastFlushTimeMs = System.currentTimeMillis();
    }

    private void bulkWrite(MongoNamespace namespace, List<WriteModel<Document>> models) {
        MongoCollection<Document> collection =
                client.getDatabase(namespace.getDatabase())
                        .getCollection(namespace.getCollection());
        BulkWriteOptions options = new BulkWriteOptions().ordered(true);
        int attempt = 0;
        while (true) {
            try {
                collection.bulkWrite(models, options);
                return;
            } catch (MongoException e) {
                if (!isRetryable(e) || attempt >= settings.getMaxRetries()) {
                    throw new RuntimeException(
                            "Failed to flush "
                                    + models.size()
                                    + " MongoDB writes to "
                                    + namespace
                                    + " after "
                                    + attempt
                                    + " retries.",
                            e);
                }
                attempt++;
                long backoffMs = Math.min(1000L * attempt, 10_000L);
                LOG.warn(
                        "MongoDB bulk write to {} failed (attempt {}/{}), retrying in {} ms.",
                        namespace,
                        attempt,
                        settings.getMaxRetries(),
                        backoffMs,
                        e);
                try {
                    Thread.sleep(backoffMs);
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    throw new RuntimeException(
                            "Interrupted while retrying MongoDB write", interrupted);
                }
            }
        }
    }

    static boolean isRetryable(MongoException exception) {
        if (exception instanceof MongoSocketException
                || exception instanceof MongoTimeoutException) {
            return true;
        }
        return exception.hasErrorLabel(RETRYABLE_WRITE_LABEL)
                || exception.hasErrorLabel(MongoException.TRANSIENT_TRANSACTION_ERROR_LABEL)
                || exception.hasErrorLabel(MongoException.UNKNOWN_TRANSACTION_COMMIT_RESULT_LABEL);
    }
}
