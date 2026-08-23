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

import org.apache.flink.api.common.state.CheckpointListener;
import org.apache.flink.api.common.state.ListState;
import org.apache.flink.api.common.state.ListStateDescriptor;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.java.typeutils.ResultTypeQueryable;
import org.apache.flink.cdc.common.annotation.VisibleForTesting;
import org.apache.flink.cdc.common.event.CreateTableEvent;
import org.apache.flink.cdc.common.event.Event;
import org.apache.flink.cdc.common.event.TableId;
import org.apache.flink.cdc.common.event.TruncateTableEvent;
import org.apache.flink.cdc.common.schema.Schema;
import org.apache.flink.cdc.connectors.tidb.metrics.TiDBSourceMetrics;
import org.apache.flink.cdc.connectors.tidb.table.StartupMode;
import org.apache.flink.cdc.connectors.tidb.table.utils.TableKeyRangeUtils;
import org.apache.flink.cdc.connectors.tidb.utils.TiDBSchemaUtils;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.metrics.MetricGroup;
import org.apache.flink.runtime.state.FunctionInitializationContext;
import org.apache.flink.runtime.state.FunctionSnapshotContext;
import org.apache.flink.streaming.api.checkpoint.CheckpointedFunction;
import org.apache.flink.streaming.api.functions.source.RichParallelSourceFunction;
import org.apache.flink.streaming.api.functions.source.SourceFunction;
import org.apache.flink.util.Collector;
import org.apache.flink.util.Preconditions;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.tikv.cdc.CDCClient;
import org.tikv.common.TiConfiguration;
import org.tikv.common.TiSession;
import org.tikv.common.key.RowKey;
import org.tikv.common.meta.TiTableInfo;
import org.tikv.common.meta.TiTimestamp;
import org.tikv.kvproto.Cdcpb;
import org.tikv.kvproto.Coprocessor;
import org.tikv.kvproto.Kvrpcpb;
import org.tikv.shade.com.google.protobuf.ByteString;
import org.tikv.txn.KVClient;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.TreeMap;

/**
 * Pipeline source that captures one or more TiDB tables: snapshot (optional) then TiKV CDC, with
 * one key-range split per subtask per table.
 */
public class TiDBPipelineSourceFunction extends RichParallelSourceFunction<Event>
        implements CheckpointListener, CheckpointedFunction, ResultTypeQueryable<Event> {

    private static final long serialVersionUID = 3L;
    private static final Logger LOG = LoggerFactory.getLogger(TiDBPipelineSourceFunction.class);
    private static final long SNAPSHOT_VERSION_EPOCH = -1L;
    private static final long STREAMING_VERSION_START_EPOCH = 0L;
    private static final String OFFSET_STATE_NAME = "tidb-pipeline-resolved-ts";
    private static final long CATALOG_CHECK_INTERVAL_MS = 1000L;

    private final TiConfiguration tiConf;
    private final StartupMode startupMode;
    private final List<TableCaptureSpec> tableSpecs;

    private transient TiSession session;
    private transient List<TableCapture> captures;
    private transient SourceFunction.SourceContext<Event> sourceContext;
    private transient OutputCollector outputCollector;
    private transient volatile boolean running = true;
    private transient TiDBSourceMetrics sourceMetrics;
    private transient ListState<String> offsetState;
    private transient Map<String, RestoredOffset> restoredOffsets;
    private transient long lastCatalogCheckMs;

    public TiDBPipelineSourceFunction(
            TiConfiguration tiConf, StartupMode startupMode, List<TableCaptureSpec> tableSpecs) {
        Preconditions.checkArgument(
                tableSpecs != null && !tableSpecs.isEmpty(), "At least one table is required.");
        this.tiConf = tiConf;
        this.startupMode = startupMode;
        this.tableSpecs = new ArrayList<>(tableSpecs);
    }

    @Override
    public void initializeState(FunctionInitializationContext context) throws Exception {
        offsetState =
                context.getOperatorStateStore()
                        .getListState(new ListStateDescriptor<>(OFFSET_STATE_NAME, String.class));
        restoredOffsets = new HashMap<>();
        if (context.isRestored()) {
            for (String entry : offsetState.get()) {
                RestoredOffset offset = parseOffset(entry);
                if (offset != null) {
                    restoredOffsets.put(offset.tableKey, offset);
                }
            }
            LOG.info("Restored TiDB offsets: {}", restoredOffsets);
        }
    }

    @Override
    public void open(Configuration parameters) throws Exception {
        super.open(parameters);
        session = TiSession.create(tiConf);
        int parallelism = getRuntimeContext().getTaskInfo().getNumberOfParallelSubtasks();
        int subtask = getRuntimeContext().getTaskInfo().getIndexOfThisSubtask();
        captures = new ArrayList<>(tableSpecs.size());
        for (TableCaptureSpec spec : tableSpecs) {
            captures.add(openTable(spec, parallelism, subtask));
        }
        outputCollector = new OutputCollector();
        MetricGroup metricGroup = getRuntimeContext().getMetricGroup();
        sourceMetrics = new TiDBSourceMetrics(metricGroup);
        sourceMetrics.registerMetrics();
    }

    private TableCapture openTable(TableCaptureSpec spec, int parallelism, int subtask) {
        String database = spec.tableId.getSchemaName();
        String tableName = spec.tableId.getTableName();
        TiTableInfo tableInfo = session.getCatalog().getTable(database, tableName);
        if (tableInfo == null) {
            throw new IllegalStateException(
                    String.format("Table %s.%s does not exist.", database, tableName));
        }
        Coprocessor.KeyRange keyRange =
                TableKeyRangeUtils.getTableKeyRange(tableInfo.getId(), parallelism, subtask);
        TableCapture capture = new TableCapture(spec, keyRange, tableInfo.getId());
        capture.cdcClient = new CDCClient(session, keyRange);
        String offsetKey = spec.tableId.toString();
        RestoredOffset restored = restoredOffsets == null ? null : restoredOffsets.get(offsetKey);
        if (restored != null
                && restored.physicalTableId != null
                && restored.physicalTableId != tableInfo.getId()) {
            LOG.info(
                    "Physical table id for {} changed while down ({} -> {}), will wipe and resnapshot",
                    spec.tableId,
                    restored.physicalTableId,
                    tableInfo.getId());
            capture.pendingWipe = true;
            capture.resolvedTs = SNAPSHOT_VERSION_EPOCH;
        } else if (restored != null) {
            capture.resolvedTs = restored.resolvedTs;
        } else if (startupMode == StartupMode.INITIAL) {
            capture.resolvedTs = SNAPSHOT_VERSION_EPOCH;
        } else {
            capture.resolvedTs = STREAMING_VERSION_START_EPOCH;
        }
        return capture;
    }

    @Override
    public void run(SourceContext<Event> ctx) throws Exception {
        sourceContext = ctx;
        outputCollector.context = ctx;
        Object checkpointLock = ctx.getCheckpointLock();

        synchronized (checkpointLock) {
            for (TableCapture capture : captures) {
                ctx.collect(new CreateTableEvent(capture.spec.tableId, capture.spec.schema));
            }
            for (TableCapture capture : captures) {
                if (capture.pendingWipe) {
                    ctx.collect(new TruncateTableEvent(capture.spec.tableId));
                    capture.pendingWipe = false;
                }
                if (capture.resolvedTs == SNAPSHOT_VERSION_EPOCH) {
                    readSnapshot(capture);
                } else if (capture.resolvedTs <= STREAMING_VERSION_START_EPOCH) {
                    capture.resolvedTs = session.getTimestamp().getVersion();
                    LOG.info(
                            "Skip snapshot for {}, start at {}",
                            capture.spec.tableId,
                            capture.resolvedTs);
                }
            }
        }

        running = true;
        for (TableCapture capture : captures) {
            LOG.info("Start CDC for {} at resolvedTs {}", capture.spec.tableId, capture.resolvedTs);
            capture.cdcClient.start(capture.resolvedTs);
        }
        pollChangeEvents();
    }

    private void readSnapshot(TableCapture capture) throws Exception {
        LOG.info("Read snapshot for {}", capture.spec.tableId);
        try (KVClient scanClient = session.createKVClient()) {
            long startTs = session.getTimestamp().getVersion();
            ByteString start = capture.keyRange.getStart();
            while (true) {
                List<Kvrpcpb.KvPair> segment =
                        scanClient.scan(start, capture.keyRange.getEnd(), startTs);
                if (segment.isEmpty()) {
                    capture.resolvedTs = startTs;
                    break;
                }
                for (Kvrpcpb.KvPair pair : segment) {
                    if (TableKeyRangeUtils.isRecordKey(pair.getKey().toByteArray())) {
                        capture.spec.snapshotDeserializer.deserialize(pair, outputCollector);
                        reportMetrics(0L, startTs);
                    }
                }
                start =
                        RowKey.toRawKey(segment.get(segment.size() - 1).getKey())
                                .next()
                                .toByteString();
            }
        }
    }

    private void pollChangeEvents() throws Exception {
        while (running) {
            refreshCatalogAndRebind();
            boolean sawEvent = false;
            for (TableCapture capture : captures) {
                if (capture.cdcClient == null) {
                    continue;
                }
                try {
                    for (int i = 0; i < 256; i++) {
                        Cdcpb.Event.Row row = capture.cdcClient.get();
                        if (row == null) {
                            break;
                        }
                        capture.handleRow(row);
                        sawEvent = true;
                    }
                    long maxResolved = capture.cdcClient.getMaxResolvedTs();
                    if (maxResolved > 0) {
                        capture.resolvedTs = maxResolved;
                    }
                    flushRows(capture, capture.resolvedTs);
                } catch (Exception e) {
                    LOG.warn(
                            "CDC poll failed for {}, will refresh catalog: {}",
                            capture.spec.tableId,
                            e.toString());
                    lastCatalogCheckMs = 0L;
                }
            }
            if (!sawEvent && running) {
                Thread.sleep(10L);
            }
        }
    }

    private void refreshCatalogAndRebind() throws Exception {
        long now = System.currentTimeMillis();
        if (now - lastCatalogCheckMs < CATALOG_CHECK_INTERVAL_MS) {
            return;
        }
        lastCatalogCheckMs = now;
        int parallelism = getRuntimeContext().getTaskInfo().getNumberOfParallelSubtasks();
        int subtask = getRuntimeContext().getTaskInfo().getIndexOfThisSubtask();
        for (TableCapture capture : captures) {
            String database = capture.spec.tableId.getSchemaName();
            String tableName = capture.spec.tableId.getTableName();
            TiTableInfo latest;
            try {
                latest = session.getCatalog().getTable(database, tableName);
            } catch (Exception e) {
                LOG.warn(
                        "Failed to refresh catalog for {}: {}", capture.spec.tableId, e.toString());
                continue;
            }
            if (latest == null) {
                LOG.warn(
                        "Table {} is gone from catalog; keeping old capture until it returns",
                        capture.spec.tableId);
                continue;
            }
            if (latest.getId() != capture.physicalTableId) {
                rebindAfterTableIdChange(capture, latest, parallelism, subtask);
            }
        }
    }

    private void rebindAfterTableIdChange(
            TableCapture capture, TiTableInfo latest, int parallelism, int subtask)
            throws Exception {
        Object lock = sourceContext.getCheckpointLock();
        synchronized (lock) {
            if (latest.getId() == capture.physicalTableId) {
                return;
            }
            long oldId = capture.physicalTableId;
            LOG.info(
                    "Physical table id for {} changed ({} -> {}), emitting truncate and rebinding CDC",
                    capture.spec.tableId,
                    oldId,
                    latest.getId());
            try {
                if (capture.cdcClient != null) {
                    capture.cdcClient.close();
                }
            } catch (Exception e) {
                LOG.warn("Failed to close CDC client for old table id {}", oldId, e);
            }
            capture.prewrites.clear();
            capture.commits.clear();

            Schema newSchema = TiDBSchemaUtils.toSchema(latest);
            TableId tableId = capture.spec.tableId;
            capture.spec =
                    new TableCaptureSpec(
                            tableId,
                            newSchema,
                            new TiDBPipelineSnapshotEventDeserializer(tiConf, tableId, newSchema),
                            new TiDBPipelineChangeEventDeserializer(tiConf, tableId, newSchema));
            capture.physicalTableId = latest.getId();
            capture.keyRange =
                    TableKeyRangeUtils.getTableKeyRange(latest.getId(), parallelism, subtask);
            capture.cdcClient = new CDCClient(session, capture.keyRange);

            sourceContext.collect(new TruncateTableEvent(tableId));
            sourceContext.collect(new CreateTableEvent(tableId, newSchema));
            readSnapshot(capture);
            capture.cdcClient.start(capture.resolvedTs);
        }
    }

    private void flushRows(TableCapture capture, long timestamp) throws Exception {
        if (sourceContext == null) {
            return;
        }
        synchronized (sourceContext.getCheckpointLock()) {
            while (!capture.commits.isEmpty()
                    && capture.commits.firstKey().timestamp <= timestamp) {
                Cdcpb.Event.Row commitRow = capture.commits.pollFirstEntry().getValue();
                Cdcpb.Event.Row prewriteRow =
                        capture.prewrites.remove(RowKeyWithTs.ofStart(commitRow));
                if (prewriteRow == null) {
                    LOG.warn(
                            "Skip CDC commit without prewrite for table {}: {}",
                            capture.spec.tableId,
                            commitRow);
                    continue;
                }
                capture.spec.changeDeserializer.deserialize(prewriteRow, outputCollector);
                reportMetrics(prewriteRow.getStartTs(), prewriteRow.getCommitTs());
            }
        }
    }

    @Override
    public void snapshotState(FunctionSnapshotContext context) throws Exception {
        if (captures != null) {
            for (TableCapture capture : captures) {
                flushRows(capture, capture.resolvedTs);
            }
        }
        offsetState.clear();
        if (captures != null) {
            for (TableCapture capture : captures) {
                offsetState.add(
                        formatOffset(
                                capture.spec.tableId, capture.physicalTableId, capture.resolvedTs));
            }
        }
        LOG.info(
                "Checkpoint {} stored {} table offsets",
                context.getCheckpointId(),
                captures == null ? 0 : captures.size());
    }

    @Override
    public void notifyCheckpointComplete(long checkpointId) {
        // offsets are stored in snapshotState
    }

    @Override
    public void cancel() {
        running = false;
        if (captures != null) {
            for (TableCapture capture : captures) {
                try {
                    if (capture.cdcClient != null) {
                        capture.cdcClient.close();
                    }
                } catch (Exception e) {
                    LOG.error("Unable to close CDC client for {}", capture.spec.tableId, e);
                }
            }
        }
        if (session != null) {
            try {
                session.close();
            } catch (Exception e) {
                LOG.error("Unable to close TiSession", e);
            }
        }
    }

    @Override
    public void close() throws Exception {
        cancel();
        super.close();
    }

    @Override
    public TypeInformation<Event> getProducedType() {
        return TypeInformation.of(Event.class);
    }

    private void reportMetrics(long messageTs, long fetchTs) {
        if (sourceMetrics == null) {
            return;
        }
        long now = System.currentTimeMillis();
        sourceMetrics.recordProcessTime(now);
        long messageTimestamp = TiTimestamp.extractPhysical(messageTs);
        long fetchTimestamp = TiTimestamp.extractPhysical(fetchTs);
        if (messageTimestamp > 0L) {
            if (fetchTimestamp >= messageTimestamp) {
                sourceMetrics.recordFetchDelay(fetchTimestamp - messageTimestamp);
            }
            sourceMetrics.recordEmitDelay(now - messageTimestamp);
        }
    }

    @VisibleForTesting
    static String formatOffset(TableId tableId, long physicalTableId, long resolvedTs) {
        return tableId.toString() + "\t" + physicalTableId + "\t" + resolvedTs;
    }

    @VisibleForTesting
    static RestoredOffset parseOffset(String entry) {
        if (entry == null || entry.isEmpty()) {
            return null;
        }
        String[] parts = entry.split("\t", -1);
        if (parts.length == 3) {
            return new RestoredOffset(parts[0], Long.parseLong(parts[1]), Long.parseLong(parts[2]));
        }
        if (parts.length == 2) {
            return new RestoredOffset(parts[0], null, Long.parseLong(parts[1]));
        }
        return null;
    }

    static final class RestoredOffset {
        final String tableKey;
        final Long physicalTableId;
        final long resolvedTs;

        RestoredOffset(String tableKey, Long physicalTableId, long resolvedTs) {
            this.tableKey = tableKey;
            this.physicalTableId = physicalTableId;
            this.resolvedTs = resolvedTs;
        }

        @Override
        public String toString() {
            return tableKey + "@" + physicalTableId + "=" + resolvedTs;
        }
    }

    /** Serializable capture target. */
    public static final class TableCaptureSpec implements java.io.Serializable {
        private static final long serialVersionUID = 1L;
        private final TableId tableId;
        private final Schema schema;
        private final TiDBPipelineSnapshotEventDeserializer snapshotDeserializer;
        private final TiDBPipelineChangeEventDeserializer changeDeserializer;

        public TableCaptureSpec(
                TableId tableId,
                Schema schema,
                TiDBPipelineSnapshotEventDeserializer snapshotDeserializer,
                TiDBPipelineChangeEventDeserializer changeDeserializer) {
            this.tableId = tableId;
            this.schema = schema;
            this.snapshotDeserializer = snapshotDeserializer;
            this.changeDeserializer = changeDeserializer;
        }
    }

    private static final class TableCapture {
        private TableCaptureSpec spec;
        private Coprocessor.KeyRange keyRange;
        private long physicalTableId;
        private CDCClient cdcClient;
        private long resolvedTs = SNAPSHOT_VERSION_EPOCH;
        private boolean pendingWipe;
        private final TreeMap<RowKeyWithTs, Cdcpb.Event.Row> prewrites = new TreeMap<>();
        private final TreeMap<RowKeyWithTs, Cdcpb.Event.Row> commits = new TreeMap<>();

        private TableCapture(
                TableCaptureSpec spec, Coprocessor.KeyRange keyRange, long physicalTableId) {
            this.spec = spec;
            this.keyRange = keyRange;
            this.physicalTableId = physicalTableId;
        }

        private void handleRow(Cdcpb.Event.Row row) {
            if (!TableKeyRangeUtils.isRecordKey(row.getKey().toByteArray())) {
                return;
            }
            switch (row.getType()) {
                case COMMITTED:
                    prewrites.put(RowKeyWithTs.ofStart(row), row);
                    commits.put(RowKeyWithTs.ofCommit(row), row);
                    break;
                case COMMIT:
                    commits.put(RowKeyWithTs.ofCommit(row), row);
                    break;
                case PREWRITE:
                    prewrites.put(RowKeyWithTs.ofStart(row), row);
                    break;
                case ROLLBACK:
                    prewrites.remove(RowKeyWithTs.ofStart(row));
                    break;
                default:
                    LOG.warn("Unsupported row type {} for {}", row.getType(), spec.tableId);
            }
        }
    }

    private static final class OutputCollector implements Collector<Event> {
        private SourceFunction.SourceContext<Event> context;

        @Override
        public void collect(Event record) {
            context.collect(record);
        }

        @Override
        public void close() {
            // nothing
        }
    }

    private static final class RowKeyWithTs implements Comparable<RowKeyWithTs> {
        private final long timestamp;
        private final RowKey rowKey;

        private RowKeyWithTs(long timestamp, RowKey rowKey) {
            this.timestamp = timestamp;
            this.rowKey = rowKey;
        }

        @Override
        public int compareTo(RowKeyWithTs that) {
            int res = Long.compare(this.timestamp, that.timestamp);
            if (res == 0) {
                res = Long.compare(this.rowKey.getTableId(), that.rowKey.getTableId());
            }
            if (res == 0) {
                res = Long.compare(this.rowKey.getHandle(), that.rowKey.getHandle());
            }
            return res;
        }

        @Override
        public int hashCode() {
            return Objects.hash(timestamp, rowKey.getTableId(), rowKey.getHandle());
        }

        @Override
        public boolean equals(Object other) {
            if (!(other instanceof RowKeyWithTs)) {
                return false;
            }
            RowKeyWithTs that = (RowKeyWithTs) other;
            return timestamp == that.timestamp && rowKey.equals(that.rowKey);
        }

        static RowKeyWithTs ofStart(Cdcpb.Event.Row row) {
            return new RowKeyWithTs(row.getStartTs(), RowKey.decode(row.getKey().toByteArray()));
        }

        static RowKeyWithTs ofCommit(Cdcpb.Event.Row row) {
            return new RowKeyWithTs(row.getCommitTs(), RowKey.decode(row.getKey().toByteArray()));
        }
    }
}
