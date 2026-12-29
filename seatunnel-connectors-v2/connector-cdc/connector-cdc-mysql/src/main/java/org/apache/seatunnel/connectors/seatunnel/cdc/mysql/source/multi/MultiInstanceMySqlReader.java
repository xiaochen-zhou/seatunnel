/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.seatunnel.connectors.seatunnel.cdc.mysql.source.multi;

import org.apache.seatunnel.api.source.Collector;
import org.apache.seatunnel.api.source.SourceEvent;
import org.apache.seatunnel.api.source.SourceReader;
import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.connectors.cdc.base.config.JdbcSourceConfig;
import org.apache.seatunnel.connectors.cdc.base.dialect.DataSourceDialect;
import org.apache.seatunnel.connectors.cdc.base.option.StartupMode;
import org.apache.seatunnel.connectors.cdc.base.source.event.SnapshotSplitWatermark;
import org.apache.seatunnel.connectors.cdc.base.source.offset.Offset;
import org.apache.seatunnel.connectors.cdc.base.source.split.IncrementalSplit;
import org.apache.seatunnel.connectors.cdc.base.source.split.SnapshotSplit;
import org.apache.seatunnel.connectors.cdc.base.source.split.SourceRecords;
import org.apache.seatunnel.connectors.cdc.base.source.split.state.IncrementalSplitState;
import org.apache.seatunnel.connectors.cdc.base.source.split.state.SnapshotSplitState;
import org.apache.seatunnel.connectors.cdc.debezium.DebeziumDeserializationSchema;
import org.apache.seatunnel.connectors.seatunnel.common.source.reader.RecordEmitter;
import org.apache.seatunnel.connectors.seatunnel.common.source.reader.RecordsWithSplitIds;
import org.apache.seatunnel.connectors.seatunnel.common.source.reader.SourceReaderBase;
import org.apache.seatunnel.connectors.seatunnel.common.source.reader.SourceReaderOptions;
import org.apache.seatunnel.connectors.seatunnel.common.source.reader.fetcher.SplitFetcherManager;

import io.debezium.relational.TableId;
import lombok.extern.slf4j.Slf4j;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Collectors;

import static org.apache.seatunnel.shade.com.google.common.base.Preconditions.checkState;

/**
 * Multi-instance MySQL CDC {@link SourceReader} that multiplexes snapshot and binlog streams from
 * multiple physical MySQL instances through a {@link PerInstanceFetcherManager} into a single
 * checkpoint-aligned reader subtask.
 */
@Slf4j
public class MultiInstanceMySqlReader<T>
        extends SourceReaderBase<
                SourceRecords, T, MultiInstanceSourceSplit, MultiInstanceSplitState> {

    private final Map<String, MultiInstanceSourceSplit> finishedUnackedSplits =
            new ConcurrentHashMap<>();
    private final Set<String> activeSnapshotSplitIds = ConcurrentHashMap.newKeySet();
    private final Map<String, Offset> snapshotChangeLogOffsets = new ConcurrentHashMap<>();

    private final Map<String, InstanceReaderRuntime<T>> instanceRuntimes;
    private final int subtaskId;
    private volatile boolean running = false;
    private final AtomicBoolean needSendSplitRequest = new AtomicBoolean(false);

    public MultiInstanceMySqlReader(
            Map<String, InstanceReaderRuntime<T>> instanceRuntimes,
            BlockingQueue<RecordsWithSplitIds<SourceRecords>> elementsQueue,
            SplitFetcherManager<SourceRecords, MultiInstanceSourceSplit> fetcherManager,
            RecordEmitter<SourceRecords, T, MultiInstanceSplitState> recordEmitter,
            SourceReaderOptions options,
            SourceReader.Context context) {
        super(elementsQueue, fetcherManager, recordEmitter, options, context);
        this.instanceRuntimes = instanceRuntimes;
        this.subtaskId = context.getIndexOfSubtask();
    }

    @Override
    public void pollNext(Collector<T> output) throws Exception {
        if (!running) {
            // Request a snapshot work slot whenever no snapshot split is active (an incremental
            // split pushed early during run()/restore must not suppress snapshot split requests or
            // NoMoreSplits signaling).
            if (activeSnapshotSplitIds.isEmpty()) {
                context.sendSplitRequest();
            }
            running = true;
        }
        if (needSendSplitRequest.get()) {
            context.sendSplitRequest();
            needSendSplitRequest.compareAndSet(true, false);
        }

        if (isNoMoreSplitsAssignment() && isNoMoreElement()) {
            log.info(
                    "Multi-instance reader {} send NoMoreElement event.",
                    context.getIndexOfSubtask());
            context.signalNoMoreElement();
        } else {
            super.pollNext(output);
        }
    }

    @Override
    public void notifyCheckpointComplete(long checkpointId) throws Exception {
        for (Map.Entry<String, Offset> entry : snapshotChangeLogOffsets.entrySet()) {
            InstanceReaderRuntime<T> runtime = instanceRuntimes.get(entry.getKey());
            if (runtime != null) {
                runtime.getDialect().commitChangeLogOffset(entry.getValue());
            }
        }
    }

    @Override
    public void addSplits(List<MultiInstanceSourceSplit> splits) {
        List<MultiInstanceSourceSplit> unfinishedSplits = new ArrayList<>();
        Map<String, List<TableId>> discoveredTablesByInstance = new LinkedHashMap<>();

        log.info(
                "subtask {} add multi-instance splits: {}",
                subtaskId,
                splits.stream()
                        .map(MultiInstanceSourceSplit::splitId)
                        .collect(Collectors.joining(",")));

        boolean hadFinishedUnackedSnapshot = false;
        for (MultiInstanceSourceSplit split : splits) {
            String instanceId = split.getInstanceId();
            InstanceReaderRuntime<T> runtime = instanceRuntimes.get(instanceId);
            if (runtime == null) {
                log.warn(
                        "subtask {} skipping split '{}' for unknown/removed instance '{}'.",
                        subtaskId,
                        split.splitId(),
                        instanceId);
                continue;
            }

            if (split.isSnapshotSplit()) {
                SnapshotSplit snapshotSplit = split.asSnapshotSplit();
                if (snapshotSplit.isSnapshotReadFinished()) {
                    finishedUnackedSplits.put(split.splitId(), split);
                    hadFinishedUnackedSnapshot = true;
                    log.info(
                            "subtask {} add finished unacked snapshot split: {}",
                            subtaskId,
                            split.splitId());
                } else {
                    activeSnapshotSplitIds.add(split.splitId());
                    unfinishedSplits.add(split);
                }
            } else {
                if (runtime.getSourceConfig().getStartupConfig().getStartupMode()
                        == StartupMode.SNAPSHOT_ONLY) {
                    throw new IllegalStateException(
                            String.format(
                                    "Snapshot-only startup mode received an incremental split '%s' "
                                            + "for instance '%s' on subtask %d. Changing startup.mode "
                                            + "across a restore is not supported.",
                                    split.splitId(), instanceId, subtaskId));
                }
                IncrementalSplit incrementalSplit = split.asIncrementalSplit();
                if (hasRestoredCheckpointMetadata(incrementalSplit)) {
                    List<TableId> capturedTables =
                            discoveredTablesByInstance.computeIfAbsent(
                                    instanceId, k -> discoverCapturedTables(instanceId, runtime));
                    incrementalSplit =
                            pruneRestoredIncrementalSplit(
                                    instanceId, incrementalSplit, capturedTables, runtime);
                }
                if (incrementalSplit.getTableIds().isEmpty()) {
                    log.info(
                            "subtask {} skip restored incremental split {} because all tables were removed from instance '{}'.",
                            subtaskId,
                            split.splitId(),
                            instanceId);
                } else {
                    unfinishedSplits.add(
                            new MultiInstanceSourceSplit(instanceId, incrementalSplit));
                }
            }
        }

        reportFinishedSnapshotSplitsIfNeed();

        if (!unfinishedSplits.isEmpty()) {
            super.addSplits(unfinishedSplits);
        }
        if ((unfinishedSplits.isEmpty() || hadFinishedUnackedSnapshot)
                && activeSnapshotSplitIds.isEmpty()) {
            needSendSplitRequest.set(true);
        }
    }

    @Override
    protected void onSplitFinished(Map<String, MultiInstanceSplitState> finishedSplitIds) {
        boolean finishedSnapshot = false;
        for (MultiInstanceSplitState multiState : finishedSplitIds.values()) {
            MultiInstanceSourceSplit multiSplit = multiState.toSourceSplit();
            if (multiSplit.isSnapshotSplit()) {
                activeSnapshotSplitIds.remove(multiSplit.splitId());
                finishedSnapshot = true;
                checkState(
                        multiSplit.asSnapshotSplit().isSnapshotReadFinished(),
                        String.format(
                                "Snapshot split should be finished, but actual split is %s",
                                multiSplit));
                finishedUnackedSplits.put(multiSplit.splitId(), multiSplit);
            } else {
                log.info(
                        "Incremental split {} (instance '{}') has finished (bounded read completed).",
                        multiSplit.splitId(),
                        multiSplit.getInstanceId());
            }
        }
        reportFinishedSnapshotSplitsIfNeed();
        if (finishedSnapshot && activeSnapshotSplitIds.isEmpty()) {
            context.sendSplitRequest();
        }
    }

    private void reportFinishedSnapshotSplitsIfNeed() {
        if (finishedUnackedSplits.isEmpty()) {
            return;
        }
        Map<String, List<SnapshotSplitWatermark>> byInstance = new LinkedHashMap<>();
        for (MultiInstanceSourceSplit multiSplit : finishedUnackedSplits.values()) {
            SnapshotSplit split = multiSplit.asSnapshotSplit();
            byInstance
                    .computeIfAbsent(multiSplit.getInstanceId(), k -> new ArrayList<>())
                    .add(
                            new SnapshotSplitWatermark(
                                    split.splitId(),
                                    split.getLowWatermark(),
                                    split.getHighWatermark()));
        }
        for (Map.Entry<String, List<SnapshotSplitWatermark>> entry : byInstance.entrySet()) {
            context.sendSourceEventToEnumerator(
                    new MultiInstanceCompletedSnapshotSplitsReportEvent(
                            entry.getKey(), entry.getValue()));
            log.debug(
                    "subtask {} reported {} finished snapshot split(s) for instance '{}'.",
                    subtaskId,
                    entry.getValue().size(),
                    entry.getKey());
        }
    }

    @Override
    public void handleSourceEvent(SourceEvent sourceEvent) {
        if (sourceEvent instanceof MultiInstanceCompletedSnapshotSplitsAckEvent) {
            MultiInstanceCompletedSnapshotSplitsAckEvent ackEvent =
                    (MultiInstanceCompletedSnapshotSplitsAckEvent) sourceEvent;
            String instanceId = ackEvent.getInstanceId();
            for (String delegateSplitId : ackEvent.getCompletedDelegateSplitIds()) {
                finishedUnackedSplits.remove(
                        MultiInstanceSourceSplit.formatSplitId(instanceId, delegateSplitId));
            }
            log.debug(
                    "subtask {} received ack for {} snapshot split(s) of instance '{}'.",
                    subtaskId,
                    ackEvent.getCompletedDelegateSplitIds().size(),
                    instanceId);
        } else {
            super.handleSourceEvent(sourceEvent);
        }
    }

    @Override
    protected MultiInstanceSplitState initializedState(MultiInstanceSourceSplit split) {
        String instanceId = split.getInstanceId();
        if (split.isSnapshotSplit()) {
            return new MultiInstanceSplitState(
                    instanceId, new SnapshotSplitState(split.asSnapshotSplit()));
        }
        IncrementalSplit incrementalSplit = split.asIncrementalSplit();
        InstanceReaderRuntime<T> runtime = instanceRuntimes.get(instanceId);
        if (runtime != null) {
            Map<TableId, byte[]> historyTableChanges = incrementalSplit.getHistoryTableChanges();
            if (historyTableChanges != null && !historyTableChanges.isEmpty()) {
                log.info(
                        "Restoring checkpoint history table changes for instance '{}' split [{}].",
                        instanceId,
                        split.splitId());
                runtime.getDeserializationSchema()
                        .restoreCheckpointHistoryTableChanges(historyTableChanges);
            }
        }
        IncrementalSplitState splitState = new IncrementalSplitState(incrementalSplit);
        if (splitState.autoEnterPureIncrementPhaseIfAllowed()) {
            log.info(
                    "Instance '{}' incremental split [{}] startup position {} equals maxSnapshotSplitsHighWatermark {}, entering pure increment phase.",
                    instanceId,
                    split.splitId(),
                    splitState.getStartupOffset(),
                    splitState.getMaxSnapshotSplitsHighWatermark());
            context.sendSourceEventToEnumerator(
                    new MultiInstanceCompletedSnapshotPhaseEvent(
                            instanceId, splitState.getTableIds()));
        }
        return new MultiInstanceSplitState(instanceId, splitState);
    }

    @Override
    public List<MultiInstanceSourceSplit> snapshotState(long checkpointId) {
        List<MultiInstanceSourceSplit> stateSplits = super.snapshotState(checkpointId);
        List<MultiInstanceSourceSplit> snapshotSplits = new ArrayList<>();

        for (MultiInstanceSourceSplit split : stateSplits) {
            if (finishedUnackedSplits.containsKey(split.splitId())) {
                continue;
            }
            if (split.isIncrementalSplit()) {
                String instanceId = split.getInstanceId();
                IncrementalSplit incrementalSplit = split.asIncrementalSplit();
                if (incrementalSplit.getStartupOffset() != null) {
                    snapshotChangeLogOffsets.put(instanceId, incrementalSplit.getStartupOffset());
                }
                InstanceReaderRuntime<T> runtime = instanceRuntimes.get(instanceId);
                if (runtime != null) {
                    DebeziumDeserializationSchema<T> schema = runtime.getDeserializationSchema();
                    List<CatalogTable> checkpointTables = schema.getProducedType();
                    IncrementalSplit enriched =
                            new IncrementalSplit(
                                    incrementalSplit,
                                    checkpointTables,
                                    schema.getHistoryTableChanges());
                    snapshotSplits.add(new MultiInstanceSourceSplit(instanceId, enriched));
                } else {
                    snapshotSplits.add(split);
                }
            } else {
                snapshotSplits.add(split);
            }
        }

        snapshotSplits.addAll(finishedUnackedSplits.values());
        return snapshotSplits;
    }

    @Override
    protected MultiInstanceSourceSplit toSplitType(
            String splitId, MultiInstanceSplitState splitState) {
        return splitState.toSourceSplit();
    }

    private List<TableId> discoverCapturedTables(
            String instanceId, InstanceReaderRuntime<T> runtime) {
        try {
            return runtime.getDialect().discoverDataCollections(runtime.getSourceConfig());
        } catch (Exception e) {
            log.warn(
                    "Failed to discover captured tables for instance '{}' while restoring split. "
                            + "Keeping restored checkpoint state unchanged.",
                    instanceId,
                    e);
            return null;
        }
    }

    private IncrementalSplit pruneRestoredIncrementalSplit(
            String instanceId,
            IncrementalSplit incrementalSplit,
            List<TableId> capturedTables,
            InstanceReaderRuntime<T> runtime) {
        if (capturedTables == null) {
            return incrementalSplit;
        }
        if (capturedTables.isEmpty() && !incrementalSplit.getTableIds().isEmpty()) {
            log.warn(
                    "Skip pruning restored incremental split {} for instance '{}' because table discovery returned empty.",
                    incrementalSplit.splitId(),
                    instanceId);
            return incrementalSplit;
        }
        return incrementalSplit.pruneTables(capturedTables, runtime.getDialect()::toTableId);
    }

    private boolean hasRestoredCheckpointMetadata(IncrementalSplit incrementalSplit) {
        return incrementalSplit.getCheckpointDataType() != null
                || (incrementalSplit.getCheckpointTables() != null
                        && !incrementalSplit.getCheckpointTables().isEmpty())
                || (incrementalSplit.getHistoryTableChanges() != null
                        && !incrementalSplit.getHistoryTableChanges().isEmpty());
    }

    /** Per-instance runtime handles needed by {@link MultiInstanceMySqlReader}. */
    public static final class InstanceReaderRuntime<T> {
        private final JdbcSourceConfig sourceConfig;
        private final DataSourceDialect<JdbcSourceConfig> dialect;
        private final DebeziumDeserializationSchema<T> deserializationSchema;

        public InstanceReaderRuntime(
                JdbcSourceConfig sourceConfig,
                DataSourceDialect<JdbcSourceConfig> dialect,
                DebeziumDeserializationSchema<T> deserializationSchema) {
            this.sourceConfig = sourceConfig;
            this.dialect = dialect;
            this.deserializationSchema = deserializationSchema;
        }

        public JdbcSourceConfig getSourceConfig() {
            return sourceConfig;
        }

        public DataSourceDialect<JdbcSourceConfig> getDialect() {
            return dialect;
        }

        public DebeziumDeserializationSchema<T> getDeserializationSchema() {
            return deserializationSchema;
        }
    }
}
