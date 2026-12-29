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

import org.apache.seatunnel.api.common.metrics.Counter;
import org.apache.seatunnel.api.event.EventListener;
import org.apache.seatunnel.api.source.Collector;
import org.apache.seatunnel.api.source.SourceReader;
import org.apache.seatunnel.api.source.event.MessageDelayedEvent;
import org.apache.seatunnel.api.table.schema.event.SchemaChangeEvent;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.connectors.cdc.base.source.offset.Offset;
import org.apache.seatunnel.connectors.cdc.base.source.offset.OffsetFactory;
import org.apache.seatunnel.connectors.cdc.base.source.split.SourceRecords;
import org.apache.seatunnel.connectors.cdc.base.source.split.state.IncrementalSplitState;
import org.apache.seatunnel.connectors.cdc.base.source.split.state.SourceSplitStateBase;
import org.apache.seatunnel.connectors.cdc.base.utils.MessageDelayedEventLimiter;
import org.apache.seatunnel.connectors.cdc.debezium.DebeziumDeserializationSchema;
import org.apache.seatunnel.connectors.seatunnel.cdc.mysql.config.MySqlIncrementalSourceOptions;
import org.apache.seatunnel.connectors.seatunnel.common.source.reader.RecordEmitter;

import org.apache.kafka.connect.source.SourceRecord;

import lombok.extern.slf4j.Slf4j;

import java.time.Duration;
import java.util.HashMap;
import java.util.Iterator;
import java.util.Map;

import static org.apache.seatunnel.connectors.cdc.base.source.split.wartermark.WatermarkEvent.isHighWatermarkEvent;
import static org.apache.seatunnel.connectors.cdc.base.source.split.wartermark.WatermarkEvent.isLowWatermarkEvent;
import static org.apache.seatunnel.connectors.cdc.base.source.split.wartermark.WatermarkEvent.isSchemaChangeAfterWatermarkEvent;
import static org.apache.seatunnel.connectors.cdc.base.source.split.wartermark.WatermarkEvent.isSchemaChangeBeforeWatermarkEvent;
import static org.apache.seatunnel.connectors.cdc.base.source.split.wartermark.WatermarkEvent.isWatermarkEvent;
import static org.apache.seatunnel.connectors.cdc.base.utils.SourceRecordUtils.getFetchTimestamp;
import static org.apache.seatunnel.connectors.cdc.base.utils.SourceRecordUtils.getMessageTimestamp;
import static org.apache.seatunnel.connectors.cdc.base.utils.SourceRecordUtils.isDataChangeRecord;
import static org.apache.seatunnel.connectors.cdc.base.utils.SourceRecordUtils.isHeartbeatRecord;
import static org.apache.seatunnel.connectors.cdc.base.utils.SourceRecordUtils.isSchemaChangeEvent;

/**
 * Routes Debezium {@link SourceRecord} deserialization, binlog offset tracking, {@code InstanceId}
 * metadata tagging, and snapshot-phase completion notifications by physical {@code instanceId}.
 */
@Slf4j
public class MultiInstanceRecordEmitter<T>
        implements RecordEmitter<SourceRecords, T, MultiInstanceSplitState> {

    private static final String CDC_RECORD_FETCH_DELAY = "CDCRecordFetchDelay";
    private static final String CDC_RECORD_EMIT_DELAY = "CDCRecordEmitDelay";

    private final Map<String, DebeziumDeserializationSchema<T>> deserializers;
    private final Map<String, OffsetFactory> offsetFactories;
    private final SourceReader.Context context;
    private final Counter recordFetchDelay;
    private final Counter recordEmitDelay;
    private final EventListener eventListener;
    private final MessageDelayedEventLimiter delayedEventLimiter =
            new MessageDelayedEventLimiter(Duration.ofSeconds(1), 0.5d);
    private final InstanceTaggingCollector<T> outputCollector = new InstanceTaggingCollector<>();

    public MultiInstanceRecordEmitter(
            Map<String, DebeziumDeserializationSchema<T>> deserializers,
            Map<String, OffsetFactory> offsetFactories,
            SourceReader.Context context) {
        this.deserializers = deserializers;
        this.offsetFactories = offsetFactories;
        this.context = context;
        this.recordFetchDelay = context.getMetricsContext().counter(CDC_RECORD_FETCH_DELAY);
        this.recordEmitDelay = context.getMetricsContext().counter(CDC_RECORD_EMIT_DELAY);
        this.eventListener = context.getEventListener();
    }

    @Override
    public void emitRecord(
            SourceRecords sourceRecords,
            Collector<T> collector,
            MultiInstanceSplitState multiSplitState)
            throws Exception {
        String instanceId = multiSplitState.getInstanceId();
        SourceSplitStateBase splitState = multiSplitState.getDelegateState();
        DebeziumDeserializationSchema<T> deserializer = deserializers.get(instanceId);
        OffsetFactory offsetFactory = offsetFactories.get(instanceId);
        if (deserializer == null || offsetFactory == null) {
            throw new IllegalStateException(
                    "No deserializer/offsetFactory registered for MySQL instance '"
                            + instanceId
                            + "'");
        }

        final Iterator<SourceRecord> elementIterator = sourceRecords.iterator();
        while (elementIterator.hasNext()) {
            SourceRecord next = elementIterator.next();
            reportMetrics(next);
            processElement(next, collector, splitState, instanceId, deserializer, offsetFactory);
            markEnterPureIncrementPhase(next, splitState, instanceId, offsetFactory);
        }
    }

    private void reportMetrics(SourceRecord element) {
        long now = System.currentTimeMillis();
        Long messageTimestamp = getMessageTimestamp(element);
        if (messageTimestamp != null && messageTimestamp > 0L) {
            Long fetchTimestamp = getFetchTimestamp(element);
            if (fetchTimestamp != null) {
                long fetchDelay = fetchTimestamp - messageTimestamp;
                recordFetchDelay.set(fetchDelay > 0 ? fetchDelay : 0);
            }
            long emitDelay = now - messageTimestamp;
            recordEmitDelay.set(emitDelay > 0 ? emitDelay : 0);
            if (delayedEventLimiter.acquire(messageTimestamp)) {
                eventListener.onEvent(new MessageDelayedEvent(emitDelay, element.toString()));
            }
        }
    }

    private void processElement(
            SourceRecord element,
            Collector<T> output,
            SourceSplitStateBase splitState,
            String instanceId,
            DebeziumDeserializationSchema<T> deserializer,
            OffsetFactory offsetFactory)
            throws Exception {
        if (isWatermarkEvent(element)) {
            Offset watermark = getOffsetPosition(element.sourceOffset(), offsetFactory);
            if (isLowWatermarkEvent(element) && splitState.isSnapshotSplitState()) {
                splitState.asSnapshotSplitState().setLowWatermark(watermark);
            } else if (isHighWatermarkEvent(element) && splitState.isSnapshotSplitState()) {
                splitState.asSnapshotSplitState().setHighWatermark(watermark);
            } else if ((isSchemaChangeBeforeWatermarkEvent(element)
                            || isSchemaChangeAfterWatermarkEvent(element))
                    && splitState.isIncrementalSplitState()) {
                emitElement(element, output, instanceId, deserializer);
            }
        } else if (isSchemaChangeEvent(element) && splitState.isIncrementalSplitState()) {
            Offset position = getOffsetPosition(element.sourceOffset(), offsetFactory);
            splitState.asIncrementalSplitState().setStartupOffset(position);
            emitElement(element, output, instanceId, deserializer);
        } else if (isDataChangeRecord(element) || isHeartbeatRecord(element)) {
            if (splitState.isIncrementalSplitState()) {
                Offset position = getOffsetPosition(element.sourceOffset(), offsetFactory);
                splitState.asIncrementalSplitState().setStartupOffset(position);
            }
            emitElement(element, output, instanceId, deserializer);
        } else {
            emitElement(element, output, instanceId, deserializer);
        }
    }

    private void markEnterPureIncrementPhase(
            SourceRecord element,
            SourceSplitStateBase splitState,
            String instanceId,
            OffsetFactory offsetFactory) {
        if (splitState.isIncrementalSplitState()) {
            IncrementalSplitState incrementalSplitState = splitState.asIncrementalSplitState();
            if (incrementalSplitState.isEnterPureIncrementPhase()) {
                return;
            }
            Offset position = getOffsetPosition(element.sourceOffset(), offsetFactory);
            if (incrementalSplitState.markEnterPureIncrementPhaseIfNeed(position)) {
                log.info(
                        "Instance '{}' current record position {} is after maxSnapshotSplitsHighWatermark {}, "
                                + "entering pure increment phase.",
                        instanceId,
                        position,
                        incrementalSplitState.getMaxSnapshotSplitsHighWatermark());
                context.sendSourceEventToEnumerator(
                        new MultiInstanceCompletedSnapshotPhaseEvent(
                                instanceId, incrementalSplitState.getTableIds()));
            }
        }
    }

    private Offset getOffsetPosition(Map<String, ?> offset, OffsetFactory offsetFactory) {
        Map<String, String> offsetStrMap = new HashMap<>();
        for (Map.Entry<String, ?> entry : offset.entrySet()) {
            offsetStrMap.put(
                    entry.getKey(), entry.getValue() == null ? null : entry.getValue().toString());
        }
        return offsetFactory.specific(offsetStrMap);
    }

    private void emitElement(
            SourceRecord element,
            Collector<T> output,
            String instanceId,
            DebeziumDeserializationSchema<T> deserializer)
            throws Exception {
        outputCollector.output = output;
        outputCollector.instanceId = instanceId;
        deserializer.deserialize(element, outputCollector);
    }

    private final class InstanceTaggingCollector<R> implements Collector<R> {
        private Collector<R> output;
        private String instanceId;

        @Override
        public void collect(R record) {
            if (record instanceof SeaTunnelRow) {
                ((SeaTunnelRow) record)
                        .getOptions()
                        .put(MySqlIncrementalSourceOptions.INSTANCE_ID_METADATA_KEY, instanceId);
            }
            output.collect(record);
        }

        @Override
        public void collect(SchemaChangeEvent event) {
            eventListener.onEvent(event);
            output.collect(event);
        }

        @Override
        public void markSchemaChangeBeforeCheckpoint() {
            output.markSchemaChangeBeforeCheckpoint();
        }

        @Override
        public void markSchemaChangeAfterCheckpoint() {
            output.markSchemaChangeAfterCheckpoint();
        }

        @Override
        public Object getCheckpointLock() {
            return output.getCheckpointLock();
        }
    }
}
