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

package org.apache.seatunnel.connectors.seatunnel.cdc.mysql.source;

import org.apache.seatunnel.api.common.metrics.AbstractMetricsContext;
import org.apache.seatunnel.api.common.metrics.MetricsContext;
import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.event.Event;
import org.apache.seatunnel.api.event.EventListener;
import org.apache.seatunnel.api.source.Boundedness;
import org.apache.seatunnel.api.source.Collector;
import org.apache.seatunnel.api.source.SourceEvent;
import org.apache.seatunnel.api.source.SourceReader;
import org.apache.seatunnel.api.source.SourceSplitEnumerator;
import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.catalog.PhysicalColumn;
import org.apache.seatunnel.api.table.catalog.TableIdentifier;
import org.apache.seatunnel.api.table.catalog.TableSchema;
import org.apache.seatunnel.api.table.factory.ChangeStreamTableSourceState;
import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.api.table.type.RowKind;
import org.apache.seatunnel.api.table.type.SeaTunnelDataType;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.api.table.type.SeaTunnelRowType;
import org.apache.seatunnel.connectors.cdc.base.config.JdbcSourceConfig;
import org.apache.seatunnel.connectors.cdc.base.config.SourceConfig;
import org.apache.seatunnel.connectors.cdc.base.config.StartupConfig;
import org.apache.seatunnel.connectors.cdc.base.config.StopConfig;
import org.apache.seatunnel.connectors.cdc.base.dialect.DataSourceDialect;
import org.apache.seatunnel.connectors.cdc.base.option.StartupMode;
import org.apache.seatunnel.connectors.cdc.base.option.StopMode;
import org.apache.seatunnel.connectors.cdc.base.source.enumerator.splitter.ChunkSplitter;
import org.apache.seatunnel.connectors.cdc.base.source.enumerator.state.IncrementalPhaseState;
import org.apache.seatunnel.connectors.cdc.base.source.offset.Offset;
import org.apache.seatunnel.connectors.cdc.base.source.offset.OffsetFactory;
import org.apache.seatunnel.connectors.cdc.base.source.reader.external.FetchTask;
import org.apache.seatunnel.connectors.cdc.base.source.split.ChangeEventRecords;
import org.apache.seatunnel.connectors.cdc.base.source.split.IncrementalSplit;
import org.apache.seatunnel.connectors.cdc.base.source.split.SnapshotSplit;
import org.apache.seatunnel.connectors.cdc.base.source.split.SourceRecords;
import org.apache.seatunnel.connectors.cdc.base.source.split.SourceSplitBase;
import org.apache.seatunnel.connectors.cdc.debezium.DebeziumDeserializationSchema;
import org.apache.seatunnel.connectors.seatunnel.cdc.mysql.config.MySqlIncrementalSourceOptions;
import org.apache.seatunnel.connectors.seatunnel.cdc.mysql.config.MySqlSourceConfig;
import org.apache.seatunnel.connectors.seatunnel.cdc.mysql.source.multi.InstanceScopedSplitReader;
import org.apache.seatunnel.connectors.seatunnel.cdc.mysql.source.multi.MultiInstanceCompletedSnapshotPhaseEvent;
import org.apache.seatunnel.connectors.seatunnel.cdc.mysql.source.multi.MultiInstanceCompletedSnapshotSplitsAckEvent;
import org.apache.seatunnel.connectors.seatunnel.cdc.mysql.source.multi.MultiInstanceCompletedSnapshotSplitsReportEvent;
import org.apache.seatunnel.connectors.seatunnel.cdc.mysql.source.multi.MultiInstanceMySqlReader;
import org.apache.seatunnel.connectors.seatunnel.cdc.mysql.source.multi.MultiInstancePendingSplitsState;
import org.apache.seatunnel.connectors.seatunnel.cdc.mysql.source.multi.MultiInstanceRecordEmitter;
import org.apache.seatunnel.connectors.seatunnel.cdc.mysql.source.multi.MultiInstanceSourceSplit;
import org.apache.seatunnel.connectors.seatunnel.cdc.mysql.source.multi.PerInstanceFetcherManager;
import org.apache.seatunnel.connectors.seatunnel.cdc.mysql.source.offset.BinlogOffset;
import org.apache.seatunnel.connectors.seatunnel.common.source.reader.RecordsWithSplitIds;
import org.apache.seatunnel.connectors.seatunnel.common.source.reader.SourceReaderOptions;
import org.apache.seatunnel.connectors.seatunnel.common.source.reader.splitreader.SplitReader;
import org.apache.seatunnel.connectors.seatunnel.common.source.reader.splitreader.SplitsChange;

import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.source.SourceRecord;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import io.debezium.data.Envelope;
import io.debezium.relational.TableId;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Queue;
import java.util.Set;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.atomic.AtomicInteger;

public class MultiInstanceMySqlReaderTest {

    private static final TableId SHARED_TABLE = TableId.parse("order_db.t_order");

    @Test
    public void testSingleReaderMultiplexesTwoInstancesWithIdenticalTableNamesAndIsolatedState()
            throws Exception {
        CatalogTable table = buildOrderTable();

        Map<String, MockDeserializer> deserializers = new LinkedHashMap<>();
        deserializers.put("shard-0", new MockDeserializer("shard-0", table));
        deserializers.put("shard-1", new MockDeserializer("shard-1", table));

        Map<String, OffsetFactory> offsetFactories = new LinkedHashMap<>();
        offsetFactories.put("shard-0", new SimpleBinlogOffsetFactory());
        offsetFactories.put("shard-1", new SimpleBinlogOffsetFactory());

        Map<String, MultiInstanceMySqlReader.InstanceReaderRuntime<SeaTunnelRow>> runtimes =
                new LinkedHashMap<>();
        runtimes.put(
                "shard-0",
                new MultiInstanceMySqlReader.InstanceReaderRuntime<>(
                        dummyConfig(StartupMode.LATEST, StopMode.NEVER),
                        new StubDialect(),
                        deserializers.get("shard-0")));
        runtimes.put(
                "shard-1",
                new MultiInstanceMySqlReader.InstanceReaderRuntime<>(
                        dummyConfig(StartupMode.LATEST, StopMode.NEVER),
                        new StubDialect(),
                        deserializers.get("shard-1")));

        Map<String, SourceRecord> recordsByInstance = new HashMap<>();
        recordsByInstance.put(
                "shard-0", createInsertRecord("order_db", "t_order", 101L, "bin-a.000010", 120L));
        recordsByInstance.put(
                "shard-1", createInsertRecord("order_db", "t_order", 202L, "bin-b.000099", 456L));

        BlockingQueue<RecordsWithSplitIds<SourceRecords>> queue = new LinkedBlockingQueue<>(8);
        PerInstanceFetcherManager fetcherManager =
                new PerInstanceFetcherManager(
                        queue,
                        (instanceId, ordinal) ->
                                new InstanceScopedSplitReader(
                                        instanceId,
                                        new OneShotStreamingSplitReader(
                                                recordsByInstance.get(instanceId))));

        StubReaderContext readerContext = new StubReaderContext(0, Boundedness.UNBOUNDED);
        Map<String, DebeziumDeserializationSchema<SeaTunnelRow>> schemaMap =
                new LinkedHashMap<>(deserializers);
        MultiInstanceRecordEmitter<SeaTunnelRow> emitter =
                new MultiInstanceRecordEmitter<>(schemaMap, offsetFactories, readerContext);

        MultiInstanceMySqlReader<SeaTunnelRow> reader =
                new MultiInstanceMySqlReader<>(
                        runtimes,
                        queue,
                        fetcherManager,
                        emitter,
                        new SourceReaderOptions(ReadonlyConfig.fromMap(Collections.emptyMap())),
                        readerContext);

        IncrementalSplit inc0 =
                new IncrementalSplit(
                        "incremental-split-0",
                        Collections.singletonList(SHARED_TABLE),
                        new BinlogOffset("bin-a.000010", 4L),
                        BinlogOffset.NO_STOPPING_OFFSET,
                        Collections.emptyList(),
                        Collections.singletonList(table),
                        Collections.singletonMap(
                                SHARED_TABLE, "history-shard-0".getBytes(StandardCharsets.UTF_8)));
        IncrementalSplit inc1 =
                new IncrementalSplit(
                        "incremental-split-0", // deliberately same delegate splitId!
                        Collections.singletonList(SHARED_TABLE),
                        new BinlogOffset("bin-b.000099", 4L),
                        BinlogOffset.NO_STOPPING_OFFSET,
                        Collections.emptyList(),
                        Collections.singletonList(table),
                        Collections.singletonMap(
                                SHARED_TABLE, "history-shard-1".getBytes(StandardCharsets.UTF_8)));

        reader.addSplits(
                Arrays.asList(
                        new MultiInstanceSourceSplit("shard-0", inc0),
                        new MultiInstanceSourceSplit("shard-1", inc1)));

        List<SeaTunnelRow> collected = new ArrayList<>();
        Collector<SeaTunnelRow> collector = new CollectingCollector(collected);

        long deadline = System.currentTimeMillis() + 5000L;
        while (collected.size() < 2 && System.currentTimeMillis() < deadline) {
            reader.pollNext(collector);
        }

        Assertions.assertEquals(2, collected.size());
        Map<String, Long> idByInstance = new HashMap<>();
        for (SeaTunnelRow row : collected) {
            String instId =
                    (String)
                            row.getOptions()
                                    .get(MySqlIncrementalSourceOptions.INSTANCE_ID_METADATA_KEY);
            Assertions.assertNotNull(instId);
            Assertions.assertEquals("order_db.t_order", row.getTableId());
            idByInstance.put(instId, (Long) row.getField(0));
        }
        Assertions.assertEquals(Long.valueOf(101L), idByInstance.get("shard-0"));
        Assertions.assertEquals(Long.valueOf(202L), idByInstance.get("shard-1"));

        // Checkpoint state must preserve both instances' independent offsets & historyTableChanges
        List<MultiInstanceSourceSplit> checkpointed = reader.snapshotState(1L);
        Assertions.assertEquals(2, checkpointed.size());
        Map<String, MultiInstanceSourceSplit> byInst = new HashMap<>();
        for (MultiInstanceSourceSplit s : checkpointed) {
            byInst.put(s.getInstanceId(), s);
        }

        IncrementalSplit snap0 = byInst.get("shard-0").asIncrementalSplit();
        IncrementalSplit snap1 = byInst.get("shard-1").asIncrementalSplit();
        Assertions.assertEquals(
                "bin-a.000010", ((BinlogOffset) snap0.getStartupOffset()).getFilename());
        Assertions.assertEquals(120L, ((BinlogOffset) snap0.getStartupOffset()).getPosition());
        Assertions.assertEquals(
                "bin-b.000099", ((BinlogOffset) snap1.getStartupOffset()).getFilename());
        Assertions.assertEquals(456L, ((BinlogOffset) snap1.getStartupOffset()).getPosition());
        Assertions.assertEquals(
                "history-shard-0",
                new String(
                        snap0.getHistoryTableChanges().get(SHARED_TABLE), StandardCharsets.UTF_8));
        Assertions.assertEquals(
                "history-shard-1",
                new String(
                        snap1.getHistoryTableChanges().get(SHARED_TABLE), StandardCharsets.UTF_8));

        reader.close();
    }

    @Test
    public void testFactoryGetRestoreTableStructHandlesMultiInstanceSplitsAndSerialization()
            throws Exception {
        CatalogTable table = buildOrderTable();
        IncrementalSplit inc0 =
                new IncrementalSplit(
                        "incremental-split-0",
                        Collections.singletonList(SHARED_TABLE),
                        new BinlogOffset("bin-a.1", 10L),
                        BinlogOffset.NO_STOPPING_OFFSET,
                        Collections.emptyList(),
                        Collections.singletonList(table),
                        Collections.emptyMap());
        IncrementalSplit inc1 =
                new IncrementalSplit(
                        "incremental-split-0",
                        Collections.singletonList(SHARED_TABLE),
                        new BinlogOffset("bin-b.1", 20L),
                        BinlogOffset.NO_STOPPING_OFFSET,
                        Collections.emptyList(),
                        Collections.singletonList(table),
                        Collections.emptyMap());

        MultiInstanceSourceSplit s0 = new MultiInstanceSourceSplit("inst0", inc0);
        MultiInstanceSourceSplit s1 = new MultiInstanceSourceSplit("inst1", inc1);

        // Verify Java serialization round-trip of split, state, and events
        MultiInstanceSourceSplit restoredS0 = roundTrip(s0);
        Assertions.assertEquals(s0, restoredS0);
        Assertions.assertEquals("inst0", restoredS0.getInstanceId());

        Map<
                        String,
                        org.apache.seatunnel.connectors.cdc.base.source.enumerator.state
                                .PendingSplitsState>
                stateMap = new LinkedHashMap<>();
        stateMap.put("inst0", new IncrementalPhaseState(new BinlogOffset("bin-a.1", 10L), null));
        stateMap.put("inst1", new IncrementalPhaseState(new BinlogOffset("bin-b.1", 20L), null));
        MultiInstancePendingSplitsState restoredState =
                roundTrip(new MultiInstancePendingSplitsState(stateMap));
        Assertions.assertEquals(
                new HashSet<>(Arrays.asList("inst0", "inst1")),
                restoredState.getInstanceStates().keySet());

        Assertions.assertEquals(
                "inst0",
                roundTrip(
                                new MultiInstanceCompletedSnapshotSplitsReportEvent(
                                        "inst0", Collections.emptyList()))
                        .getInstanceId());
        Assertions.assertEquals(
                "inst0",
                roundTrip(
                                new MultiInstanceCompletedSnapshotSplitsAckEvent(
                                        "inst0", Collections.singletonList("s0")))
                        .getInstanceId());
        Assertions.assertEquals(
                "inst0",
                roundTrip(
                                new MultiInstanceCompletedSnapshotPhaseEvent(
                                        "inst0", Collections.singletonList(SHARED_TABLE)))
                        .getInstanceId());

        // BaseChangeStreamTableSourceFactory would have failed on >1 incremental split or cast
        MySqlIncrementalSourceFactory factory = new MySqlIncrementalSourceFactory();
        ChangeStreamTableSourceState<MultiInstancePendingSplitsState, MultiInstanceSourceSplit>
                tsState =
                        new ChangeStreamTableSourceState<>(
                                restoredState, Collections.singletonList(Arrays.asList(s0, s1)));
        List<CatalogTable> restoreTables = factory.getRestoreTableStruct(tsState);
        Assertions.assertTrue(restoreTables.isEmpty());
    }

    @Test
    public void testSourceBoundednessAndRestoreWithDynamicallyAddedInstance() throws Exception {
        CatalogTable table = buildOrderTable();

        LinkedHashMap<String, MultiInstanceMySqlSource.InstanceContext<SeaTunnelRow>> boundedOnly =
                new LinkedHashMap<>();
        boundedOnly.put("b0", mockContext("b0", table, StartupMode.SNAPSHOT_ONLY, StopMode.NEVER));
        boundedOnly.put("b1", mockContext("b1", table, StartupMode.INITIAL, StopMode.LATEST));
        MultiInstanceMySqlSource<SeaTunnelRow> boundedSource =
                new MultiInstanceMySqlSource<>(
                        ReadonlyConfig.fromMap(Collections.emptyMap()),
                        Collections.singletonList(table),
                        boundedOnly);
        Assertions.assertEquals(Boundedness.BOUNDED, boundedSource.getBoundedness());

        LinkedHashMap<String, MultiInstanceMySqlSource.InstanceContext<SeaTunnelRow>> mixed =
                new LinkedHashMap<>(boundedOnly);
        mixed.put("u0", mockContext("u0", table, StartupMode.LATEST, StopMode.NEVER));
        MultiInstanceMySqlSource<SeaTunnelRow> unboundedSource =
                new MultiInstanceMySqlSource<>(
                        ReadonlyConfig.fromMap(Collections.emptyMap()),
                        Collections.singletonList(table),
                        mixed);
        Assertions.assertEquals(Boundedness.UNBOUNDED, unboundedSource.getBoundedness());

        // Restore with only "u0" in saved state, while "u1" is newly added in current config
        LinkedHashMap<String, MultiInstanceMySqlSource.InstanceContext<SeaTunnelRow>> expanded =
                new LinkedHashMap<>();
        expanded.put("u0", mockContext("u0", table, StartupMode.LATEST, StopMode.NEVER));
        expanded.put("u1", mockContext("u1", table, StartupMode.LATEST, StopMode.NEVER));
        MultiInstanceMySqlSource<SeaTunnelRow> expandedSource =
                new MultiInstanceMySqlSource<>(
                        ReadonlyConfig.fromMap(Collections.emptyMap()),
                        Collections.singletonList(table),
                        expanded);

        MultiInstancePendingSplitsState oldCheckpoint =
                new MultiInstancePendingSplitsState(
                        Collections.singletonMap(
                                "u0",
                                new IncrementalPhaseState(
                                        new BinlogOffset("bin-u0.1", 50L), null)));

        StubEnumeratorContext enumCtx = new StubEnumeratorContext();
        SourceSplitEnumerator<MultiInstanceSourceSplit, MultiInstancePendingSplitsState>
                enumerator = expandedSource.restoreEnumerator(enumCtx, oldCheckpoint);
        enumerator.open();
        enumerator.run();

        Assertions.assertEquals(2, enumCtx.assigned.size());
        Set<String> assignedInstances = new HashSet<>();
        for (MultiInstanceSourceSplit s : enumCtx.assigned) {
            assignedInstances.add(s.getInstanceId());
        }
        Assertions.assertEquals(new HashSet<>(Arrays.asList("u0", "u1")), assignedInstances);
    }

    private static MultiInstanceMySqlSource.InstanceContext<SeaTunnelRow> mockContext(
            String id, CatalogTable table, StartupMode startupMode, StopMode stopMode) {
        SourceConfig.Factory<JdbcSourceConfig> factory =
                subtask -> dummyConfig(startupMode, stopMode);
        return new MultiInstanceMySqlSource.InstanceContext<>(
                id,
                ReadonlyConfig.fromMap(Collections.emptyMap()),
                Collections.singletonList(table),
                new StartupConfig(startupMode, null, null, null),
                new StopConfig(stopMode, null, null, null),
                1,
                factory,
                new StubDialect(),
                new SimpleBinlogOffsetFactory(),
                new MockDeserializer(id, table));
    }

    private static CatalogTable buildOrderTable() {
        TableSchema schema =
                TableSchema.builder()
                        .column(
                                PhysicalColumn.of(
                                        "id", BasicType.LONG_TYPE, (Long) null, false, null, null))
                        .build();
        return CatalogTable.of(
                TableIdentifier.of("mysql", "order_db", "t_order"),
                schema,
                Collections.emptyMap(),
                Collections.emptyList(),
                null,
                "mysql",
                MultiInstanceMySqlSource.buildMetadataSchema());
    }

    private static JdbcSourceConfig dummyConfig(StartupMode startupMode, StopMode stopMode) {
        return new MySqlSourceConfig(
                new StartupConfig(startupMode, null, null, null),
                new StopConfig(stopMode, null, null, null),
                Collections.singletonList("order_db"),
                Collections.singletonList("order_db.t_order"),
                100,
                Collections.emptyMap(),
                100.0d,
                0.05d,
                1000,
                1000,
                true,
                new Properties(),
                "com.mysql.cj.jdbc.Driver",
                "127.0.0.1",
                3306,
                "root",
                "pwd",
                "jdbc:mysql://127.0.0.1:3306",
                100,
                "UTC",
                30000L,
                3,
                5,
                false);
    }

    private static SourceRecord createInsertRecord(
            String db, String table, long id, String binlogFile, long binlogPos) {
        Schema sourceSchema =
                SchemaBuilder.struct()
                        .field("db", Schema.STRING_SCHEMA)
                        .field("table", Schema.STRING_SCHEMA)
                        .field("ts_ms", Schema.INT64_SCHEMA)
                        .build();
        Struct source =
                new Struct(sourceSchema)
                        .put("db", db)
                        .put("table", table)
                        .put("ts_ms", System.currentTimeMillis());

        Schema afterSchema = SchemaBuilder.struct().field("id", Schema.INT64_SCHEMA).build();
        Struct after = new Struct(afterSchema).put("id", id);

        Schema valueSchema =
                SchemaBuilder.struct()
                        .field(Envelope.FieldName.OPERATION, Schema.STRING_SCHEMA)
                        .field(Envelope.FieldName.SOURCE, sourceSchema)
                        .field(Envelope.FieldName.AFTER, afterSchema)
                        .field(Envelope.FieldName.TIMESTAMP, Schema.INT64_SCHEMA)
                        .build();
        Struct value =
                new Struct(valueSchema)
                        .put(Envelope.FieldName.OPERATION, Envelope.Operation.CREATE.code())
                        .put(Envelope.FieldName.SOURCE, source)
                        .put(Envelope.FieldName.AFTER, after)
                        .put(Envelope.FieldName.TIMESTAMP, System.currentTimeMillis());

        Map<String, Object> offset = new HashMap<>();
        offset.put(BinlogOffset.BINLOG_FILENAME_OFFSET_KEY, binlogFile);
        offset.put(BinlogOffset.BINLOG_POSITION_OFFSET_KEY, binlogPos);

        return new SourceRecord(
                Collections.singletonMap("server", db),
                offset,
                "topic." + db + "." + table,
                null,
                null,
                valueSchema,
                value);
    }

    @SuppressWarnings("unchecked")
    private static <X> X roundTrip(X obj) throws Exception {
        ByteArrayOutputStream bos = new ByteArrayOutputStream();
        try (ObjectOutputStream oos = new ObjectOutputStream(bos)) {
            oos.writeObject(obj);
        }
        try (ObjectInputStream ois =
                new ObjectInputStream(new ByteArrayInputStream(bos.toByteArray()))) {
            return (X) ois.readObject();
        }
    }

    private static final class OneShotStreamingSplitReader
            implements SplitReader<SourceRecords, SourceSplitBase> {
        private final SourceRecord recordToEmit;
        private final Queue<SourceSplitBase> splits = new ArrayDeque<>();
        private String activeSplitId;
        private boolean emitted = false;

        private OneShotStreamingSplitReader(SourceRecord recordToEmit) {
            this.recordToEmit = recordToEmit;
        }

        @Override
        public RecordsWithSplitIds<SourceRecords> fetch() {
            if (activeSplitId == null && !splits.isEmpty()) {
                activeSplitId = splits.poll().splitId();
            }
            if (activeSplitId != null && !emitted) {
                emitted = true;
                return ChangeEventRecords.forRecords(
                        activeSplitId,
                        Collections.singletonList(
                                        new SourceRecords(Collections.singletonList(recordToEmit)))
                                .iterator());
            }
            try {
                Thread.sleep(20L);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            return ChangeEventRecords.forRecords(activeSplitId, Collections.emptyIterator());
        }

        @Override
        public void handleSplitsChanges(SplitsChange<SourceSplitBase> splitsChanges) {
            splits.addAll(splitsChanges.splits());
        }

        @Override
        public void wakeUp() {}

        @Override
        public void close() {}
    }

    private static final class MockDeserializer
            implements DebeziumDeserializationSchema<SeaTunnelRow> {
        private static final long serialVersionUID = 1L;
        private final String instanceId;
        private final CatalogTable table;
        private final Map<TableId, byte[]> history = new HashMap<>();

        private MockDeserializer(String instanceId, CatalogTable table) {
            this.instanceId = instanceId;
            this.table = table;
        }

        @Override
        public void deserialize(SourceRecord record, Collector<SeaTunnelRow> out) {
            Struct val = (Struct) record.value();
            Struct source = val.getStruct(Envelope.FieldName.SOURCE);
            Struct after = val.getStruct(Envelope.FieldName.AFTER);
            SeaTunnelRow row = new SeaTunnelRow(new Object[] {after.getInt64("id")});
            row.setRowKind(RowKind.INSERT);
            row.setTableId(source.getString("db") + "." + source.getString("table"));
            out.collect(row);
        }

        @Override
        public List<CatalogTable> getProducedType() {
            return Collections.singletonList(table);
        }

        @Override
        public Map<TableId, byte[]> getHistoryTableChanges() {
            return new HashMap<>(history);
        }

        @Override
        public void restoreCheckpointHistoryTableChanges(
                Map<TableId, byte[]> checkpointHistoryTableChanges) {
            history.clear();
            history.putAll(checkpointHistoryTableChanges);
        }
    }

    private static final class StubDialect implements DataSourceDialect<JdbcSourceConfig> {
        private static final long serialVersionUID = 1L;

        @Override
        public String getName() {
            return "MySQL";
        }

        @Override
        public boolean isDataCollectionIdCaseSensitive(JdbcSourceConfig sourceConfig) {
            return false;
        }

        @Override
        public ChunkSplitter createChunkSplitter(JdbcSourceConfig sourceConfig) {
            SeaTunnelRowType keyType =
                    new SeaTunnelRowType(
                            new String[] {"id"}, new SeaTunnelDataType<?>[] {BasicType.LONG_TYPE});
            return tableId ->
                    Collections.singletonList(
                            new SnapshotSplit(tableId + ":0", tableId, keyType, null, null));
        }

        @Override
        public List<TableId> discoverDataCollections(JdbcSourceConfig sourceConfig) {
            return Collections.singletonList(SHARED_TABLE);
        }

        @Override
        public FetchTask<SourceSplitBase> createFetchTask(SourceSplitBase sourceSplitBase) {
            throw new UnsupportedOperationException();
        }

        @Override
        public FetchTask.Context createFetchTaskContext(
                SourceSplitBase sourceSplitBase, JdbcSourceConfig taskSourceConfig) {
            throw new UnsupportedOperationException();
        }
    }

    private static final class SimpleBinlogOffsetFactory extends OffsetFactory {
        private static final long serialVersionUID = 1L;

        @Override
        public Offset earliest() {
            return BinlogOffset.INITIAL_OFFSET;
        }

        @Override
        public Offset neverStop() {
            return BinlogOffset.NO_STOPPING_OFFSET;
        }

        @Override
        public Offset latest() {
            return new BinlogOffset("bin.latest", 10L);
        }

        @Override
        public Offset specific(Map<String, String> offset) {
            return new BinlogOffset(offset);
        }

        @Override
        public Offset specific(String filename, Long position) {
            return new BinlogOffset(filename, position);
        }

        @Override
        public Offset timestamp(long timestamp) {
            return new BinlogOffset(timestamp);
        }
    }

    private static final class StubReaderContext implements SourceReader.Context {
        private final int subtaskId;
        private final Boundedness boundedness;
        private final AtomicInteger splitRequests = new AtomicInteger();
        private final MetricsContext metricsContext = new AbstractMetricsContext() {};

        private StubReaderContext(int subtaskId, Boundedness boundedness) {
            this.subtaskId = subtaskId;
            this.boundedness = boundedness;
        }

        @Override
        public int getIndexOfSubtask() {
            return subtaskId;
        }

        @Override
        public Boundedness getBoundedness() {
            return boundedness;
        }

        @Override
        public void signalNoMoreElement() {}

        @Override
        public void sendSplitRequest() {
            splitRequests.incrementAndGet();
        }

        @Override
        public void sendSourceEventToEnumerator(SourceEvent sourceEvent) {}

        @Override
        public MetricsContext getMetricsContext() {
            return metricsContext;
        }

        @Override
        public EventListener getEventListener() {
            return new EventListener() {
                @Override
                public void onEvent(Event event) {}
            };
        }
    }

    private static final class StubEnumeratorContext
            implements SourceSplitEnumerator.Context<MultiInstanceSourceSplit> {
        private final List<MultiInstanceSourceSplit> assigned = new ArrayList<>();

        @Override
        public int currentParallelism() {
            return 1;
        }

        @Override
        public Set<Integer> registeredReaders() {
            return Collections.singleton(0);
        }

        @Override
        public void assignSplit(int subtaskId, List<MultiInstanceSourceSplit> splits) {
            assigned.addAll(splits);
        }

        @Override
        public void signalNoMoreSplits(int subtask) {}

        @Override
        public void sendEventToSourceReader(int subtaskId, SourceEvent event) {}

        @Override
        public MetricsContext getMetricsContext() {
            return null;
        }

        @Override
        public EventListener getEventListener() {
            return null;
        }
    }

    private static final class CollectingCollector implements Collector<SeaTunnelRow> {
        private final List<SeaTunnelRow> target;
        private final Object lock = new Object();

        private CollectingCollector(List<SeaTunnelRow> target) {
            this.target = target;
        }

        @Override
        public void collect(SeaTunnelRow record) {
            target.add(record);
        }

        @Override
        public Object getCheckpointLock() {
            return lock;
        }
    }
}
