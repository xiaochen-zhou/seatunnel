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

import org.apache.seatunnel.api.common.metrics.MetricsContext;
import org.apache.seatunnel.api.event.EventListener;
import org.apache.seatunnel.api.source.SourceEvent;
import org.apache.seatunnel.api.source.SourceSplitEnumerator;
import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.api.table.type.SeaTunnelDataType;
import org.apache.seatunnel.api.table.type.SeaTunnelRowType;
import org.apache.seatunnel.connectors.cdc.base.config.JdbcSourceConfig;
import org.apache.seatunnel.connectors.cdc.base.config.StartupConfig;
import org.apache.seatunnel.connectors.cdc.base.config.StopConfig;
import org.apache.seatunnel.connectors.cdc.base.dialect.DataSourceDialect;
import org.apache.seatunnel.connectors.cdc.base.option.StartupMode;
import org.apache.seatunnel.connectors.cdc.base.option.StopMode;
import org.apache.seatunnel.connectors.cdc.base.source.enumerator.HybridSplitAssigner;
import org.apache.seatunnel.connectors.cdc.base.source.enumerator.IncrementalSplitAssigner;
import org.apache.seatunnel.connectors.cdc.base.source.enumerator.SnapshotOnlySplitAssigner;
import org.apache.seatunnel.connectors.cdc.base.source.enumerator.SplitAssigner;
import org.apache.seatunnel.connectors.cdc.base.source.enumerator.splitter.ChunkSplitter;
import org.apache.seatunnel.connectors.cdc.base.source.event.SnapshotSplitWatermark;
import org.apache.seatunnel.connectors.cdc.base.source.offset.Offset;
import org.apache.seatunnel.connectors.cdc.base.source.offset.OffsetFactory;
import org.apache.seatunnel.connectors.cdc.base.source.reader.external.FetchTask;
import org.apache.seatunnel.connectors.cdc.base.source.split.SnapshotSplit;
import org.apache.seatunnel.connectors.cdc.base.source.split.SourceSplitBase;
import org.apache.seatunnel.connectors.seatunnel.cdc.mysql.config.MySqlSourceConfig;
import org.apache.seatunnel.connectors.seatunnel.cdc.mysql.source.offset.BinlogOffset;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import io.debezium.relational.TableId;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.stream.Collectors;

public class MultiInstanceMySqlEnumeratorTest {

    private static final TableId SHARED_TABLE = TableId.parse("order_db.t_order");
    private static final SeaTunnelRowType SPLIT_KEY_TYPE =
            new SeaTunnelRowType(
                    new String[] {"id"}, new SeaTunnelDataType<?>[] {BasicType.LONG_TYPE});

    @Test
    public void testSingleParallelismThreeInstancesTransitionWithoutStarvation() throws Exception {
        RecordingEnumeratorContext ctx = new RecordingEnumeratorContext(1);
        ctx.registerReader(0);

        LinkedHashMap<String, SplitAssigner> assigners = new LinkedHashMap<>();
        assigners.put("inst0", createHybridAssigner(1, 1, 1));
        assigners.put("inst1", createHybridAssigner(1, 1, 2));
        assigners.put("inst2", createHybridAssigner(1, 1, 1));

        MultiInstanceMySqlEnumerator enumerator = new MultiInstanceMySqlEnumerator(ctx, assigners);
        enumerator.open();
        enumerator.run();

        // Simulate reader-0 draining all snapshot splits one by one.
        int snapshotSplitsProcessed = 0;
        enumerator.handleSplitRequest(0);
        while (true) {
            List<MultiInstanceSourceSplit> snapshots =
                    ctx.drainAssigned(0).stream()
                            .filter(MultiInstanceSourceSplit::isSnapshotSplit)
                            .collect(Collectors.toList());
            if (snapshots.isEmpty()) {
                break;
            }
            for (MultiInstanceSourceSplit snap : snapshots) {
                snapshotSplitsProcessed++;
                SnapshotSplitWatermark wm =
                        new SnapshotSplitWatermark(
                                snap.asSnapshotSplit().splitId(),
                                new BinlogOffset("mysql-bin.000001", 10L),
                                new BinlogOffset("mysql-bin.000001", 20L));
                enumerator.handleSourceEvent(
                        0,
                        new MultiInstanceCompletedSnapshotSplitsReportEvent(
                                snap.getInstanceId(), Collections.singletonList(wm)));
                enumerator.handleSplitRequest(0);
            }
        }

        Assertions.assertEquals(4, snapshotSplitsProcessed);
        List<MultiInstanceSourceSplit> incSplits =
                ctx.allAssigned(0).stream()
                        .filter(MultiInstanceSourceSplit::isIncrementalSplit)
                        .collect(Collectors.toList());
        Assertions.assertEquals(3, incSplits.size());
        Assertions.assertEquals(
                new HashSet<>(Arrays.asList("inst0", "inst1", "inst2")),
                incSplits.stream()
                        .map(MultiInstanceSourceSplit::getInstanceId)
                        .collect(Collectors.toSet()));
        Assertions.assertTrue(ctx.noMoreSplitsReaders.contains(0));
    }

    @Test
    public void testMultiParallelismFastInstanceEntersIncrementalWhileSlowStillSnapshotting()
            throws Exception {
        RecordingEnumeratorContext ctx = new RecordingEnumeratorContext(2);
        ctx.registerReader(0);
        ctx.registerReader(1);

        LinkedHashMap<String, SplitAssigner> assigners = new LinkedHashMap<>();
        assigners.put("fast", createHybridAssigner(2, 1, 1));
        assigners.put("slow1", createHybridAssigner(2, 1, 2));
        assigners.put("slow2", createHybridAssigner(2, 1, 2));

        MultiInstanceMySqlEnumerator enumerator = new MultiInstanceMySqlEnumerator(ctx, assigners);
        enumerator.open();
        enumerator.run();

        // Readers 0 and 1 each pull 1 snapshot split (round-robin: fast -> reader0, slow1 ->
        // reader1)
        enumerator.handleSplitRequest(0);
        enumerator.handleSplitRequest(1);

        MultiInstanceSourceSplit fastSnap = ctx.drainAssigned(0).get(0);
        Assertions.assertEquals("fast", fastSnap.getInstanceId());
        Assertions.assertTrue(fastSnap.isSnapshotSplit());

        // Fast instance finishes its only snapshot split; slow1 is still running on reader 1.
        enumerator.handleSourceEvent(
                0,
                new MultiInstanceCompletedSnapshotSplitsReportEvent(
                        "fast",
                        Collections.singletonList(
                                new SnapshotSplitWatermark(
                                        fastSnap.asSnapshotSplit().splitId(),
                                        new BinlogOffset("bin.000001", 10L),
                                        new BinlogOffset("bin.000001", 20L)))));
        // Reader 0 immediately gets another snapshot split from slow2 (now BOTH readers are busy).
        enumerator.handleSplitRequest(0);
        Assertions.assertEquals(1, ctx.drainAssigned(0).size());

        // Checkpoint completes -> fast instance MUST immediately push its IncrementalSplit even
        // though readersAwaitingSplit is empty!
        enumerator.snapshotState(1L);
        enumerator.notifyCheckpointComplete(1L);

        List<MultiInstanceSourceSplit> allIncSoFar = new ArrayList<>();
        allIncSoFar.addAll(
                ctx.allAssigned(0).stream()
                        .filter(MultiInstanceSourceSplit::isIncrementalSplit)
                        .collect(Collectors.toList()));
        allIncSoFar.addAll(
                ctx.allAssigned(1).stream()
                        .filter(MultiInstanceSourceSplit::isIncrementalSplit)
                        .collect(Collectors.toList()));
        Assertions.assertEquals(1, allIncSoFar.size());
        Assertions.assertEquals("fast", allIncSoFar.get(0).getInstanceId());
        Assertions.assertTrue(ctx.noMoreSplitsReaders.isEmpty());
    }

    @Test
    public void testPureIncrementalModeBalancesFourInstancesAcrossTwoReaders() throws Exception {
        RecordingEnumeratorContext ctx = new RecordingEnumeratorContext(2);
        ctx.registerReader(0);
        ctx.registerReader(1);

        LinkedHashMap<String, SplitAssigner> assigners = new LinkedHashMap<>();
        for (int i = 0; i < 4; i++) {
            assigners.put("inst-" + i, createIncrementalOnlyAssigner(1));
        }

        MultiInstanceMySqlEnumerator enumerator = new MultiInstanceMySqlEnumerator(ctx, assigners);
        enumerator.open();
        enumerator.run();

        Assertions.assertEquals(2, ctx.allAssigned(0).size());
        Assertions.assertEquals(2, ctx.allAssigned(1).size());

        enumerator.handleSplitRequest(0);
        enumerator.handleSplitRequest(1);
        Assertions.assertEquals(new HashSet<>(Arrays.asList(0, 1)), ctx.noMoreSplitsReaders);
    }

    @Test
    public void testSnapshotOnlyBoundedModeSignalsIdleReadersAfterAllSplitsFinish()
            throws Exception {
        RecordingEnumeratorContext ctx = new RecordingEnumeratorContext(3);
        ctx.registerReader(0);
        ctx.registerReader(1);
        ctx.registerReader(2);

        LinkedHashMap<String, SplitAssigner> assigners = new LinkedHashMap<>();
        assigners.put("inst0", createSnapshotOnlyAssigner(3, 1));
        assigners.put("inst1", createSnapshotOnlyAssigner(3, 1));

        MultiInstanceMySqlEnumerator enumerator = new MultiInstanceMySqlEnumerator(ctx, assigners);
        enumerator.open();
        enumerator.run();

        enumerator.handleSplitRequest(0);
        enumerator.handleSplitRequest(1);
        enumerator.handleSplitRequest(2);

        // Reader 2 got no split, but must NOT receive NoMoreSplits while splits on 0 & 1 are active
        Assertions.assertTrue(ctx.noMoreSplitsReaders.isEmpty());

        MultiInstanceSourceSplit s0 = ctx.drainAssigned(0).get(0);
        MultiInstanceSourceSplit s1 = ctx.drainAssigned(1).get(0);

        enumerator.handleSourceEvent(
                0,
                new MultiInstanceCompletedSnapshotSplitsReportEvent(
                        s0.getInstanceId(),
                        Collections.singletonList(
                                new SnapshotSplitWatermark(
                                        s0.asSnapshotSplit().splitId(),
                                        new BinlogOffset("bin.1", 1L),
                                        new BinlogOffset("bin.1", 2L)))));
        enumerator.handleSplitRequest(0);
        Assertions.assertTrue(ctx.noMoreSplitsReaders.isEmpty());

        enumerator.handleSourceEvent(
                1,
                new MultiInstanceCompletedSnapshotSplitsReportEvent(
                        s1.getInstanceId(),
                        Collections.singletonList(
                                new SnapshotSplitWatermark(
                                        s1.asSnapshotSplit().splitId(),
                                        new BinlogOffset("bin.2", 1L),
                                        new BinlogOffset("bin.2", 2L)))));
        enumerator.handleSplitRequest(1);

        Assertions.assertEquals(new HashSet<>(Arrays.asList(0, 1, 2)), ctx.noMoreSplitsReaders);
    }

    @Test
    public void testAddSplitsBackRebalancesAndSkipsRemovedInstance() throws Exception {
        RecordingEnumeratorContext ctx = new RecordingEnumeratorContext(2);
        ctx.registerReader(0);
        ctx.registerReader(1);

        LinkedHashMap<String, SplitAssigner> assigners = new LinkedHashMap<>();
        assigners.put("inst0", createIncrementalOnlyAssigner(1));
        assigners.put("inst1", createIncrementalOnlyAssigner(1));

        MultiInstanceMySqlEnumerator enumerator = new MultiInstanceMySqlEnumerator(ctx, assigners);
        enumerator.open();
        enumerator.run();

        List<MultiInstanceSourceSplit> reader0Splits = new ArrayList<>(ctx.drainAssigned(0));
        Assertions.assertEquals(1, reader0Splits.size());
        Assertions.assertEquals(1, ctx.drainAssigned(1).size());

        // Snapshot state preserves both instances
        MultiInstancePendingSplitsState state = enumerator.snapshotState(1L);
        Assertions.assertEquals(
                new HashSet<>(Arrays.asList("inst0", "inst1")), state.getInstanceStates().keySet());

        // Simulate failover returning reader0's split plus a stale split from a removed instance
        List<MultiInstanceSourceSplit> back = new ArrayList<>(reader0Splits);
        back.add(
                new MultiInstanceSourceSplit(
                        "removed-inst",
                        new SnapshotSplit("removed:0", SHARED_TABLE, SPLIT_KEY_TYPE, null, null)));
        enumerator.addSplitsBack(back, 0);

        // The returned incremental split should be reassigned cleanly without throwing on
        // removed-inst
        int totalReassigned = ctx.drainAssigned(0).size() + ctx.drainAssigned(1).size();
        Assertions.assertEquals(1, totalReassigned);
    }

    private static HybridSplitAssigner<JdbcSourceConfig> createHybridAssigner(
            int parallelism, int incParallelism, int splitCount) {
        JdbcSourceConfig config = dummyConfig(StartupMode.INITIAL, StopMode.NEVER);
        SplitAssigner.Context<JdbcSourceConfig> context =
                new SplitAssigner.Context<>(
                        config,
                        new HashSet<>(Collections.singletonList(SHARED_TABLE)),
                        new HashMap<>(),
                        new HashMap<>());
        return new HybridSplitAssigner<>(
                context,
                parallelism,
                incParallelism,
                Collections.singletonList(SHARED_TABLE),
                false,
                new FakeDialect(splitCount),
                new FakeOffsetFactory());
    }

    private static IncrementalSplitAssigner<JdbcSourceConfig> createIncrementalOnlyAssigner(
            int incParallelism) {
        JdbcSourceConfig config = dummyConfig(StartupMode.LATEST, StopMode.NEVER);
        SplitAssigner.Context<JdbcSourceConfig> context =
                new SplitAssigner.Context<>(
                        config,
                        new HashSet<>(Collections.singletonList(SHARED_TABLE)),
                        new HashMap<>(),
                        new HashMap<>());
        return new IncrementalSplitAssigner<>(context, incParallelism, new FakeOffsetFactory());
    }

    private static SnapshotOnlySplitAssigner<JdbcSourceConfig> createSnapshotOnlyAssigner(
            int parallelism, int splitCount) {
        JdbcSourceConfig config = dummyConfig(StartupMode.SNAPSHOT_ONLY, StopMode.NEVER);
        SplitAssigner.Context<JdbcSourceConfig> context =
                new SplitAssigner.Context<>(
                        config,
                        new HashSet<>(Collections.singletonList(SHARED_TABLE)),
                        new HashMap<>(),
                        new HashMap<>());
        return new SnapshotOnlySplitAssigner<>(
                context,
                parallelism,
                Collections.singletonList(SHARED_TABLE),
                false,
                new FakeDialect(splitCount));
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

    private static final class FakeDialect implements DataSourceDialect<JdbcSourceConfig> {
        private static final long serialVersionUID = 1L;
        private final int splitCount;

        private FakeDialect(int splitCount) {
            this.splitCount = splitCount;
        }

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
            return tableId -> {
                List<SnapshotSplit> splits = new ArrayList<>();
                for (int i = 0; i < splitCount; i++) {
                    splits.add(
                            new SnapshotSplit(
                                    tableId + ":" + i, tableId, SPLIT_KEY_TYPE, null, null));
                }
                return splits;
            };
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

    private static final class FakeOffsetFactory extends OffsetFactory {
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
            return new BinlogOffset("bin.latest", 100L);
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

    private static final class RecordingEnumeratorContext
            implements SourceSplitEnumerator.Context<MultiInstanceSourceSplit> {
        private final int parallelism;
        private final Set<Integer> registered = new HashSet<>();
        private final Map<Integer, List<MultiInstanceSourceSplit>> allAssigned = new HashMap<>();
        private final Map<Integer, List<MultiInstanceSourceSplit>> pendingAssigned =
                new HashMap<>();
        private final Set<Integer> noMoreSplitsReaders = new HashSet<>();
        private final List<SourceEvent> sentEvents = new ArrayList<>();

        private RecordingEnumeratorContext(int parallelism) {
            this.parallelism = parallelism;
        }

        void registerReader(int subtaskId) {
            registered.add(subtaskId);
        }

        List<MultiInstanceSourceSplit> drainAssigned(int subtaskId) {
            List<MultiInstanceSourceSplit> list =
                    pendingAssigned.getOrDefault(subtaskId, Collections.emptyList());
            List<MultiInstanceSourceSplit> copy = new ArrayList<>(list);
            list.clear();
            return copy;
        }

        List<MultiInstanceSourceSplit> allAssigned(int subtaskId) {
            return allAssigned.getOrDefault(subtaskId, Collections.emptyList());
        }

        @Override
        public int currentParallelism() {
            return parallelism;
        }

        @Override
        public Set<Integer> registeredReaders() {
            return Collections.unmodifiableSet(registered);
        }

        @Override
        public void assignSplit(int subtaskId, List<MultiInstanceSourceSplit> splits) {
            allAssigned.computeIfAbsent(subtaskId, k -> new ArrayList<>()).addAll(splits);
            pendingAssigned.computeIfAbsent(subtaskId, k -> new ArrayList<>()).addAll(splits);
        }

        @Override
        public void signalNoMoreSplits(int subtask) {
            noMoreSplitsReaders.add(subtask);
        }

        @Override
        public void sendEventToSourceReader(int subtaskId, SourceEvent event) {
            sentEvents.add(event);
        }

        @Override
        public MetricsContext getMetricsContext() {
            return null;
        }

        @Override
        public EventListener getEventListener() {
            return null;
        }
    }
}
