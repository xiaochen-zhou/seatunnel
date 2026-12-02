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

package org.apache.seatunnel.connectors.seatunnel.paimon.sink.commit;

import org.apache.seatunnel.api.common.JobContext;
import org.apache.seatunnel.api.common.metrics.MetricsContext;
import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.event.EventListener;
import org.apache.seatunnel.api.sink.SinkWriter;
import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.catalog.PhysicalColumn;
import org.apache.seatunnel.api.table.catalog.PrimaryKey;
import org.apache.seatunnel.api.table.catalog.TableIdentifier;
import org.apache.seatunnel.api.table.catalog.TablePath;
import org.apache.seatunnel.api.table.catalog.TableSchema;
import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.common.constants.JobMode;
import org.apache.seatunnel.connectors.seatunnel.paimon.catalog.PaimonCatalog;
import org.apache.seatunnel.connectors.seatunnel.paimon.config.PaimonHadoopConfiguration;
import org.apache.seatunnel.connectors.seatunnel.paimon.config.PaimonSinkConfig;
import org.apache.seatunnel.connectors.seatunnel.paimon.exception.PaimonConnectorException;
import org.apache.seatunnel.connectors.seatunnel.paimon.sink.PaimonSinkWriter;
import org.apache.seatunnel.connectors.seatunnel.paimon.sink.bucket.PaimonBucketAssignerFactory;
import org.apache.seatunnel.connectors.seatunnel.paimon.sink.state.PaimonSinkState;

import org.apache.paimon.Snapshot;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.io.CompactIncrement;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.io.DataIncrement;
import org.apache.paimon.manifest.FileSource;
import org.apache.paimon.reader.RecordReader;
import org.apache.paimon.stats.SimpleStats;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.sink.CommitMessage;
import org.apache.paimon.table.sink.CommitMessageImpl;
import org.apache.paimon.table.sink.TableCommitImpl;
import org.apache.paimon.table.source.ReadBuilder;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.api.io.TempDir;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class PaimonAggregatedCommitterTest {

    @Mock private FileStoreTable mockTable;
    @Mock private TableCommitImpl mockTableCommit;

    @Test
    void testCombineEmptyOrNullDoesNotThrowAndSkipsCommit() throws Exception {
        PaimonAggregatedCommitter committer =
                new PaimonAggregatedCommitter(mockTable, new PaimonHadoopConfiguration());

        PaimonAggregatedCommitInfo emptyFromList = committer.combine(Collections.emptyList());
        PaimonAggregatedCommitInfo emptyFromNull = committer.combine(null);

        assertNotNull(emptyFromList);
        assertTrue(emptyFromList.getCommittablesMap().isEmpty());
        assertNull(emptyFromList.getCommitUser());
        assertNotNull(emptyFromNull);
        assertTrue(emptyFromNull.getCommittablesMap().isEmpty());
        assertNull(emptyFromNull.getCommitUser());

        assertTrue(committer.commit(Arrays.asList(emptyFromList, emptyFromNull)).isEmpty());
        assertTrue(committer.restoreCommit(Arrays.asList(emptyFromList, emptyFromNull)).isEmpty());
        committer.abort(Arrays.asList(emptyFromList, emptyFromNull));

        verify(mockTable, never()).newCommit(anyString());
    }

    @Test
    void testCommitSkipsWhenAllWorkersProducedNoMessages() throws Exception {
        PaimonAggregatedCommitter committer =
                new PaimonAggregatedCommitter(mockTable, new PaimonHadoopConfiguration());

        PaimonAggregatedCommitInfo aggregated =
                committer.combine(
                        Arrays.asList(
                                new PaimonCommitInfo(Collections.emptyList(), 2L, "user-1"),
                                new PaimonCommitInfo(null, 2L, "user-1")));

        committer.commit(Collections.singletonList(aggregated));
        committer.restoreCommit(Collections.singletonList(aggregated));

        verify(mockTable, never()).newCommit(anyString());
    }

    @Test
    void testCommitMergesAllWorkersIntoSingleCall() throws Exception {
        when(mockTable.newCommit("user-1")).thenReturn(mockTableCommit);
        when(mockTableCommit.filterAndCommit(anyMap())).thenReturn(1);

        PaimonAggregatedCommitter committer =
                new PaimonAggregatedCommitter(mockTable, new PaimonHadoopConfiguration());

        CommitMessage m0 = dummyMessage("w0");
        CommitMessage m1 = dummyMessage("w1");
        CommitMessage m2 = dummyMessage("w2");

        PaimonAggregatedCommitInfo aggregated =
                committer.combine(
                        Arrays.asList(
                                new PaimonCommitInfo(Collections.singletonList(m0), 1L, "user-1"),
                                new PaimonCommitInfo(Collections.singletonList(m1), 1L, "user-1"),
                                new PaimonCommitInfo(Collections.singletonList(m2), 1L, "user-1")));

        committer.commit(Collections.singletonList(aggregated));

        @SuppressWarnings("unchecked")
        ArgumentCaptor<Map<Long, List<CommitMessage>>> captor = ArgumentCaptor.forClass(Map.class);
        verify(mockTable, times(1)).newCommit("user-1");
        verify(mockTableCommit, times(1)).filterAndCommit(captor.capture());
        verify(mockTableCommit, times(1)).close();

        Map<Long, List<CommitMessage>> committed = captor.getValue();
        assertEquals(1, committed.size());
        assertEquals(Arrays.asList(m0, m1, m2), committed.get(1L));
    }

    @Test
    void testRestoreCommitMergesDuplicateCheckpointIdAcrossInfos() throws Exception {
        when(mockTable.newCommit("user-1")).thenReturn(mockTableCommit);
        when(mockTableCommit.filterAndCommit(anyMap())).thenReturn(1);

        PaimonAggregatedCommitter committer =
                new PaimonAggregatedCommitter(mockTable, new PaimonHadoopConfiguration());

        CommitMessage m0 = dummyMessage("part-0");
        CommitMessage m1 = dummyMessage("part-1");

        PaimonAggregatedCommitInfo info1 =
                new PaimonAggregatedCommitInfo(
                        Collections.singletonMap(5L, Collections.singletonList(m0)), "user-1");
        PaimonAggregatedCommitInfo info2 =
                new PaimonAggregatedCommitInfo(
                        Collections.singletonMap(5L, Collections.singletonList(m1)), "user-1");

        committer.restoreCommit(Arrays.asList(info1, info2));

        @SuppressWarnings("unchecked")
        ArgumentCaptor<Map<Long, List<CommitMessage>>> captor = ArgumentCaptor.forClass(Map.class);
        verify(mockTable, times(1)).newCommit("user-1");
        verify(mockTableCommit, times(1)).filterAndCommit(captor.capture());
        verify(mockTableCommit, times(1)).close();

        assertEquals(Arrays.asList(m0, m1), captor.getValue().get(5L));
    }

    @Test
    void testAbortMergesDuplicateCheckpointIdAcrossInfos() throws Exception {
        when(mockTable.newCommit("user-1")).thenReturn(mockTableCommit);

        PaimonAggregatedCommitter committer =
                new PaimonAggregatedCommitter(mockTable, new PaimonHadoopConfiguration());

        CommitMessage m0 = dummyMessage("abort-0");
        CommitMessage m1 = dummyMessage("abort-1");

        PaimonAggregatedCommitInfo info1 =
                new PaimonAggregatedCommitInfo(
                        Collections.singletonMap(5L, Collections.singletonList(m0)), "user-1");
        PaimonAggregatedCommitInfo info2 =
                new PaimonAggregatedCommitInfo(
                        Collections.singletonMap(5L, Collections.singletonList(m1)), "user-1");

        committer.abort(Arrays.asList(info1, info2));

        @SuppressWarnings("unchecked")
        ArgumentCaptor<List<CommitMessage>> captor = ArgumentCaptor.forClass(List.class);
        verify(mockTableCommit, times(1)).abort(captor.capture());
        verify(mockTableCommit, times(1)).close();
        assertEquals(Arrays.asList(m0, m1), captor.getValue());
    }

    @Test
    void testRestoreCommitPropagatesException() throws Exception {
        when(mockTable.newCommit("user-1")).thenReturn(mockTableCommit);
        doThrow(new RuntimeException("simulated commit failure"))
                .when(mockTableCommit)
                .filterAndCommit(anyMap());

        PaimonAggregatedCommitter committer =
                new PaimonAggregatedCommitter(mockTable, new PaimonHadoopConfiguration());

        PaimonAggregatedCommitInfo aggregated =
                committer.combine(
                        Collections.singletonList(
                                new PaimonCommitInfo(
                                        Collections.singletonList(dummyMessage("err")),
                                        5L,
                                        "user-1")));

        assertThrows(
                PaimonConnectorException.class,
                () -> committer.restoreCommit(Collections.singletonList(aggregated)));

        verify(mockTableCommit, times(1)).filterAndCommit(any());
        verify(mockTableCommit, times(1)).close();
    }

    /**
     * End-to-end verification against a real local Paimon FileStoreTable:
     *
     * <ol>
     *   <li>Two parallel writers prepare Checkpoint #5 (not yet committed to Paimon).
     *   <li>Restoring both writers from non-empty PaimonSinkState creates 0 snapshots.
     *   <li>PaimonAggregatedCommitter.restoreCommit() commits both workers' files atomically in a
     *       single snapshot with zero data loss.
     *   <li>Repeating PaimonAggregatedCommitter.restoreCommit() on the already-committed checkpoint
     *       idempotently skips it without creating another snapshot or duplicating files.
     * </ol>
     */
    @Test
    void testRestoreCommitAtomicAndIdempotentOnRealPaimonTable(@TempDir Path tempDir)
            throws Exception {
        String dbName = "test_db";
        String tableName = "test_atomic_restore";
        Map<String, Object> properties = new HashMap<>();
        properties.put("warehouse", tempDir.toUri().toString());
        properties.put("plugin_name", "Paimon");
        properties.put("database", dbName);
        properties.put("table", tableName);
        Map<String, String> writeProps = new HashMap<>();
        writeProps.put("bucket", "2");
        writeProps.put("write-only", "true");
        properties.put("paimon.table.write-props", writeProps);

        ReadonlyConfig readonlyConfig = ReadonlyConfig.fromMap(properties);
        TablePath tablePath = TablePath.of(dbName, tableName);

        TableSchema schema =
                TableSchema.builder()
                        .column(
                                PhysicalColumn.of(
                                        "id", BasicType.LONG_TYPE, (Long) null, false, null, null))
                        .column(
                                PhysicalColumn.of(
                                        "val",
                                        BasicType.STRING_TYPE,
                                        (Long) null,
                                        true,
                                        null,
                                        null))
                        .primaryKey(PrimaryKey.of("pk_id", Collections.singletonList("id")))
                        .build();

        CatalogTable catalogTable =
                CatalogTable.of(
                        TableIdentifier.of("paimon_catalog", dbName, tableName),
                        schema,
                        new HashMap<>(),
                        new ArrayList<>(),
                        "test table");

        JobContext jobContext = new JobContext();
        jobContext.setJobMode(JobMode.STREAMING);
        String commitUser = UUID.randomUUID().toString();

        try (PaimonCatalog catalog = new PaimonCatalog("paimon_catalog", readonlyConfig)) {
            catalog.open();
            catalog.createDatabase(tablePath, false);
            catalog.createTable(tablePath, catalogTable, false);

            FileStoreTable realTable = (FileStoreTable) catalog.getPaimonTable(tablePath);

            // Step 1: Two parallel writers flush Checkpoint #5 (uncommitted).
            PaimonCommitInfo commitInfo0;
            PaimonCommitInfo commitInfo1;
            PaimonSinkWriter writer0 =
                    createWriter(
                            0,
                            2,
                            readonlyConfig,
                            catalogTable,
                            realTable,
                            commitUser,
                            Collections.emptyList(),
                            jobContext);
            PaimonSinkWriter writer1 =
                    createWriter(
                            1,
                            2,
                            readonlyConfig,
                            catalogTable,
                            realTable,
                            commitUser,
                            Collections.emptyList(),
                            jobContext);
            try {
                writer0.write(new SeaTunnelRow(new Object[] {1L, "w0-row1"}));
                writer0.write(new SeaTunnelRow(new Object[] {2L, "w0-row2"}));
                writer1.write(new SeaTunnelRow(new Object[] {3L, "w1-row3"}));
                writer1.write(new SeaTunnelRow(new Object[] {4L, "w1-row4"}));
                commitInfo0 = writer0.prepareCommit(5L).get();
                commitInfo1 = writer1.prepareCommit(5L).get();
            } finally {
                writer0.close();
                writer1.close();
            }

            // Step 2: Restoring both writers from non-empty states must NOT commit.
            PaimonSinkState state0 =
                    new PaimonSinkState(commitInfo0.getCommittables(), commitUser, 5L);
            PaimonSinkState state1 =
                    new PaimonSinkState(commitInfo1.getCommittables(), commitUser, 5L);
            PaimonSinkWriter restored0 =
                    createWriter(
                            0,
                            2,
                            readonlyConfig,
                            catalogTable,
                            realTable,
                            commitUser,
                            Collections.singletonList(state0),
                            jobContext);
            PaimonSinkWriter restored1 =
                    createWriter(
                            1,
                            2,
                            readonlyConfig,
                            catalogTable,
                            realTable,
                            commitUser,
                            Collections.singletonList(state1),
                            jobContext);
            try {
                assertNull(
                        realTable.snapshotManager().latestSnapshotId(),
                        "Writer restore must not commit before AggregatedCommitter.restoreCommit()");
            } finally {
                restored0.close();
                restored1.close();
            }

            // Step 3: AggregatedCommitter.restoreCommit() commits Checkpoint #5 in ONE snapshot.
            PaimonAggregatedCommitter committer =
                    new PaimonAggregatedCommitter(realTable, new PaimonHadoopConfiguration());
            PaimonAggregatedCommitInfo aggregated =
                    committer.combine(Arrays.asList(commitInfo0, commitInfo1));

            committer.restoreCommit(Collections.singletonList(aggregated));

            Long snapshotAfterFirstRestore = realTable.snapshotManager().latestSnapshotId();
            assertEquals(1L, snapshotAfterFirstRestore);
            Snapshot snapshot = realTable.snapshotManager().snapshot(snapshotAfterFirstRestore);
            assertEquals(5L, snapshot.commitIdentifier());
            assertEquals(commitUser, snapshot.commitUser());
            assertEquals(new HashSet<>(Arrays.asList(1L, 2L, 3L, 4L)), readIdsFromTable(realTable));

            // Step 4: Replaying restoreCommit() on the already-committed checkpoint skips cleanly.
            committer.restoreCommit(Collections.singletonList(aggregated));

            assertEquals(
                    1L,
                    realTable.snapshotManager().latestSnapshotId(),
                    "Already-committed checkpoint must be skipped idempotently");
            assertEquals(new HashSet<>(Arrays.asList(1L, 2L, 3L, 4L)), readIdsFromTable(realTable));
        }
    }

    private Set<Long> readIdsFromTable(FileStoreTable table) throws Exception {
        ReadBuilder readBuilder = table.newReadBuilder();
        Set<Long> ids = new HashSet<>();
        try (RecordReader<InternalRow> reader =
                readBuilder.newRead().createReader(readBuilder.newScan().plan())) {
            reader.forEachRemaining(row -> ids.add(row.getLong(0)));
        }
        return ids;
    }

    private PaimonSinkWriter createWriter(
            int subtaskIndex,
            int parallelism,
            ReadonlyConfig readonlyConfig,
            CatalogTable catalogTable,
            FileStoreTable table,
            String commitUser,
            List<PaimonSinkState> states,
            JobContext jobContext) {
        SinkWriter.Context context =
                new SinkWriter.Context() {
                    @Override
                    public int getIndexOfSubtask() {
                        return subtaskIndex;
                    }

                    @Override
                    public int getNumberOfParallelSubtasks() {
                        return parallelism;
                    }

                    @Override
                    public MetricsContext getMetricsContext() {
                        return null;
                    }

                    @Override
                    public EventListener getEventListener() {
                        return null;
                    }
                };
        return new PaimonSinkWriter(
                context,
                readonlyConfig,
                catalogTable,
                table,
                commitUser,
                states,
                jobContext,
                new PaimonSinkConfig(readonlyConfig),
                new PaimonHadoopConfiguration(),
                new PaimonBucketAssignerFactory());
    }

    private CommitMessageImpl dummyMessage(String prefix) {
        DataFileMeta file =
                DataFileMeta.forAppend(
                        prefix + ".parquet",
                        128L,
                        10L,
                        SimpleStats.EMPTY_STATS,
                        1L,
                        10L,
                        0L,
                        Collections.emptyList(),
                        null,
                        FileSource.APPEND,
                        Collections.emptyList(),
                        null);
        return new CommitMessageImpl(
                BinaryRow.EMPTY_ROW,
                0,
                2,
                new DataIncrement(
                        Collections.singletonList(file),
                        Collections.emptyList(),
                        Collections.emptyList()),
                CompactIncrement.emptyIncrement());
    }
}
