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

package org.apache.seatunnel.connectors.seatunnel.paimon.sink;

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
import org.apache.seatunnel.api.table.type.RowKind;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.common.constants.JobMode;
import org.apache.seatunnel.connectors.seatunnel.paimon.catalog.PaimonCatalog;
import org.apache.seatunnel.connectors.seatunnel.paimon.config.PaimonHadoopConfiguration;
import org.apache.seatunnel.connectors.seatunnel.paimon.config.PaimonSinkConfig;
import org.apache.seatunnel.connectors.seatunnel.paimon.sink.bucket.PaimonBucketAssignerFactory;
import org.apache.seatunnel.connectors.seatunnel.paimon.sink.commit.PaimonAggregatedCommitInfo;
import org.apache.seatunnel.connectors.seatunnel.paimon.sink.commit.PaimonAggregatedCommitter;
import org.apache.seatunnel.connectors.seatunnel.paimon.sink.commit.PaimonCommitInfo;
import org.apache.seatunnel.connectors.seatunnel.paimon.sink.state.PaimonSinkState;

import org.apache.paimon.data.InternalRow;
import org.apache.paimon.reader.RecordReader;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.sink.CommitMessage;
import org.apache.paimon.table.source.ReadBuilder;
import org.apache.paimon.table.source.TableRead;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;

class PaimonSinkWriterTest {

    private static final String CATALOG_NAME = "paimon_catalog";
    private static final String DATABASE_NAME = "test_db";
    private static final String TABLE_NAME = "test_restore_table";

    @TempDir Path tempDir;

    private PaimonCatalog paimonCatalog;
    private ReadonlyConfig readonlyConfig;
    private CatalogTable catalogTable;
    private TablePath tablePath;
    private JobContext jobContext;

    @BeforeEach
    void setUp() {
        Map<String, Object> properties = new HashMap<>();
        properties.put("warehouse", tempDir.toUri().toString());
        properties.put("plugin_name", "Paimon");
        properties.put("database", DATABASE_NAME);
        properties.put("table", TABLE_NAME);
        Map<String, String> writeProps = new HashMap<>();
        writeProps.put("bucket", "2");
        writeProps.put("write-only", "true");
        properties.put("paimon.table.write-props", writeProps);

        readonlyConfig = ReadonlyConfig.fromMap(properties);
        tablePath = TablePath.of(DATABASE_NAME, TABLE_NAME);
        paimonCatalog = new PaimonCatalog(CATALOG_NAME, readonlyConfig);
        paimonCatalog.open();
        paimonCatalog.createDatabase(tablePath, false);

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

        catalogTable =
                CatalogTable.of(
                        TableIdentifier.of(CATALOG_NAME, DATABASE_NAME, TABLE_NAME),
                        schema,
                        new HashMap<>(),
                        new ArrayList<>(),
                        "test table");
        paimonCatalog.createTable(tablePath, catalogTable, false);

        jobContext = new JobContext();
        jobContext.setJobMode(JobMode.STREAMING);
    }

    @AfterEach
    void tearDown() {
        if (paimonCatalog != null) {
            paimonCatalog.close();
        }
    }

    /**
     * Restoring from non-empty PaimonSinkState must not invoke newCommit() or filterAndCommit().
     * The actual re-commit is the sole responsibility of PaimonAggregatedCommitter.restoreCommit().
     */
    @Test
    void testRestoreFromStateDoesNotCommit() throws Exception {
        String commitUser = UUID.randomUUID().toString();
        FileStoreTable realTable = (FileStoreTable) paimonCatalog.getPaimonTable(tablePath);

        List<CommitMessage> preparedMessages;
        PaimonSinkWriter writer =
                createWriter(0, 2, realTable, commitUser, Collections.emptyList());
        try {
            writer.write(new SeaTunnelRow(new Object[] {1L, "a"}));
            Optional<PaimonCommitInfo> commitInfo = writer.prepareCommit(5L);
            assertTrue(commitInfo.isPresent());
            preparedMessages = commitInfo.get().getCommittables();
            assertFalse(preparedMessages.isEmpty());
        } finally {
            writer.close();
        }

        FileStoreTable spyTable = spy(realTable);
        PaimonSinkState legacyStateWithMessages =
                new PaimonSinkState(preparedMessages, commitUser, 5L);

        PaimonSinkWriter restored =
                createWriter(
                        0,
                        2,
                        spyTable,
                        commitUser,
                        Collections.singletonList(legacyStateWithMessages));
        try {
            assertEquals(commitUser, restored.snapshotState(6L).get(0).getCommitUser());
        } finally {
            restored.close();
        }

        verify(spyTable, never()).newCommit(anyString());
        verify(spyTable, never()).newStreamWriteBuilder();
        verify(spyTable, never()).newBatchWriteBuilder();
        assertNull(
                realTable.snapshotManager().latestSnapshotId(),
                "Restoring PaimonSinkWriter must not create any Paimon snapshot");
    }

    @Test
    void testRestoreMultipleWritersDoNotCommitConcurrently() throws Exception {
        String commitUser = UUID.randomUUID().toString();
        FileStoreTable realTable = (FileStoreTable) paimonCatalog.getPaimonTable(tablePath);

        List<CommitMessage> subtask0Messages;
        List<CommitMessage> subtask1Messages;
        PaimonSinkWriter writer0 =
                createWriter(0, 2, realTable, commitUser, Collections.emptyList());
        PaimonSinkWriter writer1 =
                createWriter(1, 2, realTable, commitUser, Collections.emptyList());
        try {
            writer0.write(new SeaTunnelRow(new Object[] {1L, "from-0"}));
            writer1.write(new SeaTunnelRow(new Object[] {2L, "from-1"}));
            subtask0Messages = writer0.prepareCommit(5L).get().getCommittables();
            subtask1Messages = writer1.prepareCommit(5L).get().getCommittables();
        } finally {
            writer0.close();
            writer1.close();
        }

        FileStoreTable spyTable = spy(realTable);
        PaimonSinkState state0 = new PaimonSinkState(subtask0Messages, commitUser, 5L);
        PaimonSinkState state1 = new PaimonSinkState(subtask1Messages, commitUser, 5L);

        PaimonSinkWriter restored0 =
                createWriter(0, 2, spyTable, commitUser, Collections.singletonList(state0));
        PaimonSinkWriter restored1 =
                createWriter(1, 2, spyTable, commitUser, Collections.singletonList(state1));
        try {
            assertEquals(1, restored0.snapshotState(6L).size());
            assertEquals(1, restored1.snapshotState(6L).size());
        } finally {
            restored0.close();
            restored1.close();
        }

        verify(spyTable, never()).newCommit(anyString());
        verify(spyTable, never()).newStreamWriteBuilder();
        verify(spyTable, never()).newBatchWriteBuilder();
        assertNull(realTable.snapshotManager().latestSnapshotId());
    }

    @Test
    void testSnapshotStateDoesNotDuplicateCommitMessages() throws Exception {
        String commitUser = UUID.randomUUID().toString();
        FileStoreTable realTable = (FileStoreTable) paimonCatalog.getPaimonTable(tablePath);

        PaimonSinkWriter writer =
                createWriter(0, 1, realTable, commitUser, Collections.emptyList());
        try {
            writer.write(new SeaTunnelRow(new Object[] {10L, "payload"}));
            Optional<PaimonCommitInfo> commitInfo = writer.prepareCommit(7L);
            assertTrue(commitInfo.isPresent());
            assertEquals(7L, commitInfo.get().getCheckpointId());
            assertEquals(commitUser, commitInfo.get().getCommitUser());
            assertFalse(commitInfo.get().getCommittables().isEmpty());

            List<PaimonSinkState> states = writer.snapshotState(7L);
            assertEquals(1, states.size());
            assertEquals(7L, states.get(0).getCheckpointId());
            assertEquals(commitUser, states.get(0).getCommitUser());
            assertTrue(
                    states.get(0).getCommitTables().isEmpty(),
                    "Writer state should not duplicate CommitMessages owned by AggregatedCommitter");
        } finally {
            writer.close();
        }
    }

    @Test
    void testReopenTableWriteAfterCrossSubtaskSnapshotPreventsSequenceInversion() throws Exception {
        String tableName = "test_seq_inversion_fix";
        Map<String, String> writeProps = new HashMap<>();
        writeProps.put("bucket", "1");
        writeProps.put("write-only", "false");
        writeProps.put("full-compaction.delta-commits", "1");
        TestTableFixture fixture = createCustomTable(tableName, writeProps, Collections.emptyMap());

        String commitUser = UUID.randomUUID().toString();
        PaimonAggregatedCommitter committer =
                new PaimonAggregatedCommitter(fixture.table, new PaimonHadoopConfiguration());
        PaimonSinkWriter writer0 = createWriter(0, 2, fixture, commitUser, Collections.emptyList());
        PaimonSinkWriter writer1 = createWriter(1, 2, fixture, commitUser, Collections.emptyList());
        try {
            // Checkpoint 1 (multi-subtask snapshot into the same bucket 0):
            // subtask 0 exports only 1 row (seq 0), subtask 1 exports 20 rows (seq 0..19)
            writer0.write(new SeaTunnelRow(new Object[] {1L, "snap-0"}));
            for (long id = 2L; id <= 21L; id++) {
                writer1.write(new SeaTunnelRow(new Object[] {id, id == 21L ? "21" : "snap-1"}));
            }
            PaimonCommitInfo ci0 = writer0.prepareCommit(1L).get();
            PaimonCommitInfo ci1 = writer1.prepareCommit(1L).get();
            PaimonAggregatedCommitInfo agg1 = committer.combine(java.util.Arrays.asList(ci0, ci1));
            committer.commit(Collections.singletonList(agg1));

            // Checkpoint 2 (CDC incremental on subtask 0 only):
            // Without reopening TableWrite, subtask 0 would emit seq 1 < 19 and lose to stale "21".
            SeaTunnelRow updateRow = new SeaTunnelRow(new Object[] {21L, "00"});
            updateRow.setRowKind(RowKind.UPDATE_AFTER);
            writer0.write(updateRow);
            assertEquals(
                    1,
                    writer0.getTableWriteReopenCount(),
                    "Subtask 0 must reopen TableWrite once after observing subtask 1's snapshot commit");

            PaimonCommitInfo ci2 = writer0.prepareCommit(2L).get();
            committer.commit(
                    Collections.singletonList(committer.combine(Collections.singletonList(ci2))));

            Map<Long, String> afterCp2 = readTableRows(fixture.table);
            assertEquals(21, afterCp2.size());
            assertEquals(
                    "00",
                    afterCp2.get(21L),
                    "Incremental update on subtask 0 must override subtask 1's snapshot value");

            // Checkpoint 3 & 4 (steady-state single-writer incremental with full-compaction=1):
            // Must NOT reopen again even when subtask 0 produces its own COMPACT snapshots.
            SeaTunnelRow updateRow2 = new SeaTunnelRow(new Object[] {21L, "01"});
            updateRow2.setRowKind(RowKind.UPDATE_AFTER);
            writer0.write(updateRow2);
            assertEquals(
                    1,
                    writer0.getTableWriteReopenCount(),
                    "Steady-state single-writer incremental must not trigger redundant TableWrite reopens");
            PaimonCommitInfo ci3 = writer0.prepareCommit(3L).get();
            committer.commit(
                    Collections.singletonList(committer.combine(Collections.singletonList(ci3))));

            SeaTunnelRow deleteRow = new SeaTunnelRow(new Object[] {2L, "snap-1"});
            deleteRow.setRowKind(RowKind.DELETE);
            writer0.write(deleteRow);
            assertEquals(
                    1,
                    writer0.getTableWriteReopenCount(),
                    "Steady-state single-writer DELETE must not trigger redundant TableWrite reopens");
            PaimonCommitInfo ci4 = writer0.prepareCommit(4L).get();
            committer.commit(
                    Collections.singletonList(committer.combine(Collections.singletonList(ci4))));

            Map<Long, String> afterCp4 = readTableRows(fixture.table);
            assertEquals(20, afterCp4.size());
            assertEquals("01", afterCp4.get(21L));
            assertFalse(afterCp4.containsKey(2L));
        } finally {
            writer0.close();
            writer1.close();
            committer.close();
        }
    }

    @Test
    void testUncommittedCheckpointDoesNotBlockOrReopen() throws Exception {
        String tableName = "test_uncommitted_cp";
        Map<String, String> writeProps = new HashMap<>();
        writeProps.put("bucket", "1");
        writeProps.put("write-only", "true");
        TestTableFixture fixture = createCustomTable(tableName, writeProps, Collections.emptyMap());

        String commitUser = UUID.randomUUID().toString();
        PaimonAggregatedCommitter committer =
                new PaimonAggregatedCommitter(fixture.table, new PaimonHadoopConfiguration());
        PaimonSinkWriter writer0 = createWriter(0, 2, fixture, commitUser, Collections.emptyList());
        try {
            // CP 1 prepared but never committed (simulating aborted/failed CP or in-flight
            // snapshot)
            writer0.write(new SeaTunnelRow(new Object[] {1L, "v1"}));
            writer0.prepareCommit(1L);

            // CP 2 write must proceed immediately without blocking or reopening
            writer0.write(new SeaTunnelRow(new Object[] {2L, "v2"}));
            assertEquals(0, writer0.getTableWriteReopenCount());

            PaimonCommitInfo ci2 = writer0.prepareCommit(2L).get();
            committer.commit(
                    Collections.singletonList(committer.combine(Collections.singletonList(ci2))));

            Map<Long, String> rows = readTableRows(fixture.table);
            assertEquals("v2", rows.get(2L));
        } finally {
            writer0.close();
            committer.close();
        }
    }

    @Test
    void testSingleParallelismDoesNotTrackOrReopen() throws Exception {
        String tableName = "test_single_parallelism";
        Map<String, String> writeProps = new HashMap<>();
        writeProps.put("bucket", "1");
        writeProps.put("write-only", "true");
        TestTableFixture fixture = createCustomTable(tableName, writeProps, Collections.emptyMap());

        String commitUser = UUID.randomUUID().toString();
        PaimonAggregatedCommitter committer =
                new PaimonAggregatedCommitter(fixture.table, new PaimonHadoopConfiguration());
        PaimonSinkWriter writer = createWriter(0, 1, fixture, commitUser, Collections.emptyList());
        try {
            writer.write(new SeaTunnelRow(new Object[] {1L, "v1"}));
            PaimonCommitInfo ci1 = writer.prepareCommit(1L).get();
            committer.commit(
                    Collections.singletonList(committer.combine(Collections.singletonList(ci1))));

            writer.write(new SeaTunnelRow(new Object[] {2L, "v2"}));
            assertEquals(0, writer.getTableWriteReopenCount());
        } finally {
            writer.close();
            committer.close();
        }
    }

    private static final class TestTableFixture {
        final ReadonlyConfig config;
        final CatalogTable catalogTable;
        final FileStoreTable table;

        TestTableFixture(ReadonlyConfig config, CatalogTable catalogTable, FileStoreTable table) {
            this.config = config;
            this.catalogTable = catalogTable;
            this.table = table;
        }
    }

    private TestTableFixture createCustomTable(
            String tableName,
            Map<String, String> writeProps,
            Map<String, String> extraTableOptions) {
        Map<String, Object> properties = new HashMap<>();
        properties.put("warehouse", tempDir.toUri().toString());
        properties.put("plugin_name", "Paimon");
        properties.put("database", DATABASE_NAME);
        properties.put("table", tableName);
        Map<String, String> mergedProps = new HashMap<>(extraTableOptions);
        mergedProps.putAll(writeProps);
        properties.put("paimon.table.write-props", mergedProps);

        ReadonlyConfig cfg = ReadonlyConfig.fromMap(properties);
        TablePath path = TablePath.of(DATABASE_NAME, tableName);
        CatalogTable ct =
                CatalogTable.of(
                        TableIdentifier.of(CATALOG_NAME, DATABASE_NAME, tableName),
                        catalogTable.getTableSchema(),
                        new HashMap<>(),
                        new ArrayList<>(),
                        "test table");
        FileStoreTable table;
        try (PaimonCatalog customCatalog = new PaimonCatalog(CATALOG_NAME, cfg)) {
            customCatalog.open();
            customCatalog.createTable(path, ct, false);
            table = (FileStoreTable) customCatalog.getPaimonTable(path);
        }
        return new TestTableFixture(cfg, ct, table);
    }

    private Map<Long, String> readTableRows(FileStoreTable table) throws Exception {
        ReadBuilder readBuilder = table.newReadBuilder();
        TableRead tableRead = readBuilder.newRead();
        Map<Long, String> result = new HashMap<>();
        try (RecordReader<InternalRow> reader =
                tableRead.createReader(readBuilder.newScan().plan())) {
            reader.forEachRemaining(row -> result.put(row.getLong(0), row.getString(1).toString()));
        }
        return result;
    }

    private PaimonSinkWriter createWriter(
            int subtaskIndex,
            int parallelism,
            TestTableFixture fixture,
            String commitUser,
            List<PaimonSinkState> states) {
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
                fixture.config,
                fixture.catalogTable,
                fixture.table,
                commitUser,
                states,
                jobContext,
                new PaimonSinkConfig(fixture.config),
                new PaimonHadoopConfiguration(),
                new PaimonBucketAssignerFactory());
    }

    private PaimonSinkWriter createWriter(
            int subtaskIndex,
            int parallelism,
            FileStoreTable table,
            String commitUser,
            List<PaimonSinkState> states) {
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
}
