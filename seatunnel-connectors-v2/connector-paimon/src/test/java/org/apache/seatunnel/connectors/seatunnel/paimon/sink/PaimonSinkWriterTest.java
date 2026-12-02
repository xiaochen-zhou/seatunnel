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
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.common.constants.JobMode;
import org.apache.seatunnel.connectors.seatunnel.paimon.catalog.PaimonCatalog;
import org.apache.seatunnel.connectors.seatunnel.paimon.config.PaimonHadoopConfiguration;
import org.apache.seatunnel.connectors.seatunnel.paimon.config.PaimonSinkConfig;
import org.apache.seatunnel.connectors.seatunnel.paimon.sink.bucket.PaimonBucketAssignerFactory;
import org.apache.seatunnel.connectors.seatunnel.paimon.sink.commit.PaimonCommitInfo;
import org.apache.seatunnel.connectors.seatunnel.paimon.sink.state.PaimonSinkState;

import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.sink.CommitMessage;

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
