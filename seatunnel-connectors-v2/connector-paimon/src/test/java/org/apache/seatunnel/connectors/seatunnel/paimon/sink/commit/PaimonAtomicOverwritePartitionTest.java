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
import org.apache.seatunnel.api.sink.DataSaveMode;
import org.apache.seatunnel.api.sink.SaveModeHandler;
import org.apache.seatunnel.api.sink.SchemaSaveMode;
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
import org.apache.seatunnel.connectors.seatunnel.paimon.config.PaimonSinkConfig;
import org.apache.seatunnel.connectors.seatunnel.paimon.exception.PaimonConnectorException;
import org.apache.seatunnel.connectors.seatunnel.paimon.handler.PaimonSaveModeHandler;
import org.apache.seatunnel.connectors.seatunnel.paimon.sink.PaimonSink;
import org.apache.seatunnel.connectors.seatunnel.paimon.sink.PaimonSinkWriter;
import org.apache.seatunnel.connectors.seatunnel.paimon.sink.SupportLoadTable;

import org.apache.paimon.Snapshot;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.reader.RecordReader;
import org.apache.paimon.schema.SchemaChange;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.Table;
import org.apache.paimon.table.sink.BatchTableCommit;
import org.apache.paimon.table.sink.BatchTableWrite;
import org.apache.paimon.table.sink.BatchWriteBuilder;
import org.apache.paimon.table.source.ReadBuilder;
import org.apache.paimon.types.DataTypes;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.io.ObjectStreamClass;
import java.lang.reflect.Field;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

public class PaimonAtomicOverwritePartitionTest {

    private static final String CATALOG_NAME = "paimon_catalog";

    @Test
    public void atomicOverwritePrimaryKeyTableReplacesOnlyTargetPartitionInSingleSnapshot(
            @TempDir Path tempDir) throws Exception {
        String db = "atomic_pk_db";
        String tbl = "atomic_pk_tbl";
        TablePath tablePath = TablePath.of(db, tbl);
        CatalogTable initialCatalogTable =
                createCatalogTable(
                        db, tbl, singlePartitionSchema(true), Collections.singletonList("dt"));

        try (PaimonCatalog catalog = newLocalCatalog(tempDir, db, tbl, false, "id,dt", "dt", "1")) {
            catalog.open();
            catalog.createDatabase(tablePath, false);
            catalog.createTable(tablePath, initialCatalogTable, false);

            // Evolve schema (schemaId: 0 -> 1) and create tag to prove atomic overwrite keeps both
            catalog.alterTable(
                    Identifier.create(db, tbl),
                    SchemaChange.addColumn("extra", DataTypes.STRING()),
                    false);

            FileStoreTable table = (FileStoreTable) catalog.getPaimonTable(tablePath);
            writeBatchRows(
                    table,
                    Arrays.asList(
                            GenericRow.of(
                                    1L,
                                    BinaryString.fromString("keep"),
                                    BinaryString.fromString("2026-12-23"),
                                    BinaryString.fromString("e1")),
                            GenericRow.of(
                                    2L,
                                    BinaryString.fromString("old1"),
                                    BinaryString.fromString("2026-12-24"),
                                    BinaryString.fromString("e2")),
                            GenericRow.of(
                                    3L,
                                    BinaryString.fromString("old2"),
                                    BinaryString.fromString("2026-12-24"),
                                    BinaryString.fromString("e3"))));
            table.createTag("v1", 1L);

            TableSchema evolvedSchema =
                    TableSchema.builder()
                            .column(
                                    PhysicalColumn.of(
                                            "id",
                                            BasicType.LONG_TYPE,
                                            (Long) null,
                                            false,
                                            null,
                                            null))
                            .column(
                                    PhysicalColumn.of(
                                            "val",
                                            BasicType.STRING_TYPE,
                                            (Long) null,
                                            true,
                                            null,
                                            null))
                            .column(
                                    PhysicalColumn.of(
                                            "dt",
                                            BasicType.STRING_TYPE,
                                            (Long) null,
                                            false,
                                            null,
                                            null))
                            .column(
                                    PhysicalColumn.of(
                                            "extra",
                                            BasicType.STRING_TYPE,
                                            (Long) null,
                                            true,
                                            null,
                                            null))
                            .primaryKey(PrimaryKey.of("pk", Arrays.asList("id", "dt")))
                            .build();
            CatalogTable evolvedCatalogTable =
                    createCatalogTable(db, tbl, evolvedSchema, Collections.singletonList("dt"));

            // Use uppercase "DT" to verify canonicalization against physical "dt"
            PaimonSink sink =
                    newBatchSink(
                            tempDir,
                            db,
                            tbl,
                            false,
                            "id,dt",
                            "dt",
                            "1",
                            Collections.singletonMap("DT", "2026-12-24"),
                            evolvedCatalogTable);

            runSaveMode(sink);
            // Critical safety check: SaveMode must NOT delete target partition before commit!
            Assertions.assertEquals(
                    3, readThreeColRows((FileStoreTable) catalog.getPaimonTable(tablePath)).size());

            PaimonCommitInfo commitInfo;
            PaimonSinkWriter writer = sink.createWriter(new TestSinkWriterContext(0, 1));
            try {
                writer.write(new SeaTunnelRow(new Object[] {99L, "fresh", "2026-12-24", "e99"}));
                commitInfo = writer.prepareCommit(1L).orElseThrow(AssertionError::new);
            } finally {
                writer.close();
            }

            // Still 3 rows visible until atomic commit executes (zero read window, crash-safe)
            Assertions.assertEquals(
                    3, readThreeColRows((FileStoreTable) catalog.getPaimonTable(tablePath)).size());

            PaimonAggregatedCommitter committer =
                    javaRoundTrip(
                            (PaimonAggregatedCommitter)
                                    sink.createAggregatedCommitter()
                                            .orElseThrow(AssertionError::new));
            PaimonAggregatedCommitInfo aggregated =
                    committer.combine(Collections.singletonList(commitInfo));
            committer.commit(Collections.singletonList(aggregated));

            FileStoreTable afterCommit = (FileStoreTable) catalog.getPaimonTable(tablePath);
            Assertions.assertEquals(1L, afterCommit.schema().id());
            Assertions.assertTrue(afterCommit.tagManager().tagExists("v1"));
            Snapshot latest = afterCommit.snapshotManager().latestSnapshot();
            Assertions.assertNotNull(latest);
            Assertions.assertEquals(2L, latest.id());
            Assertions.assertEquals(Snapshot.CommitKind.OVERWRITE, latest.commitKind());

            List<String> rows = readThreeColRows(afterCommit);
            Collections.sort(rows);
            Assertions.assertEquals(
                    Arrays.asList("1|keep|2026-12-23", "99|fresh|2026-12-24"), rows);

            // Replaying restoreCommit on the same checkpoint must be idempotent
            committer.restoreCommit(Collections.singletonList(aggregated));
            Assertions.assertEquals(2L, afterCommit.snapshotManager().latestSnapshotId());
        }
    }

    @Test
    public void atomicOverwriteAppendOnlyTableReplacesOnlyTargetPartition(@TempDir Path tempDir)
            throws Exception {
        String db = "atomic_append_db";
        String tbl = "atomic_append_tbl";
        TablePath tablePath = TablePath.of(db, tbl);
        CatalogTable catalogTable =
                createCatalogTable(
                        db, tbl, singlePartitionSchema(false), Collections.singletonList("dt"));

        try (PaimonCatalog catalog = newLocalCatalog(tempDir, db, tbl, true, null, "dt", "-1")) {
            catalog.open();
            catalog.createDatabase(tablePath, false);
            catalog.createTable(tablePath, catalogTable, false);

            FileStoreTable table = (FileStoreTable) catalog.getPaimonTable(tablePath);
            writeBatchRows(
                    table,
                    Arrays.asList(
                            GenericRow.of(
                                    1L,
                                    BinaryString.fromString("keep"),
                                    BinaryString.fromString("2026-12-23")),
                            GenericRow.of(
                                    2L,
                                    BinaryString.fromString("drop1"),
                                    BinaryString.fromString("2026-12-24")),
                            GenericRow.of(
                                    2L,
                                    BinaryString.fromString("drop2"),
                                    BinaryString.fromString("2026-12-24"))));

            PaimonSink sink =
                    newBatchSink(
                            tempDir,
                            db,
                            tbl,
                            true,
                            null,
                            "dt",
                            "-1",
                            Collections.singletonMap("dt", "2026-12-24"),
                            catalogTable);
            runSaveMode(sink);

            PaimonCommitInfo commitInfo;
            PaimonSinkWriter writer = sink.createWriter(new TestSinkWriterContext(0, 1));
            try {
                writer.write(new SeaTunnelRow(new Object[] {10L, "replaced", "2026-12-24"}));
                commitInfo = writer.prepareCommit(1L).orElseThrow(AssertionError::new);
            } finally {
                writer.close();
            }

            PaimonAggregatedCommitter committer =
                    (PaimonAggregatedCommitter)
                            sink.createAggregatedCommitter().orElseThrow(AssertionError::new);
            committer.commit(
                    Collections.singletonList(
                            committer.combine(Collections.singletonList(commitInfo))));

            List<String> rows =
                    readThreeColRows((FileStoreTable) catalog.getPaimonTable(tablePath));
            Collections.sort(rows);
            Assertions.assertEquals(
                    Arrays.asList("10|replaced|2026-12-24", "1|keep|2026-12-23"), rows);
        }
    }

    @Test
    public void multiLevelPartitionRequiresAllKeysAndRejectsPartialPrefixWithoutDataLoss(
            @TempDir Path tempDir) throws Exception {
        String db = "atomic_multi_db";
        String tbl = "atomic_multi_tbl";
        TablePath tablePath = TablePath.of(db, tbl);
        TableSchema schema =
                TableSchema.builder()
                        .column(
                                PhysicalColumn.of(
                                        "id", BasicType.LONG_TYPE, (Long) null, false, null, null))
                        .column(
                                PhysicalColumn.of(
                                        "dt",
                                        BasicType.STRING_TYPE,
                                        (Long) null,
                                        false,
                                        null,
                                        null))
                        .column(
                                PhysicalColumn.of(
                                        "hour",
                                        BasicType.STRING_TYPE,
                                        (Long) null,
                                        false,
                                        null,
                                        null))
                        .primaryKey(PrimaryKey.of("pk", Arrays.asList("id", "dt", "hour")))
                        .build();
        CatalogTable catalogTable =
                createCatalogTable(db, tbl, schema, Arrays.asList("dt", "hour"));

        try (PaimonCatalog catalog =
                newLocalCatalog(tempDir, db, tbl, false, "id,dt,hour", "dt,hour", "1")) {
            catalog.open();
            catalog.createDatabase(tablePath, false);
            catalog.createTable(tablePath, catalogTable, false);

            FileStoreTable table = (FileStoreTable) catalog.getPaimonTable(tablePath);
            writeBatchRows(
                    table,
                    Arrays.asList(
                            GenericRow.of(
                                    1L,
                                    BinaryString.fromString("2026-12-24"),
                                    BinaryString.fromString("08")),
                            GenericRow.of(
                                    2L,
                                    BinaryString.fromString("2026-12-24"),
                                    BinaryString.fromString("09"))));

            // Partial prefix {"dt": "2026-12-24"} MUST be rejected so hour=09 is never wiped
            PaimonSink partialSink =
                    newBatchSink(
                            tempDir,
                            db,
                            tbl,
                            false,
                            "id,dt,hour",
                            "dt,hour",
                            "1",
                            Collections.singletonMap("dt", "2026-12-24"),
                            catalogTable);
            IllegalArgumentException ex =
                    Assertions.assertThrows(
                            IllegalArgumentException.class, () -> runSaveMode(partialSink));
            Assertions.assertTrue(ex.getMessage().contains("missing: [hour]"));
            Assertions.assertEquals(
                    2, readThreeColRows((FileStoreTable) catalog.getPaimonTable(tablePath)).size());

            // Full spec {"dt": "2026-12-24", "hour": "08"} atomically replaces only hour=08
            Map<String, String> fullSpec = new LinkedHashMap<>();
            fullSpec.put("dt", "2026-12-24");
            fullSpec.put("hour", "08");
            PaimonSink fullSink =
                    newBatchSink(
                            tempDir,
                            db,
                            tbl,
                            false,
                            "id,dt,hour",
                            "dt,hour",
                            "1",
                            fullSpec,
                            catalogTable);
            runSaveMode(fullSink);

            PaimonCommitInfo commitInfo;
            PaimonSinkWriter writer = fullSink.createWriter(new TestSinkWriterContext(0, 1));
            try {
                writer.write(new SeaTunnelRow(new Object[] {88L, "2026-12-24", "08"}));
                commitInfo = writer.prepareCommit(1L).orElseThrow(AssertionError::new);
            } finally {
                writer.close();
            }
            PaimonAggregatedCommitter committer =
                    (PaimonAggregatedCommitter)
                            fullSink.createAggregatedCommitter().orElseThrow(AssertionError::new);
            committer.commit(
                    Collections.singletonList(
                            committer.combine(Collections.singletonList(commitInfo))));

            List<String> rows =
                    readThreeColRows((FileStoreTable) catalog.getPaimonTable(tablePath));
            Collections.sort(rows);
            Assertions.assertEquals(Arrays.asList("2|2026-12-24|09", "88|2026-12-24|08"), rows);
        }
    }

    @Test
    public void staticOverwriteForcesDynamicPartitionOverwriteFalseAndRejectsWrongPartitionRows(
            @TempDir Path tempDir) throws Exception {
        String db = "atomic_guard_db";
        String tbl = "atomic_guard_tbl";
        TablePath tablePath = TablePath.of(db, tbl);
        CatalogTable catalogTable =
                createCatalogTable(
                        db, tbl, singlePartitionSchema(true), Collections.singletonList("dt"));

        try (PaimonCatalog catalog = newLocalCatalog(tempDir, db, tbl, false, "id,dt", "dt", "1")) {
            catalog.open();
            catalog.createDatabase(tablePath, false);
            catalog.createTable(tablePath, catalogTable, false);

            FileStoreTable table = (FileStoreTable) catalog.getPaimonTable(tablePath);
            writeBatchRows(
                    table,
                    Arrays.asList(
                            GenericRow.of(
                                    1L,
                                    BinaryString.fromString("safe23"),
                                    BinaryString.fromString("2026-12-23")),
                            GenericRow.of(
                                    2L,
                                    BinaryString.fromString("safe24"),
                                    BinaryString.fromString("2026-12-24"))));

            // Target overwrite partition is 2026-12-24, but writer emits a row into 2026-12-23
            PaimonSink sink =
                    newBatchSink(
                            tempDir,
                            db,
                            tbl,
                            false,
                            "id,dt",
                            "dt",
                            "1",
                            Collections.singletonMap("dt", "2026-12-24"),
                            catalogTable);
            runSaveMode(sink);

            PaimonCommitInfo commitInfo;
            PaimonSinkWriter writer = sink.createWriter(new TestSinkWriterContext(0, 1));
            try {
                writer.write(new SeaTunnelRow(new Object[] {99L, "wrong-part", "2026-12-23"}));
                commitInfo = writer.prepareCommit(1L).orElseThrow(AssertionError::new);
            } finally {
                writer.close();
            }

            PaimonAggregatedCommitter committer =
                    (PaimonAggregatedCommitter)
                            sink.createAggregatedCommitter().orElseThrow(AssertionError::new);
            Assertions.assertThrows(
                    PaimonConnectorException.class,
                    () ->
                            committer.commit(
                                    Collections.singletonList(
                                            committer.combine(
                                                    Collections.singletonList(commitInfo)))));

            // Both partitions MUST remain 100% untouched!
            List<String> rows =
                    readThreeColRows((FileStoreTable) catalog.getPaimonTable(tablePath));
            Collections.sort(rows);
            Assertions.assertEquals(
                    Arrays.asList("1|safe23|2026-12-23", "2|safe24|2026-12-24"), rows);
        }
    }

    @Test
    public void zeroSourceRowsPreservesExistingPartitionAndRejectsMultipleCheckpoints(
            @TempDir Path tempDir) throws Exception {
        String db = "atomic_zero_db";
        String tbl = "atomic_zero_tbl";
        TablePath tablePath = TablePath.of(db, tbl);
        CatalogTable catalogTable =
                createCatalogTable(
                        db, tbl, singlePartitionSchema(true), Collections.singletonList("dt"));

        try (PaimonCatalog catalog = newLocalCatalog(tempDir, db, tbl, false, "id,dt", "dt", "1")) {
            catalog.open();
            catalog.createDatabase(tablePath, false);
            catalog.createTable(tablePath, catalogTable, false);

            FileStoreTable table = (FileStoreTable) catalog.getPaimonTable(tablePath);
            writeBatchRows(
                    table,
                    Collections.singletonList(
                            GenericRow.of(
                                    1L,
                                    BinaryString.fromString("keep"),
                                    BinaryString.fromString("2026-12-24"))));

            PaimonSink sink =
                    newBatchSink(
                            tempDir,
                            db,
                            tbl,
                            false,
                            "id,dt",
                            "dt",
                            "1",
                            Collections.singletonMap("dt", "2026-12-24"),
                            catalogTable);
            runSaveMode(sink);

            PaimonCommitInfo emptyCommit;
            PaimonSinkWriter writer = sink.createWriter(new TestSinkWriterContext(0, 1));
            try {
                emptyCommit = writer.prepareCommit(1L).orElseThrow(AssertionError::new);
            } finally {
                writer.close();
            }

            PaimonAggregatedCommitter committer =
                    (PaimonAggregatedCommitter)
                            sink.createAggregatedCommitter().orElseThrow(AssertionError::new);
            committer.commit(
                    Collections.singletonList(
                            committer.combine(Collections.singletonList(emptyCommit))));
            // 0 rows written -> old partition preserved!
            Assertions.assertEquals(
                    Collections.singletonList("1|keep|2026-12-24"),
                    readThreeColRows((FileStoreTable) catalog.getPaimonTable(tablePath)));
            Assertions.assertEquals(
                    1L,
                    ((FileStoreTable) catalog.getPaimonTable(tablePath))
                            .snapshotManager()
                            .latestSnapshotId());

            // Now commit cp #1, then refuse cp #2 in the same job
            PaimonCommitInfo cp1;
            PaimonCommitInfo cp2;
            PaimonSinkWriter w2 = sink.createWriter(new TestSinkWriterContext(0, 1));
            try {
                w2.write(new SeaTunnelRow(new Object[] {10L, "cp1", "2026-12-24"}));
                cp1 = w2.prepareCommit(1L).orElseThrow(AssertionError::new);
                w2.write(new SeaTunnelRow(new Object[] {20L, "cp2", "2026-12-24"}));
                cp2 = w2.prepareCommit(2L).orElseThrow(AssertionError::new);
            } finally {
                w2.close();
            }

            // Multiple checkpoints in single batch refused
            PaimonAggregatedCommitInfo multiCp = committer.combine(Arrays.asList(cp1, cp2));
            Assertions.assertThrows(
                    PaimonConnectorException.class,
                    () -> committer.commit(Collections.singletonList(multiCp)));

            // Single cp #1 succeeds, subsequent cp #2 on same committer refused
            committer.commit(
                    Collections.singletonList(committer.combine(Collections.singletonList(cp1))));
            Assertions.assertThrows(
                    PaimonConnectorException.class,
                    () ->
                            committer.commit(
                                    Collections.singletonList(
                                            committer.combine(Collections.singletonList(cp2)))));
            Assertions.assertEquals(
                    Collections.singletonList("10|cp1|2026-12-24"),
                    readThreeColRows((FileStoreTable) catalog.getPaimonTable(tablePath)));
        }
    }

    @Test
    public void precheckRejectsSchemaTypeCaseAndNonPartitionedMismatchesBeforeWriting(
            @TempDir Path tempDir) throws Exception {
        String db = "atomic_precheck_db";
        String intPartTbl = "int_part_tbl";
        TablePath intPartPath = TablePath.of(db, intPartTbl);

        TableSchema intPartSchema =
                TableSchema.builder()
                        .column(
                                PhysicalColumn.of(
                                        "id", BasicType.LONG_TYPE, (Long) null, false, null, null))
                        .column(
                                PhysicalColumn.of(
                                        "dt", BasicType.INT_TYPE, (Long) null, false, null, null))
                        .primaryKey(PrimaryKey.of("pk", Arrays.asList("id", "dt")))
                        .build();
        CatalogTable physicalIntTable =
                createCatalogTable(db, intPartTbl, intPartSchema, Collections.singletonList("dt"));

        try (PaimonCatalog catalog =
                newLocalCatalog(tempDir, db, intPartTbl, false, "id,dt", "dt", "1")) {
            catalog.open();
            catalog.createDatabase(intPartPath, false);
            catalog.createTable(intPartPath, physicalIntTable, false);

            // 1. Upstream sends STRING 'dt' against physical INT 'dt' -> precheck rejects
            TableSchema stringDtSchema =
                    TableSchema.builder()
                            .column(
                                    PhysicalColumn.of(
                                            "id",
                                            BasicType.LONG_TYPE,
                                            (Long) null,
                                            false,
                                            null,
                                            null))
                            .column(
                                    PhysicalColumn.of(
                                            "dt",
                                            BasicType.STRING_TYPE,
                                            (Long) null,
                                            false,
                                            null,
                                            null))
                            .primaryKey(PrimaryKey.of("pk", Arrays.asList("id", "dt")))
                            .build();
            PaimonSink typeMismatchSink =
                    newBatchSink(
                            tempDir,
                            db,
                            intPartTbl,
                            false,
                            "id,dt",
                            "dt",
                            "1",
                            Collections.singletonMap("dt", "20261224"),
                            createCatalogTable(
                                    db,
                                    intPartTbl,
                                    stringDtSchema,
                                    Collections.singletonList("dt")));
            IllegalArgumentException typeEx =
                    Assertions.assertThrows(
                            IllegalArgumentException.class, () -> runSaveMode(typeMismatchSink));
            Assertions.assertTrue(typeEx.getMessage().contains("type mismatch"));

            // 2. Upstream sends uppercase 'DT' against physical lowercase 'dt' -> precheck rejects
            TableSchema wrongCaseSchema =
                    TableSchema.builder()
                            .column(
                                    PhysicalColumn.of(
                                            "id",
                                            BasicType.LONG_TYPE,
                                            (Long) null,
                                            false,
                                            null,
                                            null))
                            .column(
                                    PhysicalColumn.of(
                                            "DT",
                                            BasicType.INT_TYPE,
                                            (Long) null,
                                            false,
                                            null,
                                            null))
                            .primaryKey(PrimaryKey.of("pk", Arrays.asList("id", "DT")))
                            .build();
            PaimonSink caseMismatchSink =
                    newBatchSink(
                            tempDir,
                            db,
                            intPartTbl,
                            false,
                            "id,dt",
                            "dt",
                            "1",
                            Collections.singletonMap("dt", "20261224"),
                            createCatalogTable(
                                    db,
                                    intPartTbl,
                                    wrongCaseSchema,
                                    Collections.singletonList("dt")));
            IllegalArgumentException caseEx =
                    Assertions.assertThrows(
                            IllegalArgumentException.class, () -> runSaveMode(caseMismatchSink));
            Assertions.assertTrue(caseEx.getMessage().contains("missing from upstream schema"));

            // 3. Invalid non-integer partition value against INT partition column -> precheck
            // rejects
            PaimonSink badValSink =
                    newBatchSink(
                            tempDir,
                            db,
                            intPartTbl,
                            false,
                            "id,dt",
                            "dt",
                            "1",
                            Collections.singletonMap("dt", "not-an-int"),
                            physicalIntTable);
            IllegalArgumentException badValEx =
                    Assertions.assertThrows(
                            IllegalArgumentException.class, () -> runSaveMode(badValSink));
            Assertions.assertTrue(badValEx.getMessage().contains("Invalid partition value"));
        }
    }

    @Test
    public void brandNewTableAutoCreatesAndAtomicallyCommitsOverwriteSnapshot(@TempDir Path tempDir)
            throws Exception {
        String db = "atomic_new_db";
        String tbl = "atomic_new_tbl";
        TablePath tablePath = TablePath.of(db, tbl);
        CatalogTable catalogTable =
                createCatalogTable(
                        db, tbl, singlePartitionSchema(true), Collections.singletonList("dt"));

        PaimonSink sink =
                newBatchSink(
                        tempDir,
                        db,
                        tbl,
                        false,
                        "id,dt",
                        "dt",
                        "1",
                        Collections.singletonMap("dt", "2026-12-24"),
                        catalogTable);
        runSaveMode(sink);

        PaimonCommitInfo commitInfo;
        PaimonSinkWriter writer = sink.createWriter(new TestSinkWriterContext(0, 1));
        try {
            writer.write(new SeaTunnelRow(new Object[] {1L, "first", "2026-12-24"}));
            commitInfo = writer.prepareCommit(1L).orElseThrow(AssertionError::new);
        } finally {
            writer.close();
        }

        PaimonAggregatedCommitter committer =
                (PaimonAggregatedCommitter)
                        sink.createAggregatedCommitter().orElseThrow(AssertionError::new);
        committer.commit(
                Collections.singletonList(
                        committer.combine(Collections.singletonList(commitInfo))));

        try (PaimonCatalog catalog = newLocalCatalog(tempDir, db, tbl, false, "id,dt", "dt", "1")) {
            catalog.open();
            FileStoreTable table = (FileStoreTable) catalog.getPaimonTable(tablePath);
            Snapshot latest = table.snapshotManager().latestSnapshot();
            Assertions.assertNotNull(latest);
            Assertions.assertEquals(Snapshot.CommitKind.OVERWRITE, latest.commitKind());
            Assertions.assertEquals(
                    Collections.singletonList("1|first|2026-12-24"), readThreeColRows(table));
        }
    }

    @Test
    public void configAndSaveModeRejectDangerousCombinationsAndPreserveSerialVersionUid(
            @TempDir Path tempDir) throws Exception {
        Assertions.assertEquals(
                -7513742239747650324L,
                ObjectStreamClass.lookup(PaimonSinkConfig.class).getSerialVersionUID());
        Assertions.assertEquals(
                1L,
                ObjectStreamClass.lookup(PaimonAggregatedCommitter.class).getSerialVersionUID());

        Map<String, Object> base = new HashMap<>();
        base.put("warehouse", tempDir.toUri().toString());
        base.put("database", "db");
        base.put("table", "tbl");

        // DROP_DATA + overwrite-partition rejected
        Map<String, Object> dropCombo = new HashMap<>(base);
        dropCombo.put("data_save_mode", "DROP_DATA");
        dropCombo.put("paimon.table.overwrite-partition", Collections.singletonMap("dt", "2026"));
        Assertions.assertThrows(
                PaimonConnectorException.class,
                () -> new PaimonSinkConfig(ReadonlyConfig.fromMap(dropCombo)));

        // RECREATE_SCHEMA + overwrite-partition rejected
        Map<String, Object> recreateCombo = new HashMap<>(base);
        recreateCombo.put("schema_save_mode", "RECREATE_SCHEMA");
        recreateCombo.put(
                "paimon.table.overwrite-partition", Collections.singletonMap("dt", "2026"));
        Assertions.assertThrows(
                PaimonConnectorException.class,
                () -> new PaimonSinkConfig(ReadonlyConfig.fromMap(recreateCombo)));

        // Blank value / duplicate key rejected
        Map<String, Object> blankVal = new HashMap<>(base);
        blankVal.put("paimon.table.overwrite-partition", Collections.singletonMap("dt", " "));
        Assertions.assertThrows(
                PaimonConnectorException.class,
                () -> new PaimonSinkConfig(ReadonlyConfig.fromMap(blankVal)));

        Map<String, String> dupKeys = new LinkedHashMap<>();
        dupKeys.put("dt", "2026-12-24");
        dupKeys.put("DT", "2026-12-25");
        Map<String, Object> dupCombo = new HashMap<>(base);
        dupCombo.put("paimon.table.overwrite-partition", dupKeys);
        Assertions.assertThrows(
                PaimonConnectorException.class,
                () -> new PaimonSinkConfig(ReadonlyConfig.fromMap(dupCombo)));

        // Deserialized legacy config with null overwritePartition field is null-safe
        Map<String, Object> validMap = new HashMap<>(base);
        validMap.put("paimon.table.overwrite-partition", Collections.singletonMap("dt", "2026"));
        PaimonSinkConfig validConfig = new PaimonSinkConfig(ReadonlyConfig.fromMap(validMap));
        PaimonSinkConfig roundTrippedConfig = javaRoundTrip(validConfig);
        Assertions.assertEquals(
                Collections.singletonMap("dt", "2026"), roundTrippedConfig.getOverwritePartition());
        Field field = PaimonSinkConfig.class.getDeclaredField("overwritePartition");
        field.setAccessible(true);
        field.set(validConfig, null);
        Assertions.assertTrue(validConfig.getOverwritePartition().isEmpty());

        // STREAMING mode rejected in PaimonSaveModeHandler
        String db = "stream_reject_db";
        String tbl = "stream_reject_tbl";
        CatalogTable catalogTable =
                createCatalogTable(
                        db, tbl, singlePartitionSchema(true), Collections.singletonList("dt"));
        try (PaimonCatalog catalog = newLocalCatalog(tempDir, db, tbl, false, "id,dt", "dt", "1")) {
            catalog.open();
            PaimonSaveModeHandler streamingHandler =
                    new PaimonSaveModeHandler(
                            new TestSupportLoadTable(),
                            SchemaSaveMode.CREATE_SCHEMA_WHEN_NOT_EXIST,
                            DataSaveMode.APPEND_DATA,
                            catalog,
                            catalogTable,
                            null,
                            null,
                            Collections.singletonMap("dt", "2026-12-24"),
                            JobMode.STREAMING);
            Assertions.assertThrows(
                    PaimonConnectorException.class, streamingHandler::handleDataSaveMode);
        }
    }

    @Test
    public void atomicOverwriteWithFullCompactionDeltaCommits1MustNotResurrectOldRowsOrConflict(
            @TempDir Path tempDir) throws Exception {
        runCompactionAndParallelOverwriteTest(tempDir, "fc1_pk_db", "1", "1", 1);
    }

    @Test
    public void atomicOverwriteWithParallelSubtasksAndFullCompactionMustNotConflictOrLoseRows(
            @TempDir Path tempDir) throws Exception {
        runCompactionAndParallelOverwriteTest(tempDir, "fc1_par2_db", "1", "1", 2);
    }

    @Test
    public void atomicOverwriteWithDynamicBucketPrimaryKeyTableMustNotResurrectOldRows(
            @TempDir Path tempDir) throws Exception {
        runCompactionAndParallelOverwriteTest(tempDir, "dyn_pk_db", "-1", null, 1);
    }

    private void runCompactionAndParallelOverwriteTest(
            Path tempDir, String db, String bucket, String fullCompact, int parallelism)
            throws Exception {
        String tbl = "tbl";
        TablePath tablePath = TablePath.of(db, tbl);
        CatalogTable catalogTable =
                createCatalogTable(
                        db, tbl, singlePartitionSchema(true), Collections.singletonList("dt"));

        Map<String, String> writeProps = new HashMap<>();
        writeProps.put("bucket", bucket);
        if (fullCompact != null) {
            writeProps.put("full-compaction.delta-commits", fullCompact);
            writeProps.put("num-sorted-run.compaction-trigger", "2");
        }
        Map<String, Object> props = new HashMap<>();
        props.put("warehouse", tempDir.toUri().toString());
        props.put("plugin_name", "Paimon");
        props.put("database", db);
        props.put("table", tbl);
        props.put("data_save_mode", "APPEND_DATA");
        props.put("paimon.table.primary-keys", "id,dt");
        props.put("paimon.table.partition-keys", "dt");
        props.put("paimon.table.overwrite-partition", Collections.singletonMap("dt", "2026-12-24"));
        props.put("paimon.table.write-props", writeProps);

        try (PaimonCatalog catalog =
                new PaimonCatalog(CATALOG_NAME, ReadonlyConfig.fromMap(props))) {
            catalog.open();
            catalog.createDatabase(tablePath, false);
            catalog.createTable(tablePath, catalogTable, false);

            FileStoreTable table = (FileStoreTable) catalog.getPaimonTable(tablePath);
            // Seed 3 uncompacted L0 files in dt=2026-12-24 so MergeTreeWriter sees >= trigger
            // sorted runs immediately upon opening (exposes missing withIgnorePreviousFiles(true))
            FileStoreTable seedTable =
                    (FileStoreTable) table.copy(Collections.singletonMap("write-only", "true"));
            writeBatchRows(
                    seedTable,
                    Arrays.asList(
                            GenericRow.of(
                                    1L,
                                    BinaryString.fromString("keep23"),
                                    BinaryString.fromString("2026-12-23")),
                            GenericRow.of(
                                    2L,
                                    BinaryString.fromString("old24_r0"),
                                    BinaryString.fromString("2026-12-24"))));
            writeBatchRows(
                    seedTable,
                    Collections.singletonList(
                            GenericRow.of(
                                    3L,
                                    BinaryString.fromString("old24_r1"),
                                    BinaryString.fromString("2026-12-24"))));
            writeBatchRows(
                    seedTable,
                    Collections.singletonList(
                            GenericRow.of(
                                    4L,
                                    BinaryString.fromString("old24_r2"),
                                    BinaryString.fromString("2026-12-24"))));

            PaimonSink sink = new PaimonSink(ReadonlyConfig.fromMap(props), catalogTable);
            JobContext jobContext = new JobContext();
            jobContext.setJobMode(JobMode.BATCH);
            sink.setJobContext(jobContext);
            runSaveMode(sink);

            List<PaimonCommitInfo> commitInfos = new ArrayList<>();
            for (int p = 0; p < parallelism; p++) {
                PaimonSinkWriter writer =
                        sink.createWriter(new TestSinkWriterContext(p, parallelism));
                try {
                    writer.write(
                            new SeaTunnelRow(new Object[] {100L + p, "fresh_" + p, "2026-12-24"}));
                    commitInfos.add(writer.prepareCommit(1L).orElseThrow(AssertionError::new));
                } finally {
                    writer.close();
                }
            }

            PaimonAggregatedCommitter committer =
                    (PaimonAggregatedCommitter)
                            sink.createAggregatedCommitter().orElseThrow(AssertionError::new);
            committer.commit(Collections.singletonList(committer.combine(commitInfos)));

            List<String> rows =
                    readThreeColRows((FileStoreTable) catalog.getPaimonTable(tablePath));
            Collections.sort(rows);
            List<String> expected = new ArrayList<>();
            expected.add("1|keep23|2026-12-23");
            for (int p = 0; p < parallelism; p++) {
                expected.add((100L + p) + "|fresh_" + p + "|2026-12-24");
            }
            Collections.sort(expected);
            Assertions.assertEquals(expected, rows);
        }
    }

    @Test
    public void atomicOverwriteWithParallelSubtasksFlushingMultipleSortedRunsInSameBucket(
            @TempDir Path tempDir) throws Exception {
        String db = "par2_multiflush_db";
        String tbl = "tbl";
        TablePath tablePath = TablePath.of(db, tbl);
        CatalogTable catalogTable =
                createCatalogTable(
                        db, tbl, singlePartitionSchema(true), Collections.singletonList("dt"));

        Map<String, String> writeProps = new HashMap<>();
        writeProps.put("bucket", "1");
        writeProps.put("write-buffer-size", "256kb");
        writeProps.put("num-sorted-run.compaction-trigger", "2");
        writeProps.put("num-sorted-run.stop-trigger", "3");
        writeProps.put("full-compaction.delta-commits", "1");
        writeProps.put("write-buffer-spillable", "false");

        Map<String, Object> props = new HashMap<>();
        props.put("warehouse", tempDir.toUri().toString());
        props.put("plugin_name", "Paimon");
        props.put("database", db);
        props.put("table", tbl);
        props.put("data_save_mode", "APPEND_DATA");
        props.put("paimon.table.primary-keys", "id,dt");
        props.put("paimon.table.partition-keys", "dt");
        props.put("paimon.table.overwrite-partition", Collections.singletonMap("dt", "2026-12-24"));
        props.put("paimon.table.write-props", writeProps);

        try (PaimonCatalog catalog =
                new PaimonCatalog(CATALOG_NAME, ReadonlyConfig.fromMap(props))) {
            catalog.open();
            catalog.createDatabase(tablePath, false);
            catalog.createTable(tablePath, catalogTable, false);

            FileStoreTable table = (FileStoreTable) catalog.getPaimonTable(tablePath);
            writeBatchRows(
                    table,
                    Arrays.asList(
                            GenericRow.of(
                                    9999L,
                                    BinaryString.fromString("keep23"),
                                    BinaryString.fromString("2026-12-23")),
                            GenericRow.of(
                                    8888L,
                                    BinaryString.fromString("old24"),
                                    BinaryString.fromString("2026-12-24"))));

            PaimonSink sink = new PaimonSink(ReadonlyConfig.fromMap(props), catalogTable);
            JobContext jobContext = new JobContext();
            jobContext.setJobMode(JobMode.BATCH);
            sink.setJobContext(jobContext);
            runSaveMode(sink);

            String pad = String.join("", Collections.nCopies(4096, "x"));
            List<PaimonCommitInfo> commitInfos = new ArrayList<>();
            for (int p = 0; p < 2; p++) {
                PaimonSinkWriter writer = sink.createWriter(new TestSinkWriterContext(p, 2));
                try {
                    for (int i = 0; i < 600; i++) {
                        long id = (long) i * 2 + p;
                        writer.write(new SeaTunnelRow(new Object[] {id, pad + id, "2026-12-24"}));
                    }
                    commitInfos.add(writer.prepareCommit(1L).orElseThrow(AssertionError::new));
                } finally {
                    writer.close();
                }
            }

            PaimonAggregatedCommitter committer =
                    (PaimonAggregatedCommitter)
                            sink.createAggregatedCommitter().orElseThrow(AssertionError::new);
            committer.commit(Collections.singletonList(committer.combine(commitInfos)));

            FileStoreTable after = (FileStoreTable) catalog.getPaimonTable(tablePath);
            List<String> rows = readThreeColRows(after);
            Assertions.assertEquals(1201, rows.size());

            // Inspect resulting file levels in dt=2026-12-24 bucket 0 and verify non-L0 files do
            // not have overlapping key ranges (Paimon LSM tree invariant!)
            org.apache.paimon.table.source.DataSplit split =
                    (org.apache.paimon.table.source.DataSplit)
                            after.newReadBuilder().newScan().plan().splits().stream()
                                    .filter(
                                            s ->
                                                    ((org.apache.paimon.table.source.DataSplit) s)
                                                            .partition()
                                                            .getString(0)
                                                            .toString()
                                                            .equals("2026-12-24"))
                                    .findFirst()
                                    .orElseThrow(AssertionError::new);
            Map<Integer, List<org.apache.paimon.io.DataFileMeta>> byLevel = new HashMap<>();
            for (org.apache.paimon.io.DataFileMeta f : split.dataFiles()) {
                byLevel.computeIfAbsent(f.level(), k -> new ArrayList<>()).add(f);
            }
            // Must have flushed multiple L0 files per subtask (>2 total) with zero overlapping L>0
            Assertions.assertTrue(split.dataFiles().size() > 2);
            for (Map.Entry<Integer, List<org.apache.paimon.io.DataFileMeta>> e :
                    byLevel.entrySet()) {
                if (e.getKey() > 0 && e.getValue().size() > 1) {
                    List<org.apache.paimon.io.DataFileMeta> levelFiles = e.getValue();
                    levelFiles.sort(
                            (a, b) -> Long.compare(a.minKey().getLong(0), b.minKey().getLong(0)));
                    for (int i = 1; i < levelFiles.size(); i++) {
                        long prevMax = levelFiles.get(i - 1).maxKey().getLong(0);
                        long currMin = levelFiles.get(i).minKey().getLong(0);
                        Assertions.assertTrue(
                                prevMax < currMin,
                                "LSM invariant violated at level "
                                        + e.getKey()
                                        + ": overlapping key ranges ["
                                        + levelFiles.get(i - 1).minKey().getLong(0)
                                        + ","
                                        + prevMax
                                        + "] and ["
                                        + currMin
                                        + ","
                                        + levelFiles.get(i).maxKey().getLong(0)
                                        + "]");
                    }
                }
            }

            // Verify table LSM metadata is clean for subsequent writes & compaction
            writeBatchRows(
                    after,
                    Collections.singletonList(
                            GenericRow.of(
                                    0L,
                                    BinaryString.fromString("updated_0"),
                                    BinaryString.fromString("2026-12-24"))));
            FileStoreTable afterNextWrite = (FileStoreTable) catalog.getPaimonTable(tablePath);
            List<String> rowsAfterNextWrite = readThreeColRows(afterNextWrite);
            Assertions.assertEquals(1201, rowsAfterNextWrite.size());
            Assertions.assertTrue(rowsAfterNextWrite.contains("0|updated_0|2026-12-24"));
        }
    }

    private PaimonSink newBatchSink(
            Path tempDir,
            String db,
            String tbl,
            boolean nonPrimaryKey,
            String primaryKeys,
            String partitionKeys,
            String bucket,
            Map<String, String> overwritePartition,
            CatalogTable catalogTable) {
        Map<String, Object> props = new HashMap<>();
        props.put("warehouse", tempDir.toUri().toString());
        props.put("plugin_name", "Paimon");
        props.put("database", db);
        props.put("table", tbl);
        props.put("data_save_mode", "APPEND_DATA");
        props.put("paimon.table.non-primary-key", nonPrimaryKey);
        if (primaryKeys != null) {
            props.put("paimon.table.primary-keys", primaryKeys);
        }
        if (partitionKeys != null) {
            props.put("paimon.table.partition-keys", partitionKeys);
        }
        props.put("paimon.table.overwrite-partition", overwritePartition);
        props.put("paimon.table.write-props", Collections.singletonMap("bucket", bucket));
        PaimonSink sink = new PaimonSink(ReadonlyConfig.fromMap(props), catalogTable);
        JobContext jobContext = new JobContext();
        jobContext.setJobMode(JobMode.BATCH);
        sink.setJobContext(jobContext);
        return sink;
    }

    private void runSaveMode(PaimonSink sink) throws Exception {
        SaveModeHandler handler = sink.getSaveModeHandler().orElseThrow(AssertionError::new);
        try {
            handler.open();
            handler.handleSchemaSaveMode();
            handler.handleDataSaveMode();
        } finally {
            handler.close();
        }
    }

    private PaimonCatalog newLocalCatalog(
            Path tempDir,
            String db,
            String tbl,
            boolean nonPrimaryKey,
            String primaryKeys,
            String partitionKeys,
            String bucket) {
        Map<String, Object> properties = new HashMap<>();
        properties.put("warehouse", tempDir.toUri().toString());
        properties.put("plugin_name", "Paimon");
        properties.put("database", db);
        properties.put("table", tbl);
        properties.put("paimon.table.non-primary-key", nonPrimaryKey);
        if (primaryKeys != null) {
            properties.put("paimon.table.primary-keys", primaryKeys);
        }
        if (partitionKeys != null) {
            properties.put("paimon.table.partition-keys", partitionKeys);
        }
        properties.put("paimon.table.write-props", Collections.singletonMap("bucket", bucket));
        return new PaimonCatalog(CATALOG_NAME, ReadonlyConfig.fromMap(properties));
    }

    private TableSchema singlePartitionSchema(boolean withPk) {
        TableSchema.Builder builder =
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
                        .column(
                                PhysicalColumn.of(
                                        "dt",
                                        BasicType.STRING_TYPE,
                                        (Long) null,
                                        false,
                                        null,
                                        null));
        if (withPk) {
            builder.primaryKey(PrimaryKey.of("pk", Arrays.asList("id", "dt")));
        }
        return builder.build();
    }

    private CatalogTable createCatalogTable(
            String db, String tbl, TableSchema schema, List<String> partitionKeys) {
        return CatalogTable.of(
                TableIdentifier.of(CATALOG_NAME, db, tbl),
                schema,
                new HashMap<>(),
                partitionKeys,
                "atomic overwrite test");
    }

    private void writeBatchRows(FileStoreTable table, List<InternalRow> rows) throws Exception {
        BatchWriteBuilder writeBuilder = table.newBatchWriteBuilder();
        boolean dynamicBucket =
                table.coreOptions().bucket() == -1 && !table.primaryKeys().isEmpty();
        try (BatchTableWrite write = writeBuilder.newWrite();
                BatchTableCommit commit = writeBuilder.newCommit()) {
            for (InternalRow row : rows) {
                if (dynamicBucket) {
                    write.write(row, 0);
                } else {
                    write.write(row);
                }
            }
            commit.commit(write.prepareCommit());
        }
    }

    private List<String> readThreeColRows(FileStoreTable table) throws Exception {
        ReadBuilder readBuilder = table.newReadBuilder();
        List<String> rows = new ArrayList<>();
        try (RecordReader<InternalRow> reader =
                readBuilder.newRead().createReader(readBuilder.newScan().plan())) {
            reader.forEachRemaining(
                    row ->
                            rows.add(
                                    row.getLong(0)
                                            + "|"
                                            + row.getString(1).toString()
                                            + "|"
                                            + row.getString(2).toString()));
        }
        return rows;
    }

    @SuppressWarnings("unchecked")
    private <T> T javaRoundTrip(T obj) throws Exception {
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        try (ObjectOutputStream oos = new ObjectOutputStream(baos)) {
            oos.writeObject(obj);
        }
        try (ObjectInputStream ois =
                new ObjectInputStream(new ByteArrayInputStream(baos.toByteArray()))) {
            return (T) ois.readObject();
        }
    }

    private static class TestSupportLoadTable implements SupportLoadTable<Table> {
        private Table table;

        @Override
        public void setLoadTable(Table table) {
            this.table = table;
        }

        @Override
        public Table getLoadTable() {
            return table;
        }
    }

    private static class TestSinkWriterContext implements SinkWriter.Context {
        private final int subtaskIndex;
        private final int parallelism;

        TestSinkWriterContext(int subtaskIndex, int parallelism) {
            this.subtaskIndex = subtaskIndex;
            this.parallelism = parallelism;
        }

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
    }
}
