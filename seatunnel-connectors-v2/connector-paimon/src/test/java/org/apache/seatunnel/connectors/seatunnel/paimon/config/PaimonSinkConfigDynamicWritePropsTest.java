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

package org.apache.seatunnel.connectors.seatunnel.paimon.config;

import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.catalog.PhysicalColumn;
import org.apache.seatunnel.api.table.catalog.PrimaryKey;
import org.apache.seatunnel.api.table.catalog.TableIdentifier;
import org.apache.seatunnel.api.table.catalog.TablePath;
import org.apache.seatunnel.api.table.catalog.TableSchema;
import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.connectors.seatunnel.paimon.catalog.PaimonCatalog;
import org.apache.seatunnel.connectors.seatunnel.paimon.sink.PaimonSink;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.options.ConfigOptions;
import org.apache.paimon.table.FileStoreTable;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.ObjectStreamClass;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;

class PaimonSinkConfigDynamicWritePropsTest {

    @Test
    void testOnlyRuntimeTunableOptionsAreKept() {
        Map<String, String> writeProps = new HashMap<>();
        writeProps.put(CoreOptions.NUM_SORTED_RUNS_COMPACTION_TRIGGER.key(), "32");
        writeProps.put(CoreOptions.NUM_SORTED_RUNS_STOP_TRIGGER.key(), "40");
        writeProps.put(CoreOptions.COMPACTION_MAX_SIZE_AMPLIFICATION_PERCENT.key(), "300");
        writeProps.put(CoreOptions.WRITE_BUFFER_SIZE.key(), "256mb");
        writeProps.put(CoreOptions.COMMIT_FORCE_COMPACT.key(), "false");
        writeProps.put("commit.discard-duplicate-files", "true");

        // physical layout options must never be applied on an existing table
        writeProps.put("bucket", "12");
        writeProps.put("bucket-key", "id");
        writeProps.put("partition", "dt");
        writeProps.put("file.format", "parquet");
        writeProps.put("primary-key", "id");

        Map<String, String> dynamic = PaimonSinkConfig.filterDynamicWriteProps(writeProps);

        Assertions.assertEquals(6, dynamic.size());
        Assertions.assertEquals("32", dynamic.get("num-sorted-run.compaction-trigger"));
        Assertions.assertEquals("40", dynamic.get("num-sorted-run.stop-trigger"));
        Assertions.assertEquals("300", dynamic.get("compaction.max-size-amplification-percent"));
        Assertions.assertEquals("256mb", dynamic.get("write-buffer-size"));
        Assertions.assertEquals("false", dynamic.get("commit.force-compact"));
        Assertions.assertEquals("true", dynamic.get("commit.discard-duplicate-files"));
        Assertions.assertFalse(dynamic.containsKey("bucket"));
        Assertions.assertFalse(dynamic.containsKey("bucket-key"));
        Assertions.assertFalse(dynamic.containsKey("partition"));
        Assertions.assertFalse(dynamic.containsKey("file.format"));
        Assertions.assertFalse(dynamic.containsKey("primary-key"));
    }

    @Test
    void testPaimonSinkAppliesDynamicWritePropsOnExistingTableAndBranch(@TempDir Path tempDir) {
        String warehouse = tempDir.toUri().toString();
        TablePath tablePath = TablePath.of("test_db", "existing_pk_tbl");
        TableSchema schema =
                TableSchema.builder()
                        .column(PhysicalColumn.of("id", BasicType.LONG_TYPE, 0L, false, null, ""))
                        .column(PhysicalColumn.of("val", BasicType.STRING_TYPE, 0L, true, null, ""))
                        .primaryKey(PrimaryKey.of("pk", Collections.singletonList("id")))
                        .build();
        CatalogTable catalogTable =
                CatalogTable.of(
                        TableIdentifier.of("paimon_catalog", "test_db", "existing_pk_tbl"),
                        schema,
                        new HashMap<>(),
                        new ArrayList<>(),
                        "existing table");

        // Create legacy table without commit.discard-duplicate-files and with bucket=2
        Map<String, Object> createMap = new HashMap<>();
        createMap.put("warehouse", warehouse);
        createMap.put("database", "test_db");
        createMap.put("table", "existing_pk_tbl");
        createMap.put("paimon.table.write-props", Collections.singletonMap("bucket", "2"));
        ReadonlyConfig createConfig = ReadonlyConfig.fromMap(createMap);

        FileStoreTable rawTable;
        try (PaimonCatalog catalog = new PaimonCatalog("paimon_catalog", createConfig)) {
            catalog.open();
            catalog.createDatabase(tablePath, true);
            catalog.createTable(tablePath, catalogTable, false);
            rawTable = (FileStoreTable) catalog.getPaimonTable(tablePath);
            rawTable.createBranch("dev");
        }
        Assertions.assertFalse(
                Boolean.parseBoolean(rawTable.options().get("commit.discard-duplicate-files")));

        // Open PaimonSink with runtime write-props including conflicting bucket=12 (must be
        // ignored)
        Map<String, String> runtimeWriteProps = new HashMap<>();
        runtimeWriteProps.put("bucket", "12");
        runtimeWriteProps.put("commit.discard-duplicate-files", "true");
        runtimeWriteProps.put("num-sorted-run.compaction-trigger", "32");
        runtimeWriteProps.put("num-sorted-run.stop-trigger", "40");

        Map<String, Object> sinkMap = new HashMap<>();
        sinkMap.put("warehouse", warehouse);
        sinkMap.put("database", "test_db");
        sinkMap.put("table", "existing_pk_tbl");
        sinkMap.put("paimon.table.write-props", runtimeWriteProps);

        PaimonSink mainSink = new PaimonSink(ReadonlyConfig.fromMap(sinkMap), catalogTable);
        FileStoreTable loadedMain = (FileStoreTable) mainSink.getLoadTable();
        Assertions.assertEquals("true", loadedMain.options().get("commit.discard-duplicate-files"));
        Assertions.assertEquals(32, loadedMain.coreOptions().numSortedRunCompactionTrigger());
        Assertions.assertEquals(40, loadedMain.coreOptions().numSortedRunStopTrigger());
        Assertions.assertEquals(2, loadedMain.coreOptions().bucket());
        Assertions.assertTrue(
                loadedMain
                        .coreOptions()
                        .toConfiguration()
                        .get(
                                ConfigOptions.key("commit.discard-duplicate-files")
                                        .booleanType()
                                        .defaultValue(false)));

        // Non-main branch must keep dynamic write-props after switchToBranch
        Map<String, Object> branchSinkMap = new HashMap<>(sinkMap);
        branchSinkMap.put("branch", "dev");
        PaimonSink branchSink = new PaimonSink(ReadonlyConfig.fromMap(branchSinkMap), catalogTable);
        FileStoreTable loadedBranch = (FileStoreTable) branchSink.getLoadTable();
        Assertions.assertEquals("dev", loadedBranch.coreOptions().branch());
        Assertions.assertEquals(
                "true", loadedBranch.options().get("commit.discard-duplicate-files"));
        Assertions.assertEquals(32, loadedBranch.coreOptions().numSortedRunCompactionTrigger());

        // setLoadTable re-applies dynamic props and accepts null safely
        mainSink.setLoadTable(rawTable);
        FileStoreTable reloaded = (FileStoreTable) mainSink.getLoadTable();
        Assertions.assertEquals("true", reloaded.options().get("commit.discard-duplicate-files"));
        mainSink.setLoadTable(null);
        Assertions.assertNull(mainSink.getLoadTable());
    }

    @Test
    void testSerialVersionUidPreservedForMasterFailover() {
        Assertions.assertEquals(
                -7513742239747650324L,
                ObjectStreamClass.lookup(PaimonSinkConfig.class).getSerialVersionUID());
        Assertions.assertEquals(
                6687226344309928727L,
                ObjectStreamClass.lookup(PaimonConfig.class).getSerialVersionUID());
    }

    @Test
    void testUnawareBucketAppendTableSkipsFullCompactionDeltaCommits(@TempDir Path tempDir) {
        String warehouse = tempDir.toUri().toString();
        TablePath tablePath = TablePath.of("test_db", "append_unaware_tbl");
        TableSchema schema =
                TableSchema.builder()
                        .column(PhysicalColumn.of("id", BasicType.LONG_TYPE, 0L, false, null, ""))
                        .column(PhysicalColumn.of("val", BasicType.STRING_TYPE, 0L, true, null, ""))
                        .build();
        CatalogTable catalogTable =
                CatalogTable.of(
                        TableIdentifier.of("paimon_catalog", "test_db", "append_unaware_tbl"),
                        schema,
                        new HashMap<>(),
                        new ArrayList<>(),
                        "append table");

        Map<String, Object> createMap = new HashMap<>();
        createMap.put("warehouse", warehouse);
        createMap.put("database", "test_db");
        createMap.put("table", "append_unaware_tbl");
        createMap.put("paimon.table.write-props", Collections.singletonMap("bucket", "-1"));
        try (PaimonCatalog catalog =
                new PaimonCatalog("paimon_catalog", ReadonlyConfig.fromMap(createMap))) {
            catalog.open();
            catalog.createDatabase(tablePath, true);
            catalog.createTable(tablePath, catalogTable, false);
        }

        Map<String, String> runtimeWriteProps = new HashMap<>();
        runtimeWriteProps.put("bucket", "12");
        runtimeWriteProps.put("full-compaction.delta-commits", "1");
        runtimeWriteProps.put("commit.discard-duplicate-files", "true");

        Map<String, Object> sinkMap = new HashMap<>();
        sinkMap.put("warehouse", warehouse);
        sinkMap.put("database", "test_db");
        sinkMap.put("table", "append_unaware_tbl");
        sinkMap.put("paimon.table.write-props", runtimeWriteProps);

        PaimonSink sink = new PaimonSink(ReadonlyConfig.fromMap(sinkMap), catalogTable);
        FileStoreTable loaded = (FileStoreTable) sink.getLoadTable();
        Assertions.assertEquals(-1, loaded.coreOptions().bucket());
        Assertions.assertNull(loaded.options().get("full-compaction.delta-commits"));
        Assertions.assertEquals("true", loaded.options().get("commit.discard-duplicate-files"));
    }

    @Test
    void testReturnsEmptyWhenNothingIsTunable() {
        Map<String, String> writeProps = new HashMap<>();
        writeProps.put("bucket", "12");
        writeProps.put("file.format", "orc");

        Assertions.assertTrue(PaimonSinkConfig.filterDynamicWriteProps(writeProps).isEmpty());
        Assertions.assertTrue(PaimonSinkConfig.filterDynamicWriteProps(null).isEmpty());
    }

    @Test
    void testBlankKeysAndNullValuesAreIgnored() {
        Map<String, String> writeProps = new HashMap<>();
        writeProps.put(" num-sorted-run.compaction-trigger ", "16");
        writeProps.put(CoreOptions.WRITE_ONLY.key(), null);

        Map<String, String> dynamic = PaimonSinkConfig.filterDynamicWriteProps(writeProps);

        Assertions.assertEquals(1, dynamic.size());
        Assertions.assertEquals("16", dynamic.get("num-sorted-run.compaction-trigger"));
    }
}
