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
import org.apache.seatunnel.api.options.SinkConnectorCommonOptions;
import org.apache.seatunnel.api.sink.DataSaveMode;
import org.apache.seatunnel.api.sink.SchemaSaveMode;
import org.apache.seatunnel.connectors.seatunnel.paimon.exception.PaimonConnectorErrorCode;
import org.apache.seatunnel.connectors.seatunnel.paimon.exception.PaimonConnectorException;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.table.FileStoreTable;

import lombok.Getter;
import lombok.extern.slf4j.Slf4j;

import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Stream;

@Getter
@Slf4j
public class PaimonSinkConfig extends PaimonConfig {

    // Preserve JDK-computed serialVersionUID from before DYNAMIC_WRITE_PROP_KEYS was added,
    // so Zeta master failover can deserialize in-flight Paimon jobs from IMAP_RUNNING_JOB_INFO.
    private static final long serialVersionUID = -7513742239747650324L;

    private final SchemaSaveMode schemaSaveMode;
    private final DataSaveMode dataSaveMode;
    private final CoreOptions.ChangelogProducer changelogProducer;
    private final String changelogTmpPath;
    private final String branch;
    private final Boolean nonPrimaryKey;
    private final List<String> primaryKeys;
    private final List<String> partitionKeys;
    /** Runtime writer properties from {@code paimon.table.write-props} only. */
    private final Map<String, String> writeProps;
    /**
     * SaveMode auto-create options from {@code table_options}. Applied only when building the
     * Paimon schema for table creation; not merged into runtime {@link #writeProps}.
     */
    private final Map<String, String> tableOptions;

    public PaimonSinkConfig(ReadonlyConfig readonlyConfig) {
        super(readonlyConfig);
        this.schemaSaveMode = readonlyConfig.get(PaimonSinkOptions.SCHEMA_SAVE_MODE);
        this.dataSaveMode = readonlyConfig.get(PaimonSinkOptions.DATA_SAVE_MODE);
        this.nonPrimaryKey = readonlyConfig.get(PaimonSinkOptions.NON_PRIMARY_KEY);
        this.primaryKeys = stringToList(readonlyConfig.get(PaimonSinkOptions.PRIMARY_KEYS), ",");
        if (this.nonPrimaryKey && !this.primaryKeys.isEmpty()) {
            String message =
                    String.format(
                            " `%s` will is empty when `%s`is true, but is %s",
                            PaimonSinkOptions.PRIMARY_KEYS.key(),
                            PaimonSinkOptions.NON_PRIMARY_KEY.key(),
                            this.primaryKeys);
            throw new PaimonConnectorException(
                    PaimonConnectorErrorCode.NON_PRIMARY_KEY_CHECK_ERROR, message);
        }
        this.partitionKeys =
                stringToList(readonlyConfig.get(PaimonSinkOptions.PARTITION_KEYS), ",");
        this.tableOptions =
                new HashMap<>(
                        readonlyConfig
                                .getOptional(SinkConnectorCommonOptions.TABLE_OPTIONS)
                                .orElse(Collections.emptyMap()));
        // Keep write-props as the runtime writer config only; do not merge table_options here.
        this.writeProps = new HashMap<>(readonlyConfig.get(PaimonSinkOptions.WRITE_PROPS));
        this.changelogProducer =
                Stream.of(CoreOptions.ChangelogProducer.values())
                        .filter(
                                cp ->
                                        cp.toString()
                                                .equalsIgnoreCase(
                                                        writeProps.getOrDefault(
                                                                CoreOptions.CHANGELOG_PRODUCER
                                                                        .key(),
                                                                "")))
                        .findFirst()
                        .orElse(null);
        this.changelogTmpPath =
                writeProps.getOrDefault(
                        PaimonSinkOptions.CHANGELOG_TMP_PATH, System.getProperty("java.io.tmpdir"));
        this.branch = readonlyConfig.get(PaimonSinkOptions.BRANCH);
    }

    /**
     * Write properties that can be re-applied on an existing Paimon table at runtime through {@link
     * org.apache.paimon.table.Table#copy(Map)}.
     *
     * <p>Physical layout options ({@code bucket}, {@code bucket-key}, {@code partition}, primary
     * key, file format ...) are intentionally excluded: they define how data files are laid out and
     * changing them on an existing table would corrupt the bucket/schema contract. Only options
     * that tune flush/compaction behaviour of the writer are applied.
     */
    public static final Set<String> DYNAMIC_WRITE_PROP_KEYS =
            Collections.unmodifiableSet(
                    new LinkedHashSet<>(
                            Arrays.asList(
                                    CoreOptions.NUM_SORTED_RUNS_COMPACTION_TRIGGER.key(),
                                    CoreOptions.NUM_SORTED_RUNS_STOP_TRIGGER.key(),
                                    CoreOptions.COMPACTION_MAX_SIZE_AMPLIFICATION_PERCENT.key(),
                                    CoreOptions.COMPACTION_SIZE_RATIO.key(),
                                    CoreOptions.COMPACTION_MIN_FILE_NUM.key(),
                                    CoreOptions.COMPACTION_OPTIMIZATION_INTERVAL.key(),
                                    CoreOptions.FULL_COMPACTION_DELTA_COMMITS.key(),
                                    CoreOptions.COMMIT_FORCE_COMPACT.key(),
                                    // Backported in paimon-bundle 1.1.1-ly.1 (upstream PR #6464);
                                    // keep literal so connector compiles against upstream 1.1.1
                                    // too.
                                    "commit.discard-duplicate-files",
                                    CoreOptions.WRITE_ONLY.key(),
                                    CoreOptions.WRITE_BUFFER_SIZE.key(),
                                    CoreOptions.WRITE_BUFFER_SPILLABLE.key(),
                                    CoreOptions.LOCAL_MERGE_BUFFER_SIZE.key(),
                                    CoreOptions.SORT_SPILL_BUFFER_SIZE.key(),
                                    CoreOptions.TARGET_FILE_SIZE.key())));

    /**
     * Runtime writer properties from {@code paimon.table.write-props}, filtered to the options that
     * are safe to apply on an existing table.
     */
    public Map<String, String> getDynamicWriteProps() {
        return filterDynamicWriteProps(this.writeProps);
    }

    /**
     * Same as {@link #getDynamicWriteProps()}, while skipping options rejected by Paimon {@code
     * SchemaValidation.validateBucket} on the loaded table (e.g. {@code
     * full-compaction.delta-commits} on {@code bucket = -1} append-only tables).
     */
    public Map<String, String> getDynamicWriteProps(FileStoreTable table) {
        Map<String, String> dynamic = filterDynamicWriteProps(this.writeProps);
        if (dynamic.isEmpty() || table == null) {
            return dynamic;
        }
        if (table.coreOptions().bucket() == -1
                && table.schema().primaryKeys().isEmpty()
                && dynamic.containsKey(CoreOptions.FULL_COMPACTION_DELTA_COMMITS.key())) {
            Map<String, String> copy = new HashMap<>(dynamic);
            copy.remove(CoreOptions.FULL_COMPACTION_DELTA_COMMITS.key());
            return copy;
        }
        return dynamic;
    }

    static Map<String, String> filterDynamicWriteProps(Map<String, String> writeProps) {
        if (writeProps == null || writeProps.isEmpty()) {
            return Collections.emptyMap();
        }
        Map<String, String> dynamic = new HashMap<>();
        for (Map.Entry<String, String> entry : writeProps.entrySet()) {
            String key = entry.getKey() == null ? null : entry.getKey().trim();
            if (key != null && entry.getValue() != null && DYNAMIC_WRITE_PROP_KEYS.contains(key)) {
                dynamic.put(key, entry.getValue());
            }
        }
        return dynamic;
    }

    /**
     * Merge options for SaveMode schema/table creation. {@code writeProps} wins on key conflict.
     *
     * @param tableOptions sink {@code table_options}
     * @param writeProps sink {@code paimon.table.write-props}
     * @return a new mutable map suitable for {@code Schema.Builder#options}
     */
    public static Map<String, String> mergeSchemaCreationOptions(
            Map<String, String> tableOptions, Map<String, String> writeProps) {
        Map<String, String> merged = new HashMap<>();
        if (tableOptions != null && !tableOptions.isEmpty()) {
            merged.putAll(tableOptions);
        }
        if (writeProps != null && !writeProps.isEmpty()) {
            merged.putAll(writeProps);
        }
        return merged;
    }
}
