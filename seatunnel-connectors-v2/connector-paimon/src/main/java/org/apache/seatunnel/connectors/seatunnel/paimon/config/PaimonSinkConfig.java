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

import java.util.ArrayList;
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

    // Preserve JDK-computed serialVersionUID from before dynamic write-props support was added,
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
     * Table-creation / physical layout / connector-private options that must NOT be dynamically
     * overlaid on an existing Paimon table via {@link org.apache.paimon.table.Table#copy(Map)}.
     *
     * <p>Built as a blacklist anchored on Paimon's own {@link CoreOptions#IMMUTABLE_OPTIONS} plus
     * {@code bucket} (rejected by {@code AbstractFileStoreTable.checkImmutability}) and physical
     * layout / connector-internal keys, so all other official Paimon dynamic options (such as
     * {@code snapshot.num-retained.min/max}, compaction, write buffer, manifest tuning, etc.) pass
     * through automatically without maintaining a hardcoded whitelist.
     */
    public static final Set<String> NON_DYNAMIC_WRITE_PROP_KEYS = buildNonDynamicWritePropKeys();

    private static Set<String> buildNonDynamicWritePropKeys() {
        Set<String> keys = new LinkedHashSet<>(CoreOptions.IMMUTABLE_OPTIONS);
        keys.add(CoreOptions.BUCKET.key());
        keys.add(CoreOptions.PATH.key());
        keys.add(CoreOptions.FILE_FORMAT.key());
        keys.add(CoreOptions.FILE_COMPRESSION.key());
        keys.add(CoreOptions.CHANGELOG_PRODUCER.key());
        keys.add(PaimonSinkOptions.CHANGELOG_TMP_PATH);
        return Collections.unmodifiableSet(keys);
    }

    /**
     * Runtime writer properties from {@code paimon.table.write-props}, passing through all options
     * except immutable / physical layout keys in {@link #NON_DYNAMIC_WRITE_PROP_KEYS}.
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
            log.info(
                    "Skipping '{}' on unaware-bucket (bucket=-1) append-only Paimon table.",
                    CoreOptions.FULL_COMPACTION_DELTA_COMMITS.key());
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
        List<String> skippedImmutable = new ArrayList<>();
        List<String> skippedInvalid = new ArrayList<>();
        for (Map.Entry<String, String> entry : writeProps.entrySet()) {
            String rawKey = entry.getKey();
            String key = rawKey == null ? null : rawKey.trim();
            if (key == null || key.isEmpty() || entry.getValue() == null) {
                skippedInvalid.add(rawKey == null ? "<null>" : rawKey);
                continue;
            }
            if (NON_DYNAMIC_WRITE_PROP_KEYS.contains(key)) {
                skippedImmutable.add(key);
                continue;
            }
            dynamic.put(key, entry.getValue());
        }
        if (!skippedImmutable.isEmpty()) {
            log.info(
                    "Skipping non-dynamic Paimon write properties on existing table: {}",
                    skippedImmutable);
        }
        if (!skippedInvalid.isEmpty()) {
            log.warn(
                    "Ignoring Paimon write properties with blank key or null value: {}",
                    skippedInvalid);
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
