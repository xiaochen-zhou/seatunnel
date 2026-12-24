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

package org.apache.seatunnel.connectors.seatunnel.paimon.utils;

import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.type.SeaTunnelDataType;
import org.apache.seatunnel.api.table.type.SeaTunnelRowType;
import org.apache.seatunnel.connectors.seatunnel.paimon.config.PaimonSinkOptions;

import org.apache.paimon.partition.PartitionPredicate;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataType;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

/**
 * Shared validation for static partition atomic overwrite ({@code paimon.table.overwrite-partition}
 * via Paimon {@code TableCommitImpl#withOverwrite}).
 */
public final class PaimonOverwritePartitionValidator {

    private PaimonOverwritePartitionValidator() {}

    /**
     * Validate that the target table is partitioned, every configured key belongs to the table's
     * partition keys (case-insensitive), ALL physical partition keys are specified (preventing
     * accidental multi-partition prefix wipes), and every partition value parses cleanly against
     * Paimon's partition column type.
     */
    public static Map<String, String> resolveAndValidatePartition(
            String tableName, FileStoreTable table, Map<String, String> partitionSpec) {
        if (partitionSpec == null || partitionSpec.isEmpty()) {
            throw new IllegalArgumentException(
                    String.format(
                            "Invalid '%s' for Paimon table %s: partition spec must not be empty.",
                            PaimonSinkOptions.OVERWRITE_PARTITION.key(), tableName));
        }
        List<String> tablePartitionKeys = table.partitionKeys();
        if (tablePartitionKeys == null || tablePartitionKeys.isEmpty()) {
            throw new IllegalArgumentException(
                    String.format(
                            "Paimon table %s is not a partitioned table; cannot apply '%s'=%s.",
                            tableName, PaimonSinkOptions.OVERWRITE_PARTITION.key(), partitionSpec));
        }
        Map<String, String> lowerToCanonical = new HashMap<>();
        for (String pk : tablePartitionKeys) {
            lowerToCanonical.put(pk.toLowerCase(Locale.ROOT), pk);
        }
        Map<String, String> canonical = new LinkedHashMap<>();
        for (Map.Entry<String, String> entry : partitionSpec.entrySet()) {
            String key = entry.getKey() == null ? "" : entry.getKey().trim();
            String value = entry.getValue() == null ? "" : entry.getValue().trim();
            if (key.isEmpty() || value.isEmpty()) {
                throw new IllegalArgumentException(
                        String.format(
                                "Invalid '%s' for Paimon table %s: partition key and value must be non-blank, got key='%s', value='%s'.",
                                PaimonSinkOptions.OVERWRITE_PARTITION.key(),
                                tableName,
                                entry.getKey(),
                                entry.getValue()));
            }
            String canonicalKey = lowerToCanonical.get(key.toLowerCase(Locale.ROOT));
            if (canonicalKey == null) {
                throw new IllegalArgumentException(
                        String.format(
                                "Unknown partition key '%s' in '%s' for Paimon table %s; valid partition keys are %s.",
                                key,
                                PaimonSinkOptions.OVERWRITE_PARTITION.key(),
                                tableName,
                                tablePartitionKeys));
            }
            if (canonical.containsKey(canonicalKey)) {
                throw new IllegalArgumentException(
                        String.format(
                                "Duplicate partition key '%s' (case-insensitive) in '%s' for Paimon table %s.",
                                key, PaimonSinkOptions.OVERWRITE_PARTITION.key(), tableName));
            }
            canonical.put(canonicalKey, value);
        }
        if (canonical.size() < tablePartitionKeys.size()) {
            List<String> missing = new ArrayList<>();
            for (String pk : tablePartitionKeys) {
                if (!canonical.containsKey(pk)) {
                    missing.add(pk);
                }
            }
            throw new IllegalArgumentException(
                    String.format(
                            "Invalid '%s'=%s for Paimon table %s: must specify all partition keys %s to prevent unintended multi-partition overwrite (missing: %s).",
                            PaimonSinkOptions.OVERWRITE_PARTITION.key(),
                            partitionSpec,
                            tableName,
                            tablePartitionKeys,
                            missing));
        }
        // Fail fast if any partition value cannot be parsed into Paimon's physical partition type
        try {
            PartitionPredicate.createPartitionPredicate(
                    canonical,
                    table.schema().logicalPartitionType(),
                    table.coreOptions().partitionDefaultName());
        } catch (Exception e) {
            throw new IllegalArgumentException(
                    String.format(
                            "Invalid partition value in '%s'=%s for Paimon table %s (partition type: %s): %s",
                            PaimonSinkOptions.OVERWRITE_PARTITION.key(),
                            canonical,
                            tableName,
                            table.schema().logicalPartitionType(),
                            e.getMessage()),
                    e);
        }
        return Collections.unmodifiableMap(canonical);
    }

    /**
     * Pre-check upstream {@link CatalogTable} schema against physical {@link FileStoreTable} schema
     * using the same rules as {@link RowConverter#reconvert} (field count, exact field name match,
     * and {@link org.apache.paimon.types.DataTypeRoot} equality), so mismatches fail before any
     * source data is read.
     */
    public static void validateSchemaCompatibility(
            String tableName, CatalogTable catalogTable, FileStoreTable table) {
        if (catalogTable == null || catalogTable.getTableSchema() == null) {
            return;
        }
        SeaTunnelRowType sourceRowType = catalogTable.getTableSchema().toPhysicalRowDataType();
        if (sourceRowType == null || sourceRowType.getTotalFields() == 0) {
            return;
        }
        List<DataField> sinkFields = table.schema().fields();
        if (sourceRowType.getTotalFields() != sinkFields.size()) {
            throw new IllegalArgumentException(
                    String.format(
                            "Upstream field count (%d) does not match Paimon table %s field count (%d) under '%s'.",
                            sourceRowType.getTotalFields(),
                            tableName,
                            sinkFields.size(),
                            PaimonSinkOptions.OVERWRITE_PARTITION.key()));
        }
        Map<String, SeaTunnelDataType<?>> sourceFieldTypes =
                new HashMap<>(sourceRowType.getTotalFields() * 2);
        for (int i = 0; i < sourceRowType.getTotalFields(); i++) {
            sourceFieldTypes.put(sourceRowType.getFieldName(i), sourceRowType.getFieldType(i));
        }
        for (DataField sinkField : sinkFields) {
            SeaTunnelDataType<?> sourceType = sourceFieldTypes.get(sinkField.name());
            if (sourceType == null) {
                throw new IllegalArgumentException(
                        String.format(
                                "Paimon table %s column '%s' (case-sensitive) is missing from upstream schema %s under '%s'.",
                                tableName,
                                sinkField.name(),
                                java.util.Arrays.toString(sourceRowType.getFieldNames()),
                                PaimonSinkOptions.OVERWRITE_PARTITION.key()));
            }
            DataType expectedPaimonType = RowTypeConverter.reconvert(sinkField.name(), sourceType);
            if (!expectedPaimonType.getTypeRoot().equals(sinkField.type().getTypeRoot())) {
                throw new IllegalArgumentException(
                        String.format(
                                "Paimon table %s column '%s' type mismatch under '%s': upstream is %s (%s), physical table is %s.",
                                tableName,
                                sinkField.name(),
                                PaimonSinkOptions.OVERWRITE_PARTITION.key(),
                                sourceType.getSqlType(),
                                expectedPaimonType.getTypeRoot(),
                                sinkField.type().asSQLString()));
            }
        }
    }
}
