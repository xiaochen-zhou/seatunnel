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

package org.apache.seatunnel.connectors.seatunnel.paimon.handler;

import org.apache.seatunnel.shade.org.apache.commons.lang3.StringUtils;

import org.apache.seatunnel.api.common.SeaTunnelAPIErrorCode;
import org.apache.seatunnel.api.sink.DataSaveMode;
import org.apache.seatunnel.api.sink.DefaultSaveModeHandler;
import org.apache.seatunnel.api.sink.SchemaSaveMode;
import org.apache.seatunnel.api.table.catalog.Catalog;
import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.catalog.TablePath;
import org.apache.seatunnel.common.constants.JobMode;
import org.apache.seatunnel.connectors.seatunnel.paimon.catalog.PaimonCatalog;
import org.apache.seatunnel.connectors.seatunnel.paimon.config.PaimonSinkOptions;
import org.apache.seatunnel.connectors.seatunnel.paimon.exception.PaimonConnectorErrorCode;
import org.apache.seatunnel.connectors.seatunnel.paimon.exception.PaimonConnectorException;
import org.apache.seatunnel.connectors.seatunnel.paimon.sink.SupportLoadTable;
import org.apache.seatunnel.connectors.seatunnel.paimon.utils.PaimonOverwritePartitionValidator;

import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.Table;
import org.apache.paimon.utils.BranchManager;

import lombok.extern.slf4j.Slf4j;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;

@Slf4j
public class PaimonSaveModeHandler extends DefaultSaveModeHandler {

    private SupportLoadTable<Table> supportLoadTable;
    private Catalog catalog;
    private CatalogTable catalogTable;
    private String branch;
    private final Map<String, String> overwritePartition;
    private final JobMode jobMode;

    public PaimonSaveModeHandler(
            SupportLoadTable supportLoadTable,
            SchemaSaveMode schemaSaveMode,
            DataSaveMode dataSaveMode,
            Catalog catalog,
            CatalogTable catalogTable,
            String customSql,
            String branch) {
        this(
                supportLoadTable,
                schemaSaveMode,
                dataSaveMode,
                catalog,
                catalogTable,
                customSql,
                branch,
                Collections.emptyMap(),
                null);
    }

    public PaimonSaveModeHandler(
            SupportLoadTable supportLoadTable,
            SchemaSaveMode schemaSaveMode,
            DataSaveMode dataSaveMode,
            Catalog catalog,
            CatalogTable catalogTable,
            String customSql,
            String branch,
            Map<String, String> overwritePartition,
            JobMode jobMode) {
        super(schemaSaveMode, dataSaveMode, catalog, catalogTable, customSql);
        this.supportLoadTable = supportLoadTable;
        this.catalog = catalog;
        this.catalogTable = catalogTable;
        this.branch = branch;
        this.overwritePartition =
                overwritePartition == null || overwritePartition.isEmpty()
                        ? Collections.emptyMap()
                        : Collections.unmodifiableMap(new LinkedHashMap<>(overwritePartition));
        this.jobMode = jobMode;
    }

    @Override
    public void handleSchemaSaveMode() {
        checkBranchSaveMode();
        super.handleSchemaSaveMode();
        TablePath tablePath = catalogTable.getTablePath();
        Table paimonTable = ((PaimonCatalog) catalog).getPaimonTable(tablePath);
        Table loadTable = this.supportLoadTable.getLoadTable();
        if (loadTable == null || this.schemaSaveMode == SchemaSaveMode.RECREATE_SCHEMA) {
            if (isNonMainBranch()) {
                paimonTable = ((FileStoreTable) paimonTable).switchToBranch(branch);
            }
            this.supportLoadTable.setLoadTable(paimonTable);
        }
    }

    @Override
    public void handleDataSaveMode() {
        checkBranchSaveMode();
        validateOverwritePartitionPrecheck();
        super.handleDataSaveMode();
    }

    private void validateOverwritePartitionPrecheck() {
        if (overwritePartition.isEmpty()) {
            return;
        }
        if (JobMode.STREAMING.equals(jobMode)) {
            throw new PaimonConnectorException(
                    SeaTunnelAPIErrorCode.CONFIG_VALIDATION_FAILED,
                    String.format(
                            "'%s' is only supported in BATCH mode, not STREAMING mode (table: %s).",
                            PaimonSinkOptions.OVERWRITE_PARTITION.key(), tablePath));
        }
        if (this.dataSaveMode == DataSaveMode.DROP_DATA) {
            throw new PaimonConnectorException(
                    SeaTunnelAPIErrorCode.CONFIG_VALIDATION_FAILED,
                    String.format(
                            "'%s' cannot be combined with data_save_mode=DROP_DATA (table: %s); use data_save_mode=APPEND_DATA.",
                            PaimonSinkOptions.OVERWRITE_PARTITION.key(), tablePath));
        }
        if (this.schemaSaveMode == SchemaSaveMode.RECREATE_SCHEMA) {
            throw new PaimonConnectorException(
                    SeaTunnelAPIErrorCode.CONFIG_VALIDATION_FAILED,
                    String.format(
                            "'%s' cannot be combined with schema_save_mode=RECREATE_SCHEMA (table: %s).",
                            PaimonSinkOptions.OVERWRITE_PARTITION.key(), tablePath));
        }
        if (!catalog.tableExists(tablePath)) {
            return;
        }
        FileStoreTable table = (FileStoreTable) ((PaimonCatalog) catalog).getPaimonTable(tablePath);
        Map<String, String> canonical =
                PaimonOverwritePartitionValidator.resolveAndValidatePartition(
                        tablePath.toString(), table, overwritePartition);
        PaimonOverwritePartitionValidator.validateSchemaCompatibility(
                tablePath.toString(), catalogTable, table);
        log.info(
                "Pre-validated Paimon atomic overwrite-partition {} on table {} (existing data untouched until atomic batch commit).",
                canonical,
                tablePath);
    }

    @Override
    public void handleSchemaSaveModeWithRestore() {
        checkBranchSaveMode();
        super.handleSchemaSaveModeWithRestore();
    }

    private boolean isNonMainBranch() {
        return StringUtils.isNotEmpty(branch)
                && !BranchManager.DEFAULT_MAIN_BRANCH.equalsIgnoreCase(branch);
    }

    private void checkBranchSaveMode() {
        if (!isNonMainBranch()) {
            return;
        }
        if (!catalog.tableExists(tablePath)) {
            throw unsupportedBranchSaveMode(
                    "The main table must exist before writing to a non-main branch.");
        }
        Table paimonTable = ((PaimonCatalog) catalog).getPaimonTable(tablePath);
        if (!((FileStoreTable) paimonTable).branchManager().branchExists(branch)) {
            throw new PaimonConnectorException(
                    PaimonConnectorErrorCode.BRANCH_NOT_EXISTS,
                    String.format(
                            "Specified branch '%s' of table '%s' does not exist.",
                            branch, tablePath));
        }
        if (this.schemaSaveMode == SchemaSaveMode.RECREATE_SCHEMA) {
            throw unsupportedBranchSaveMode(
                    "schema_save_mode=RECREATE_SCHEMA would drop and recreate the main table.");
        }
        if (this.dataSaveMode == DataSaveMode.DROP_DATA) {
            throw unsupportedBranchSaveMode(
                    "data_save_mode=DROP_DATA would truncate the main table.");
        }
        if (!overwritePartition.isEmpty()) {
            throw unsupportedBranchSaveMode(
                    String.format(
                            "'%s' is not supported on a non-main branch.",
                            PaimonSinkOptions.OVERWRITE_PARTITION.key()));
        }
    }

    private PaimonConnectorException unsupportedBranchSaveMode(String reason) {
        return new PaimonConnectorException(
                PaimonConnectorErrorCode.UNSUPPORTED_BRANCH_SAVE_MODE,
                String.format(
                        "Paimon branch '%s' does not support this save mode for table '%s'. %s",
                        branch, tablePath, reason));
    }
}
