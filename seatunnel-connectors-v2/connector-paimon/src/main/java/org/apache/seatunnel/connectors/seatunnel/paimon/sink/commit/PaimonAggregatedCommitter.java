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

import org.apache.seatunnel.api.sink.SinkAggregatedCommitter;
import org.apache.seatunnel.api.sink.SupportMultiTableSinkAggregatedCommitter;
import org.apache.seatunnel.common.constants.JobMode;
import org.apache.seatunnel.connectors.seatunnel.paimon.config.PaimonHadoopConfiguration;
import org.apache.seatunnel.connectors.seatunnel.paimon.config.PaimonSinkOptions;
import org.apache.seatunnel.connectors.seatunnel.paimon.exception.PaimonConnectorErrorCode;
import org.apache.seatunnel.connectors.seatunnel.paimon.exception.PaimonConnectorException;
import org.apache.seatunnel.connectors.seatunnel.paimon.security.PaimonSecurityContext;
import org.apache.seatunnel.connectors.seatunnel.paimon.utils.PaimonOverwritePartitionValidator;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.Table;
import org.apache.paimon.table.sink.CommitMessage;
import org.apache.paimon.table.sink.TableCommitImpl;

import lombok.extern.slf4j.Slf4j;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.TreeMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.stream.Collectors;

/** Paimon connector aggregated committer class */
@Slf4j
public class PaimonAggregatedCommitter
        implements SinkAggregatedCommitter<PaimonCommitInfo, PaimonAggregatedCommitInfo>,
                SupportMultiTableSinkAggregatedCommitter {

    private static final long serialVersionUID = 1L;

    private final FileStoreTable table;

    private final Map<String, String> overwritePartition;

    private final JobMode jobMode;

    private transient Long committedOverwriteCheckpointId;

    public PaimonAggregatedCommitter(
            Table table, PaimonHadoopConfiguration paimonHadoopConfiguration) {
        this(table, paimonHadoopConfiguration, Collections.emptyMap(), null);
    }

    public PaimonAggregatedCommitter(
            Table table,
            PaimonHadoopConfiguration paimonHadoopConfiguration,
            Map<String, String> overwritePartition,
            JobMode jobMode) {
        this.table = (FileStoreTable) table;
        this.overwritePartition =
                overwritePartition == null || overwritePartition.isEmpty()
                        ? Collections.emptyMap()
                        : Collections.unmodifiableMap(new LinkedHashMap<>(overwritePartition));
        this.jobMode = jobMode;
        PaimonSecurityContext.shouldEnableKerberos(paimonHadoopConfiguration);
    }

    private Map<String, String> effectiveOverwritePartition() {
        return overwritePartition == null ? Collections.emptyMap() : overwritePartition;
    }

    private void logEmptyOverwriteIfApplicable() {
        Map<String, String> effectiveOverwrite = effectiveOverwritePartition();
        if (!effectiveOverwrite.isEmpty()) {
            log.warn(
                    "Skipping Paimon '{}'={} on table {} because 0 records were written; existing partition data is preserved.",
                    PaimonSinkOptions.OVERWRITE_PARTITION.key(),
                    effectiveOverwrite,
                    table == null ? "<unknown>" : table.name());
        }
    }

    @Override
    public List<PaimonAggregatedCommitInfo> commit(
            List<PaimonAggregatedCommitInfo> aggregatedCommitInfo) throws IOException {
        return commitInternal(aggregatedCommitInfo, false);
    }

    @Override
    public List<PaimonAggregatedCommitInfo> restoreCommit(
            List<PaimonAggregatedCommitInfo> aggregatedCommitInfo) throws IOException {
        return commitInternal(aggregatedCommitInfo, true);
    }

    private List<PaimonAggregatedCommitInfo> commitInternal(
            List<PaimonAggregatedCommitInfo> aggregatedCommitInfo, boolean restore) {
        if (aggregatedCommitInfo == null || aggregatedCommitInfo.isEmpty()) {
            logEmptyOverwriteIfApplicable();
            return Collections.emptyList();
        }
        Map<String, List<PaimonAggregatedCommitInfo>> groupedByUser =
                aggregatedCommitInfo.stream()
                        .filter(Objects::nonNull)
                        .filter(info -> info.getCommitUser() != null)
                        .collect(
                                Collectors.groupingBy(
                                        PaimonAggregatedCommitInfo::getCommitUser,
                                        LinkedHashMap::new,
                                        Collectors.toList()));
        if (groupedByUser.isEmpty()) {
            logEmptyOverwriteIfApplicable();
            return Collections.emptyList();
        }
        if (!effectiveOverwritePartition().isEmpty() && groupedByUser.size() > 1) {
            throw new PaimonConnectorException(
                    PaimonConnectorErrorCode.TABLE_WRITE_COMMIT_FAILED,
                    String.format(
                            "'%s' requires a single commit user per batch job, but received %d commit users.",
                            PaimonSinkOptions.OVERWRITE_PARTITION.key(), groupedByUser.size()));
        }
        groupedByUser.forEach((commitUser, infos) -> commit(commitUser, infos, restore));
        return Collections.emptyList();
    }

    private void commit(
            String commitUser,
            List<PaimonAggregatedCommitInfo> aggregatedCommitInfo,
            boolean restore) {
        Map<Long, List<CommitMessage>> committablesMap = mergeCommittables(aggregatedCommitInfo);
        if (committablesMap.isEmpty()) {
            logEmptyOverwriteIfApplicable();
            return;
        }
        Map<String, String> effectiveOverwrite = effectiveOverwritePartition();
        if (!effectiveOverwrite.isEmpty()) {
            commitAtomicOverwrite(commitUser, committablesMap, effectiveOverwrite, restore);
            return;
        }
        try (TableCommitImpl tableCommit = table.newCommit(commitUser)) {
            PaimonSecurityContext.runSecured(
                    () -> {
                        if (restore) {
                            log.info(
                                    "Trying to restore commit Paimon states for user {} with checkpoints {}",
                                    commitUser,
                                    committablesMap.keySet());
                        } else {
                            log.debug("Trying to commit states streaming mode");
                        }
                        int committed = tableCommit.filterAndCommit(committablesMap);
                        if (restore) {
                            log.info(
                                    "Restore commit Paimon states finished for user {}, newly committed checkpoints: {}/{}",
                                    commitUser,
                                    committed,
                                    committablesMap.size());
                        }
                        return null;
                    });
        } catch (Exception e) {
            throw new PaimonConnectorException(
                    PaimonConnectorErrorCode.TABLE_WRITE_COMMIT_FAILED, e);
        }
    }

    private void commitAtomicOverwrite(
            String commitUser,
            Map<Long, List<CommitMessage>> committablesMap,
            Map<String, String> effectiveOverwrite,
            boolean restore) {
        if (JobMode.STREAMING.equals(jobMode)) {
            throw new PaimonConnectorException(
                    PaimonConnectorErrorCode.TABLE_WRITE_COMMIT_FAILED,
                    String.format(
                            "'%s' is only supported in BATCH mode, not STREAMING mode.",
                            PaimonSinkOptions.OVERWRITE_PARTITION.key()));
        }
        if (committablesMap.size() > 1) {
            throw new PaimonConnectorException(
                    PaimonConnectorErrorCode.TABLE_WRITE_COMMIT_FAILED,
                    String.format(
                            "'%s' requires a single batch commit, but received multiple checkpoints %s. Disable periodic checkpointing for batch overwrite jobs.",
                            PaimonSinkOptions.OVERWRITE_PARTITION.key(), committablesMap.keySet()));
        }
        Long checkpointId = committablesMap.keySet().iterator().next();
        if (committedOverwriteCheckpointId != null
                && !committedOverwriteCheckpointId.equals(checkpointId)) {
            throw new PaimonConnectorException(
                    PaimonConnectorErrorCode.TABLE_WRITE_COMMIT_FAILED,
                    String.format(
                            "'%s' does not allow multiple overwrite commits in one job (already committed checkpoint %d, refusing checkpoint %d). Disable periodic checkpointing for batch overwrite jobs.",
                            PaimonSinkOptions.OVERWRITE_PARTITION.key(),
                            committedOverwriteCheckpointId,
                            checkpointId));
        }
        Map<String, String> canonicalPartition =
                PaimonOverwritePartitionValidator.resolveAndValidatePartition(
                        table.name(), table, effectiveOverwrite);
        // Enforce static partition overwrite in Paimon FileStoreCommitImpl (Paimon 1.1.1 defaults
        // dynamic-partition-overwrite=true, which would ignore the static partition spec and
        // overwrite whatever partitions appear in written files).
        FileStoreTable commitTable =
                (FileStoreTable)
                        table.copy(
                                Collections.singletonMap(
                                        CoreOptions.DYNAMIC_PARTITION_OVERWRITE.key(), "false"));
        try (TableCommitImpl tableCommit = commitTable.newCommit(commitUser)) {
            PaimonSecurityContext.runSecured(
                    () -> {
                        tableCommit.withOverwrite(canonicalPartition);
                        int committed = tableCommit.filterAndCommit(committablesMap);
                        committedOverwriteCheckpointId = checkpointId;
                        log.info(
                                "Atomically overwrote Paimon partition {} on table {} (commitUser={}, checkpointId={}, restore={}, committed={}).",
                                canonicalPartition,
                                table.name(),
                                commitUser,
                                checkpointId,
                                restore,
                                committed);
                        return null;
                    });
        } catch (Exception e) {
            throw new PaimonConnectorException(
                    PaimonConnectorErrorCode.TABLE_WRITE_COMMIT_FAILED, e);
        }
    }

    @Override
    public PaimonAggregatedCommitInfo combine(List<PaimonCommitInfo> commitInfos) {
        if (commitInfos == null || commitInfos.isEmpty()) {
            return new PaimonAggregatedCommitInfo(new HashMap<>(), null);
        }
        String commitUser = null;
        Map<Long, List<CommitMessage>> commitTables = new HashMap<>();
        for (PaimonCommitInfo commitInfo : commitInfos) {
            if (commitInfo == null) {
                continue;
            }
            if (commitUser == null && commitInfo.getCommitUser() != null) {
                commitUser = commitInfo.getCommitUser();
            }
            if (commitInfo.getCheckpointId() == null || commitInfo.getCommittables() == null) {
                continue;
            }
            commitTables
                    .computeIfAbsent(
                            commitInfo.getCheckpointId(), id -> new CopyOnWriteArrayList<>())
                    .addAll(commitInfo.getCommittables());
        }
        return new PaimonAggregatedCommitInfo(commitTables, commitUser);
    }

    @Override
    public void abort(List<PaimonAggregatedCommitInfo> aggregatedCommitInfo) throws Exception {
        if (aggregatedCommitInfo == null || aggregatedCommitInfo.isEmpty()) {
            return;
        }
        aggregatedCommitInfo.stream()
                .filter(Objects::nonNull)
                .filter(info -> info.getCommitUser() != null)
                .collect(
                        Collectors.groupingBy(
                                PaimonAggregatedCommitInfo::getCommitUser,
                                LinkedHashMap::new,
                                Collectors.toList()))
                .forEach(this::abort);
    }

    private void abort(String commitUser, List<PaimonAggregatedCommitInfo> aggregatedCommitInfo) {
        Map<Long, List<CommitMessage>> committablesMap = mergeCommittables(aggregatedCommitInfo);
        if (committablesMap.isEmpty()) {
            return;
        }
        try (TableCommitImpl tableCommit = table.newCommit(commitUser)) {
            PaimonSecurityContext.runSecured(
                    () -> {
                        log.debug("Trying to abort states streaming mode");
                        committablesMap.values().forEach(tableCommit::abort);
                        return null;
                    });
        } catch (Exception e) {
            throw new PaimonConnectorException(
                    PaimonConnectorErrorCode.TABLE_WRITE_COMMIT_FAILED, e);
        }
    }

    private Map<Long, List<CommitMessage>> mergeCommittables(
            List<PaimonAggregatedCommitInfo> aggregatedCommitInfo) {
        Map<Long, List<CommitMessage>> committablesMap = new TreeMap<>();
        for (PaimonAggregatedCommitInfo info : aggregatedCommitInfo) {
            if (info == null || info.getCommittablesMap() == null) {
                continue;
            }
            info.getCommittablesMap()
                    .forEach(
                            (checkpointId, messages) -> {
                                if (checkpointId != null
                                        && messages != null
                                        && !messages.isEmpty()) {
                                    committablesMap
                                            .computeIfAbsent(checkpointId, id -> new ArrayList<>())
                                            .addAll(messages);
                                }
                            });
        }
        return committablesMap;
    }

    @Override
    public void close() throws IOException {}
}
