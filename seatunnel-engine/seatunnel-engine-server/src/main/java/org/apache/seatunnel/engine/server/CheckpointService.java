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

package org.apache.seatunnel.engine.server;

import org.apache.seatunnel.engine.checkpoint.storage.PipelineState;
import org.apache.seatunnel.engine.checkpoint.storage.api.CheckpointStorage;
import org.apache.seatunnel.engine.checkpoint.storage.api.CheckpointStorageFactory;
import org.apache.seatunnel.engine.common.config.server.CheckpointConfig;
import org.apache.seatunnel.engine.common.utils.FactoryUtil;
import org.apache.seatunnel.engine.core.job.JobPipelineCheckpointData;
import org.apache.seatunnel.engine.core.job.RestoreMode;
import org.apache.seatunnel.engine.serializer.api.Serializer;
import org.apache.seatunnel.engine.serializer.protobuf.ProtoStuffSerializer;
import org.apache.seatunnel.engine.server.checkpoint.ActionState;
import org.apache.seatunnel.engine.server.checkpoint.ActionStateKey;
import org.apache.seatunnel.engine.server.checkpoint.ActionSubtaskState;
import org.apache.seatunnel.engine.server.checkpoint.CompletedCheckpoint;
import org.apache.seatunnel.engine.server.utils.CheckpointRestoreUtils;

import lombok.Getter;
import lombok.SneakyThrows;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.stream.Collectors;

/**
 * The service to manage the checkpoint data.
 *
 * <p>The service provides the APIs to get the latest checkpoint data of a job.
 */
public class CheckpointService {
    @Getter private CheckpointStorage checkpointStorage;
    private Serializer serializer = new ProtoStuffSerializer();

    @SneakyThrows
    public CheckpointService(CheckpointConfig config) {
        this.checkpointStorage =
                FactoryUtil.discoverFactory(
                                Thread.currentThread().getContextClassLoader(),
                                CheckpointStorageFactory.class,
                                config.getStorage().getStorage())
                        .create(config.getStorage().getStoragePluginConfig());
    }

    @SneakyThrows
    public List<CompletedCheckpoint> getLatestCheckpoint(String jobId) {
        List<PipelineState> pipelineStates = checkpointStorage.getLatestCheckpoint(jobId);
        return pipelineStates.stream()
                .map(this::deserializeCheckpoint)
                .sorted(Comparator.comparingInt(CompletedCheckpoint::getPipelineId))
                .collect(Collectors.toList());
    }

    /**
     * Get the latest checkpoint data of a job.
     *
     * <p>The checkpoint data contains the state of the job pipeline, including the state of each
     * action and subtask.
     *
     * @param jobId
     * @return
     */
    public List<JobPipelineCheckpointData> getLatestCheckpointData(String jobId) {
        return toJobPipelineCheckpointData(getLatestCheckpoint(jobId));
    }

    /**
     * Get the latest checkpoint data of a job after filtering by restore mode.
     *
     * @param jobId job id
     * @param restoreMode restore mode used to filter eligible checkpoint types
     * @return latest restore-eligible checkpoint data for each pipeline, ordered by pipeline id
     */
    public List<JobPipelineCheckpointData> getLatestCheckpointData(
            String jobId, RestoreMode restoreMode) {
        return toJobPipelineCheckpointData(getLatestCheckpointsForRestore(jobId, restoreMode));
    }

    /**
     * Holds both the parsed {@link JobPipelineCheckpointData} (for DAG/source restoration) and the
     * raw {@link PipelineState} per pipelineId (for transient reuse in {@code CheckpointManager}
     * without a second storage scan).
     */
    public static final class RestoreCheckpointBundle {
        private final List<JobPipelineCheckpointData> pipelineCheckpoints;
        private final Map<Integer, PipelineState> pipelineStates;

        public RestoreCheckpointBundle(
                List<JobPipelineCheckpointData> pipelineCheckpoints,
                Map<Integer, PipelineState> pipelineStates) {
            this.pipelineCheckpoints = pipelineCheckpoints;
            this.pipelineStates = pipelineStates;
        }

        public List<JobPipelineCheckpointData> getPipelineCheckpoints() {
            return pipelineCheckpoints;
        }

        public Map<Integer, PipelineState> getPipelineStates() {
            return pipelineStates;
        }

        public boolean isEmpty() {
            return pipelineCheckpoints == null || pipelineCheckpoints.isEmpty();
        }
    }

    /**
     * Loads the latest restore-eligible checkpoint per pipeline using reverse checkpointId order
     * lookup, returning both the parser DTOs and raw {@link PipelineState}s in a single pass.
     */
    @SneakyThrows
    public RestoreCheckpointBundle getLatestRestoreCheckpointBundle(
            String jobId, RestoreMode restoreMode) {
        Map<PipelineState, CompletedCheckpoint> decodedCache = new IdentityHashMap<>();
        List<PipelineState> matchedStates =
                checkpointStorage.getLatestCheckpointsByPredicate(
                        jobId,
                        state -> {
                            CompletedCheckpoint checkpoint = deserializeCheckpoint(state);
                            decodedCache.put(state, checkpoint);
                            return CheckpointRestoreUtils.matchesRestoreCheckpointType(
                                    checkpoint.getCheckpointType(), restoreMode);
                        });
        if (matchedStates == null || matchedStates.isEmpty()) {
            return new RestoreCheckpointBundle(Collections.emptyList(), Collections.emptyMap());
        }
        Map<Integer, List<PipelineState>> byPipeline = new HashMap<>();
        for (PipelineState state : matchedStates) {
            CompletedCheckpoint checkpoint =
                    decodedCache.computeIfAbsent(state, this::deserializeCheckpoint);
            if (!CheckpointRestoreUtils.matchesRestoreCheckpointType(
                    checkpoint.getCheckpointType(), restoreMode)) {
                continue;
            }
            byPipeline
                    .computeIfAbsent(checkpoint.getPipelineId(), k -> new ArrayList<>())
                    .add(state);
        }
        Comparator<PipelineState> stateComparator =
                Comparator.comparingLong((PipelineState s) -> decodedCache.get(s).getCheckpointId())
                        .thenComparingLong(
                                (PipelineState s) -> decodedCache.get(s).getCompletedTimestamp());

        List<PipelineState> winners =
                byPipeline.values().stream()
                        .map(list -> list.stream().max(stateComparator))
                        .filter(Optional::isPresent)
                        .map(Optional::get)
                        .sorted(Comparator.comparingInt(s -> decodedCache.get(s).getPipelineId()))
                        .collect(Collectors.toList());

        List<CompletedCheckpoint> checkpoints = new ArrayList<>(winners.size());
        Map<Integer, PipelineState> statesByPipelineId = new LinkedHashMap<>();
        for (PipelineState winner : winners) {
            CompletedCheckpoint checkpoint = decodedCache.get(winner);
            checkpoints.add(checkpoint);
            statesByPipelineId.put(checkpoint.getPipelineId(), winner);
        }
        return new RestoreCheckpointBundle(
                toJobPipelineCheckpointData(checkpoints),
                Collections.unmodifiableMap(statesByPipelineId));
    }

    /**
     * Returns the latest restore-eligible checkpoint for each pipeline of a job.
     *
     * <p>Selection rules:
     *
     * <ul>
     *   <li>scan per pipeline in descending checkpointId order via {@link
     *       CheckpointStorage#getLatestCheckpointsByPredicate}
     *   <li>filter checkpoints by {@link CheckpointRestoreUtils#matchesRestoreCheckpointType}
     *   <li>select the latest checkpoint within each pipeline by checkpoint id, then completed
     *       timestamp as tie-breaker
     *   <li>sort the final result by pipeline id
     * </ul>
     */
    @SneakyThrows
    public List<CompletedCheckpoint> getLatestCheckpointsForRestore(
            String jobId, RestoreMode restoreMode) {
        Map<PipelineState, CompletedCheckpoint> decodedCache = new IdentityHashMap<>();
        return checkpointStorage
                .getLatestCheckpointsByPredicate(
                        jobId,
                        state -> {
                            CompletedCheckpoint checkpoint = deserializeCheckpoint(state);
                            decodedCache.put(state, checkpoint);
                            return CheckpointRestoreUtils.matchesRestoreCheckpointType(
                                    checkpoint.getCheckpointType(), restoreMode);
                        })
                .stream()
                .map(state -> decodedCache.computeIfAbsent(state, this::deserializeCheckpoint))
                .filter(
                        checkpoint ->
                                CheckpointRestoreUtils.matchesRestoreCheckpointType(
                                        checkpoint.getCheckpointType(), restoreMode))
                .collect(Collectors.groupingBy(CompletedCheckpoint::getPipelineId))
                .values()
                .stream()
                .map(
                        checkpoints ->
                                checkpoints.stream()
                                        .max(
                                                Comparator.comparingLong(
                                                                CompletedCheckpoint
                                                                        ::getCheckpointId)
                                                        .thenComparingLong(
                                                                CompletedCheckpoint
                                                                        ::getCompletedTimestamp)))
                .filter(Optional::isPresent)
                .map(Optional::get)
                .sorted(Comparator.comparingInt(CompletedCheckpoint::getPipelineId))
                .collect(Collectors.toList());
    }

    private CompletedCheckpoint deserializeCheckpoint(PipelineState pipelineState) {
        try {
            return serializer.deserialize(pipelineState.getStates(), CompletedCheckpoint.class);
        } catch (IOException e) {
            throw new RuntimeException(e);
        }
    }

    private List<JobPipelineCheckpointData> toJobPipelineCheckpointData(
            List<CompletedCheckpoint> checkpoints) {
        return checkpoints.stream()
                .map(
                        checkpoint -> {
                            Map<String, JobPipelineCheckpointData.ActionState> taskStates =
                                    new HashMap<>();
                            for (ActionStateKey stateKey : checkpoint.getTaskStates().keySet()) {
                                ActionState taskState = checkpoint.getTaskStates().get(stateKey);
                                List<JobPipelineCheckpointData.ActionSubtaskState> subtaskStates =
                                        taskState.getSubtaskStates().stream()
                                                .map(
                                                        state -> {
                                                            if (state == null) {
                                                                return null;
                                                            }
                                                            return new JobPipelineCheckpointData
                                                                    .ActionSubtaskState(
                                                                    state.getIndex(),
                                                                    state.getState());
                                                        })
                                                .collect(Collectors.toList());
                                ActionSubtaskState coordinatorState =
                                        taskState.getCoordinatorState();
                                JobPipelineCheckpointData.ActionState actionState =
                                        new JobPipelineCheckpointData.ActionState(
                                                coordinatorState == null
                                                        ? null
                                                        : coordinatorState.getState(),
                                                subtaskStates);
                                taskStates.put(stateKey.getName(), actionState);
                            }
                            return JobPipelineCheckpointData.builder()
                                    .jobId(checkpoint.getJobId())
                                    .pipelineId(checkpoint.getPipelineId())
                                    .checkpointId(checkpoint.getCheckpointId())
                                    .checkpointType(checkpoint.getCheckpointType())
                                    .triggerTimestamp(checkpoint.getCheckpointTimestamp())
                                    .completedTimestamp(checkpoint.getCompletedTimestamp())
                                    .taskStates(taskStates)
                                    .build();
                        })
                .collect(Collectors.toList());
    }
}
