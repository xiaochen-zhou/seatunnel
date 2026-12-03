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
import org.apache.seatunnel.engine.checkpoint.storage.constants.StorageConstants;
import org.apache.seatunnel.engine.checkpoint.storage.exception.CheckpointStorageException;
import org.apache.seatunnel.engine.checkpoint.storage.localfile.LocalFileStorage;
import org.apache.seatunnel.engine.common.config.server.CheckpointConfig;
import org.apache.seatunnel.engine.core.checkpoint.CheckpointType;
import org.apache.seatunnel.engine.core.job.JobPipelineCheckpointData;
import org.apache.seatunnel.engine.core.job.RestoreMode;
import org.apache.seatunnel.engine.serializer.protobuf.ProtoStuffSerializer;
import org.apache.seatunnel.engine.server.checkpoint.CompletedCheckpoint;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.lang.reflect.Field;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

class CheckpointServiceTest {

    @Test
    void checkpointRestoreShouldSelectLatestCandidateAcrossCheckpointTypes() throws Exception {
        CheckpointService checkpointService = new CheckpointService(new CheckpointConfig());
        CheckpointStorage checkpointStorage =
                stubCheckpointStorage(
                        Arrays.asList(
                                toPipelineState(
                                        completedCheckpoint(
                                                "job-1", 1, 1L, CheckpointType.CHECKPOINT_TYPE)),
                                toPipelineState(
                                        completedCheckpoint(
                                                "job-1",
                                                1,
                                                Long.MAX_VALUE,
                                                CheckpointType.COMPLETED_POINT_TYPE))));
        setField(checkpointService, "checkpointStorage", checkpointStorage);

        List<JobPipelineCheckpointData> pipelineCheckpoints =
                checkpointService.getLatestCheckpointData("job-1", RestoreMode.CHECKPOINT);

        Assertions.assertEquals(1, pipelineCheckpoints.size());
        Assertions.assertEquals(Long.MAX_VALUE, pipelineCheckpoints.get(0).getCheckpointId());
        Assertions.assertEquals(
                CheckpointType.COMPLETED_POINT_TYPE,
                pipelineCheckpoints.get(0).getCheckpointType());
    }

    @Test
    void checkpointRestoreShouldIgnoreSavepointType() throws Exception {
        CheckpointService checkpointService = new CheckpointService(new CheckpointConfig());
        CheckpointStorage checkpointStorage =
                stubCheckpointStorage(
                        Collections.singletonList(
                                toPipelineState(
                                        completedCheckpoint(
                                                "job-2", 1, 11L, CheckpointType.SAVEPOINT_TYPE))));
        setField(checkpointService, "checkpointStorage", checkpointStorage);

        List<JobPipelineCheckpointData> pipelineCheckpoints =
                checkpointService.getLatestCheckpointData("job-2", RestoreMode.CHECKPOINT);

        Assertions.assertTrue(pipelineCheckpoints.isEmpty());
    }

    @Test
    void reverseOrderLookupStopsAtLatestMatchingCheckpointPerPipeline(@TempDir Path tempDir)
            throws Exception {
        Map<String, String> conf = new HashMap<>();
        conf.put(StorageConstants.STORAGE_NAME_SPACE, tempDir.toString());
        AtomicInteger readCount = new AtomicInteger(0);
        LocalFileStorage countingStorage =
                new LocalFileStorage(conf) {
                    @Override
                    public PipelineState deserializeCheckPointData(byte[] data)
                            throws java.io.IOException {
                        readCount.incrementAndGet();
                        return super.deserializeCheckPointData(data);
                    }
                };

        // Pipeline 1: checkpoints 1..10 (numeric 10 > 9!) plus savepoint 11 on top.
        for (long cpId = 1; cpId <= 10; cpId++) {
            countingStorage.storeCheckPoint(
                    toPipelineState(
                            completedCheckpoint("job-3", 1, cpId, CheckpointType.CHECKPOINT_TYPE)));
        }
        countingStorage.storeCheckPoint(
                toPipelineState(
                        completedCheckpoint("job-3", 1, 11L, CheckpointType.SAVEPOINT_TYPE)));
        // Pipeline 2: checkpoints 1..12 (latest is CHECKPOINT_TYPE = 12).
        for (long cpId = 1; cpId <= 12; cpId++) {
            countingStorage.storeCheckPoint(
                    toPipelineState(
                            completedCheckpoint("job-3", 2, cpId, CheckpointType.CHECKPOINT_TYPE)));
        }

        CheckpointService checkpointService = new CheckpointService(new CheckpointConfig());
        setField(checkpointService, "checkpointStorage", countingStorage);

        // Restore CHECKPOINT: pipeline 1 reads cp 11 (savepoint, skip) then cp 10 (hit, stop) = 2;
        // pipeline 2 reads cp 12 (hit, stop) = 1. Total = 3 reads instead of all 23 files!
        readCount.set(0);
        CheckpointService.RestoreCheckpointBundle bundle =
                checkpointService.getLatestRestoreCheckpointBundle("3", RestoreMode.CHECKPOINT);

        Assertions.assertEquals(3, readCount.get());
        Assertions.assertEquals(2, bundle.getPipelineCheckpoints().size());
        Assertions.assertEquals(1, bundle.getPipelineCheckpoints().get(0).getPipelineId());
        Assertions.assertEquals(10L, bundle.getPipelineCheckpoints().get(0).getCheckpointId());
        Assertions.assertEquals(2, bundle.getPipelineCheckpoints().get(1).getPipelineId());
        Assertions.assertEquals(12L, bundle.getPipelineCheckpoints().get(1).getCheckpointId());
        Assertions.assertEquals(2, bundle.getPipelineStates().size());
        Assertions.assertEquals(10L, bundle.getPipelineStates().get(1).getCheckpointId());
        Assertions.assertEquals(12L, bundle.getPipelineStates().get(2).getCheckpointId());

        // Restore SAVEPOINT on pipeline 1 only: cp 11 is savepoint so pipeline 1 stops in 1 read.
        readCount.set(0);
        List<PipelineState> p1Savepoint =
                countingStorage.getLatestCheckpointsByJobIdAndPipelineId(
                        "3",
                        "1",
                        state -> {
                            try {
                                CompletedCheckpoint cp =
                                        new ProtoStuffSerializer()
                                                .deserialize(
                                                        state.getStates(),
                                                        CompletedCheckpoint.class);
                                return cp.getCheckpointType() == CheckpointType.SAVEPOINT_TYPE;
                            } catch (Exception e) {
                                throw new RuntimeException(e);
                            }
                        });
        Assertions.assertEquals(1, readCount.get());
        Assertions.assertEquals(1, p1Savepoint.size());
        Assertions.assertEquals(11L, p1Savepoint.get(0).getCheckpointId());
    }

    @Test
    void reverseOrderLookupBreaksTiesByCompletedTimestamp(@TempDir Path tempDir) throws Exception {
        Map<String, String> conf = new HashMap<>();
        conf.put(StorageConstants.STORAGE_NAME_SPACE, tempDir.toString());
        LocalFileStorage storage = new LocalFileStorage(conf);

        CompletedCheckpoint older =
                new CompletedCheckpoint(
                        4L,
                        1,
                        50L,
                        1000L,
                        CheckpointType.CHECKPOINT_TYPE,
                        1000L,
                        Collections.emptyMap(),
                        Collections.emptyMap());
        CompletedCheckpoint newer =
                new CompletedCheckpoint(
                        4L,
                        1,
                        50L,
                        2000L,
                        CheckpointType.CHECKPOINT_TYPE,
                        2000L,
                        Collections.emptyMap(),
                        Collections.emptyMap());
        storage.storeCheckPoint(toPipelineState(older));
        Thread.sleep(5L);
        storage.storeCheckPoint(toPipelineState(newer));

        CheckpointService checkpointService = new CheckpointService(new CheckpointConfig());
        setField(checkpointService, "checkpointStorage", storage);

        CheckpointService.RestoreCheckpointBundle bundle =
                checkpointService.getLatestRestoreCheckpointBundle("4", RestoreMode.CHECKPOINT);
        Assertions.assertEquals(1, bundle.getPipelineCheckpoints().size());
        Assertions.assertEquals(50L, bundle.getPipelineCheckpoints().get(0).getCheckpointId());
        Assertions.assertEquals(
                2000L, bundle.getPipelineCheckpoints().get(0).getCompletedTimestamp());
    }

    private static CompletedCheckpoint completedCheckpoint(
            String jobId, int pipelineId, long checkpointId, CheckpointType checkpointType) {
        long now = System.currentTimeMillis();
        return new CompletedCheckpoint(
                Long.parseLong(jobId.substring(jobId.indexOf('-') + 1)),
                pipelineId,
                checkpointId,
                now,
                checkpointType,
                now,
                Collections.emptyMap(),
                Collections.emptyMap());
    }

    private static PipelineState toPipelineState(CompletedCheckpoint checkpoint) throws Exception {
        return PipelineState.builder()
                .jobId(String.valueOf(checkpoint.getJobId()))
                .pipelineId(checkpoint.getPipelineId())
                .checkpointId(checkpoint.getCheckpointId())
                .states(new ProtoStuffSerializer().serialize(checkpoint))
                .build();
    }

    private static void setField(Object target, String fieldName, Object value) throws Exception {
        Field field = CheckpointService.class.getDeclaredField(fieldName);
        field.setAccessible(true);
        field.set(target, value);
    }

    private static CheckpointStorage stubCheckpointStorage(List<PipelineState> pipelineStates) {
        return new CheckpointStorage() {
            @Override
            public String storeCheckPoint(PipelineState state) {
                throw new UnsupportedOperationException();
            }

            @Override
            public void asyncStoreCheckPoint(PipelineState state) {
                throw new UnsupportedOperationException();
            }

            @Override
            public List<PipelineState> getAllCheckpoints(String jobId) {
                return pipelineStates;
            }

            @Override
            public List<PipelineState> getLatestCheckpoint(String jobId) {
                throw new UnsupportedOperationException();
            }

            @Override
            public PipelineState getLatestCheckpointByJobIdAndPipelineId(
                    String jobId, String pipelineId) throws CheckpointStorageException {
                throw new UnsupportedOperationException();
            }

            @Override
            public List<PipelineState> getCheckpointsByJobIdAndPipelineId(
                    String jobId, String pipelineId) throws CheckpointStorageException {
                throw new UnsupportedOperationException();
            }

            @Override
            public void deleteCheckpoint(String jobId) {
                throw new UnsupportedOperationException();
            }

            @Override
            public PipelineState getCheckpoint(String jobId, String pipelineId, String checkpointId)
                    throws CheckpointStorageException {
                throw new UnsupportedOperationException();
            }

            @Override
            public void deleteCheckpoint(String jobId, String pipelineId, String checkpointId)
                    throws CheckpointStorageException {
                throw new UnsupportedOperationException();
            }

            @Override
            public void deleteCheckpoint(
                    String jobId, String pipelineId, List<String> checkpointIdList)
                    throws CheckpointStorageException {
                throw new UnsupportedOperationException();
            }
        };
    }
}
