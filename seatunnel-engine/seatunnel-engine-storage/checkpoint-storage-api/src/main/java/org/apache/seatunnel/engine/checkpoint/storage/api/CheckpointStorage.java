/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 *
 */

package org.apache.seatunnel.engine.checkpoint.storage.api;

import org.apache.seatunnel.engine.checkpoint.storage.PipelineState;
import org.apache.seatunnel.engine.checkpoint.storage.exception.CheckpointStorageException;

import java.util.List;
import java.util.function.Predicate;
import java.util.stream.Collectors;

public interface CheckpointStorage {

    /**
     * save checkpoint to storage
     *
     * @param state PipelineState
     * @throws CheckpointStorageException if save checkpoint failed
     */
    String storeCheckPoint(PipelineState state) throws CheckpointStorageException;

    /**
     * async save checkpoint to storage
     *
     * @param state PipelineState
     * @throws CheckpointStorageException if save checkpoint failed
     */
    void asyncStoreCheckPoint(PipelineState state) throws CheckpointStorageException;

    /**
     * get all checkpoint from storage if no data found, return empty list
     *
     * @param jobId job id
     * @return All job's checkpoint data from storage
     * @throws CheckpointStorageException if get checkpoint failed
     */
    List<PipelineState> getAllCheckpoints(String jobId) throws CheckpointStorageException;

    /**
     * get latest checkpoint of all pipelines If an exception occurs on an individual pipeline, it
     * will be ignored. If all pipeline checkpoint data fails, an exception is throw
     *
     * @param jobId job id
     * @return latest checkpoint data from storage
     * @throws CheckpointStorageException if get checkpoint failed
     */
    List<PipelineState> getLatestCheckpoint(String jobId) throws CheckpointStorageException;

    /**
     * get latest checkpoint from storage if no data found, return empty list
     *
     * @param jobId job id
     * @param pipelineId pipeline id
     * @return checkpoint data from storage
     * @throws CheckpointStorageException if get checkpoint failed or no checkpoint found
     */
    PipelineState getLatestCheckpointByJobIdAndPipelineId(String jobId, String pipelineId)
            throws CheckpointStorageException;

    /**
     * get checkpoint by pipeline id from storage
     *
     * <p>if no data found, return empty list
     *
     * @param jobId job id
     * @param pipelineId pipeline id
     * @return checkpoint data from storage
     * @throws CheckpointStorageException if get checkpoint failed or no checkpoint found
     */
    List<PipelineState> getCheckpointsByJobIdAndPipelineId(String jobId, String pipelineId)
            throws CheckpointStorageException;

    /**
     * Find the latest matching checkpoints per pipeline in reverse checkpointId order.
     *
     * <p>Storage plugins that encode pipelineId and checkpointId in file names override this method
     * to read only until the highest matching checkpointId per pipeline is found, avoiding full
     * directory deserialization. The default implementation falls back to {@link
     * #getAllCheckpoints(String)} for backward compatibility.
     */
    default List<PipelineState> getLatestCheckpointsByPredicate(
            String jobId, Predicate<PipelineState> matcher) throws CheckpointStorageException {
        return getAllCheckpoints(jobId).stream().filter(matcher).collect(Collectors.toList());
    }

    /** Find the latest matching checkpoints for a single pipeline in reverse checkpointId order. */
    default List<PipelineState> getLatestCheckpointsByJobIdAndPipelineId(
            String jobId, String pipelineId, Predicate<PipelineState> matcher)
            throws CheckpointStorageException {
        return getCheckpointsByJobIdAndPipelineId(jobId, pipelineId).stream()
                .filter(matcher)
                .collect(Collectors.toList());
    }

    /**
     * Delete all checkpoint data under the job
     *
     * @param jobId job id
     * @throws CheckpointStorageException if delete checkpoint failed
     */
    void deleteCheckpoint(String jobId);

    /**
     * get checkpoint state
     *
     * @param jobId job id
     * @param pipelineId pipeline id
     * @param checkpointId checkpoint id
     * @return checkpoint state
     * @throws CheckpointStorageException get checkpoint failed
     */
    PipelineState getCheckpoint(String jobId, String pipelineId, String checkpointId)
            throws CheckpointStorageException;

    /**
     * Delete the checkpoint data.
     *
     * @param jobId job id
     * @param pipelineId pipeline id
     * @param checkpointId checkpoint id
     */
    void deleteCheckpoint(String jobId, String pipelineId, String checkpointId)
            throws CheckpointStorageException;

    void deleteCheckpoint(String jobId, String pipelineId, List<String> checkpointIdList)
            throws CheckpointStorageException;
}
