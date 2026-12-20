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

package org.apache.seatunnel.engine.server.checkpoint;

import org.apache.seatunnel.engine.core.checkpoint.CheckpointType;
import org.apache.seatunnel.engine.server.checkpoint.monitor.CheckpointMonitorService;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.execution.TaskLocation;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

class PendingCheckpointStateSizeTest {

    @Test
    void testAcknowledgeSumsStateBytesInsteadOfEntryCount() {
        TaskGroupLocation tg0 = new TaskGroupLocation(1L, 1, 1);
        TaskLocation task0 = new TaskLocation(tg0, 0, 0);
        Set<TaskLocation> subtasks = Collections.singleton(task0);

        ActionStateKey sourceKey = new ActionStateKey("source-0");
        ActionStateKey sinkKey = new ActionStateKey("sink-0");
        Map<ActionStateKey, ActionState> actionStates = new HashMap<>();
        actionStates.put(sourceKey, new ActionState(sourceKey, 1));
        actionStates.put(sinkKey, new ActionState(sinkKey, 1));

        Map<Long, Integer> pipelineTasks = CheckpointCoordinator.getPipelineTasks(subtasks);
        Map<Long, TaskStatistics> taskStatistics =
                pipelineTasks.entrySet().stream()
                        .collect(
                                Collectors.toMap(
                                        Map.Entry::getKey,
                                        e -> new TaskStatistics(e.getKey(), e.getValue())));
        Set<Long> notYetAcked =
                subtasks.stream().map(TaskLocation::getTaskID).collect(Collectors.toSet());

        PendingCheckpoint pending =
                new PendingCheckpoint(
                        1L,
                        1,
                        10L,
                        System.currentTimeMillis(),
                        CheckpointType.CHECKPOINT_TYPE,
                        notYetAcked,
                        taskStatistics,
                        actionStates);

        pending.acknowledgeTask(
                task0,
                Arrays.asList(
                        new ActionSubtaskState(
                                sourceKey, 0, Arrays.asList(new byte[128], null, new byte[256])),
                        new ActionSubtaskState(
                                sinkKey, 0, Collections.singletonList(new byte[512]))),
                SubtaskStatus.RUNNING);

        Assertions.assertTrue(pending.getCompletableFuture().isDone());
        CompletedCheckpoint completed = pending.getCompletableFuture().join();
        long expectedBytes = 128L + 256L + 512L;
        Assertions.assertEquals(
                expectedBytes,
                completed
                        .getTaskStatistics()
                        .get(task0.getTaskVertexId())
                        .getLatestAcknowledgedSubtaskStatistics()
                        .getStateSize());
        Assertions.assertEquals(
                expectedBytes, CheckpointMonitorService.calculateStateSize(completed));
    }
}
