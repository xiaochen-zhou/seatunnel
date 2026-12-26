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
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

class TaskStatisticsTest {

    @Test
    void testPendingCheckpointPreservesAllParallelSubtaskStatistics() {
        TaskGroupLocation tg0 = new TaskGroupLocation(1L, 1, 1);
        TaskGroupLocation tg1 = new TaskGroupLocation(1L, 1, 2);
        TaskLocation task0 = new TaskLocation(tg0, 0, 0);
        TaskLocation task1 = new TaskLocation(tg1, 0, 1);
        Set<TaskLocation> subtasks = new HashSet<>(Arrays.asList(task0, task1));

        ActionStateKey stateKey = new ActionStateKey("source-0");
        Map<ActionStateKey, ActionState> actionStates = new HashMap<>();
        actionStates.put(stateKey, new ActionState(stateKey, 2));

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
                Collections.singletonList(
                        new ActionSubtaskState(
                                stateKey, 0, Collections.singletonList(new byte[1]))),
                SubtaskStatus.RUNNING);
        Assertions.assertEquals(1, pending.getAcknowledgedSubtasks());
        Assertions.assertEquals(2, pending.getTotalSubtasks());

        pending.acknowledgeTask(
                task1,
                Collections.singletonList(
                        new ActionSubtaskState(
                                stateKey, 1, Collections.singletonList(new byte[1]))),
                SubtaskStatus.RUNNING);
        Assertions.assertEquals(2, pending.getAcknowledgedSubtasks());
        Assertions.assertTrue(pending.getCompletableFuture().isDone());

        CompletedCheckpoint completed = pending.getCompletableFuture().join();
        TaskStatistics task1Stats = completed.getTaskStatistics().get(task1.getTaskVertexId());
        Assertions.assertEquals(1, task1Stats.getNumAcknowledgedSubtasks());
        Assertions.assertNotNull(task1Stats.getLatestAcknowledgedSubtaskStatistics());
        Assertions.assertEquals(
                1, task1Stats.getLatestAcknowledgedSubtaskStatistics().getSubtaskIndex());
        Assertions.assertTrue(task1Stats.getLatestAckTimestamp() > 0);
    }

    @Test
    void testCalculateStateSizeIncludesSingleSlotSubtasksWithIndexGreaterThanZero() {
        TaskStatistics stats0 = new TaskStatistics(100L, 1);
        TaskStatistics stats1 = new TaskStatistics(101L, 1);
        Assertions.assertTrue(
                stats0.reportSubtaskStatistics(
                        new SubtaskStatistics(0, 1000L, 256L, SubtaskStatus.RUNNING)));
        Assertions.assertTrue(
                stats1.reportSubtaskStatistics(
                        new SubtaskStatistics(1, 1000L, 512L, SubtaskStatus.RUNNING)));

        Map<Long, TaskStatistics> taskStats = new HashMap<>();
        taskStats.put(100L, stats0);
        taskStats.put(101L, stats1);
        CompletedCheckpoint completed =
                new CompletedCheckpoint(
                        1L,
                        1,
                        1L,
                        1000L,
                        CheckpointType.CHECKPOINT_TYPE,
                        2000L,
                        Collections.emptyMap(),
                        taskStats);

        Assertions.assertEquals(768L, CheckpointMonitorService.calculateStateSize(completed));
    }

    @Test
    void testTaskStatisticsRejectsInvalidAndDuplicateSubtaskIndices() {
        TaskStatistics singleSlot = new TaskStatistics(100L, 1);
        Assertions.assertFalse(
                singleSlot.reportSubtaskStatistics(
                        new SubtaskStatistics(-1, 1000L, 10L, SubtaskStatus.RUNNING)));
        Assertions.assertTrue(
                singleSlot.reportSubtaskStatistics(
                        new SubtaskStatistics(3, 1000L, 64L, SubtaskStatus.RUNNING)));
        Assertions.assertFalse(
                singleSlot.reportSubtaskStatistics(
                        new SubtaskStatistics(3, 2000L, 64L, SubtaskStatus.RUNNING)));

        TaskStatistics multiSlot = new TaskStatistics(200L, 2);
        Assertions.assertFalse(
                multiSlot.reportSubtaskStatistics(
                        new SubtaskStatistics(2, 1000L, 10L, SubtaskStatus.RUNNING)));
        Assertions.assertTrue(
                multiSlot.reportSubtaskStatistics(
                        new SubtaskStatistics(1, 1000L, 20L, SubtaskStatus.RUNNING)));
        Assertions.assertEquals(1, multiSlot.getNumAcknowledgedSubtasks());
    }
}
