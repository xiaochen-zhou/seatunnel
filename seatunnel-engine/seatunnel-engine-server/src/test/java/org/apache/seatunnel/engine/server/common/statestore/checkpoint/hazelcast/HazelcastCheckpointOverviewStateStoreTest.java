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

package org.apache.seatunnel.engine.server.common.statestore.checkpoint.hazelcast;

import org.apache.seatunnel.engine.core.checkpoint.CheckpointHistoryEntry;
import org.apache.seatunnel.engine.core.checkpoint.CheckpointInfo;
import org.apache.seatunnel.engine.core.checkpoint.CheckpointOverview;
import org.apache.seatunnel.engine.core.checkpoint.CheckpointStatus;
import org.apache.seatunnel.engine.core.checkpoint.CheckpointType;
import org.apache.seatunnel.engine.core.checkpoint.InProgressCheckpoint;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import com.hazelcast.config.Config;
import com.hazelcast.core.Hazelcast;
import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.map.IMap;

import java.util.concurrent.TimeUnit;

import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertEquals;

class HazelcastCheckpointOverviewStateStoreTest {

    private static HazelcastInstance hazelcastInstance;

    @BeforeAll
    static void beforeAll() {
        Config config = new Config();
        config.setClusterName("HazelcastCheckpointOverviewStateStoreTest-" + System.nanoTime());
        hazelcastInstance = Hazelcast.newHazelcastInstance(config);
    }

    @AfterAll
    static void afterAll() {
        if (hazelcastInstance != null) {
            hazelcastInstance.shutdown();
        }
    }

    @Test
    void countAccessorsShouldUseLogicalOverviewCounts() {
        IMap<Long, CheckpointOverview> iMap =
                hazelcastInstance.getMap("checkpoint-overview-counts");
        iMap.clear();
        HazelcastCheckpointOverviewStateStore store =
                new HazelcastCheckpointOverviewStateStore(iMap);

        store.updateOverview(
                1L,
                1,
                pipeline -> {
                    pipeline.getInProgress()
                            .add(
                                    new InProgressCheckpoint(
                                            101L, CheckpointType.CHECKPOINT_TYPE, 10L, 1, 2));
                    pipeline.getInProgress()
                            .add(
                                    new InProgressCheckpoint(
                                            102L, CheckpointType.CHECKPOINT_TYPE, 20L, 1, 2));
                    pipeline.addHistory(historyEntry(1L, 1, 201L), 8);
                });
        store.updateOverview(1L, 2, pipeline -> pipeline.addHistory(historyEntry(1L, 2, 202L), 8));
        store.updateOverview(
                2L,
                1,
                pipeline -> {
                    pipeline.getInProgress()
                            .add(
                                    new InProgressCheckpoint(
                                            103L, CheckpointType.CHECKPOINT_TYPE, 30L, 1, 2));
                    pipeline.addHistory(historyEntry(2L, 1, 203L), 8);
                });

        awaitOverviewStats(store, 2L, 3L, 3L, 2);

        store.remove(1L);

        awaitOverviewStats(store, 1L, 1L, 1L, 1);
    }

    @Test
    void expireShouldClearResidualInProgressAndReclaimStatsOnTtlExpiry() {
        IMap<Long, CheckpointOverview> iMap =
                hazelcastInstance.getMap("checkpoint-overview-expire-" + System.nanoTime());
        HazelcastCheckpointOverviewStateStore store =
                new HazelcastCheckpointOverviewStateStore(iMap);
        try {
            store.updateOverview(
                    10L,
                    1,
                    pipeline -> {
                        pipeline.getCounts().incrementTriggered();
                        pipeline.getCounts().incrementInProgress();
                        pipeline.getInProgress()
                                .add(
                                        new InProgressCheckpoint(
                                                301L, CheckpointType.CHECKPOINT_TYPE, 10L, 1, 2));
                        pipeline.addHistory(historyEntry(10L, 1, 300L), 8);
                    });
            awaitOverviewStats(store, 1L, 1L, 1L, 1);

            store.expire(10L, 2L, TimeUnit.SECONDS);

            // Residual in-progress state is cleared immediately while history stays readable until
            // TTL expiry.
            CheckpointOverview retained = store.get(10L);
            Assertions.assertNotNull(retained);
            Assertions.assertEquals(0L, retained.getPipelines().get(1).getCounts().getInProgress());
            Assertions.assertTrue(retained.getPipelines().get(1).getInProgress().isEmpty());
            awaitOverviewStats(store, 1L, 0L, 1L, 1);

            // Entry and logical counters are reclaimed automatically once the TTL elapses.
            await().atMost(10, TimeUnit.SECONDS)
                    .untilAsserted(
                            () -> {
                                Assertions.assertNull(store.get(10L));
                                assertEquals(0L, store.getOverviewJobCount());
                                assertEquals(0L, store.getInProgressCheckpointCount());
                                assertEquals(0L, store.getRetainedHistoryCount());
                                assertEquals(0, store.size());
                            });

            // Expiring a non-existent job is a no-op and does not create a phantom entry.
            store.expire(999L, 2L, TimeUnit.SECONDS);
            Assertions.assertNull(store.get(999L));
            assertEquals(0, store.size());

            // Non-positive TTL removes immediately.
            store.updateOverview(
                    11L, 1, pipeline -> pipeline.addHistory(historyEntry(11L, 1, 302L), 8));
            awaitOverviewStats(store, 1L, 0L, 1L, 1);
            store.expire(11L, 0L, TimeUnit.SECONDS);
            Assertions.assertNull(store.get(11L));
            awaitOverviewStats(store, 0L, 0L, 0L, 0);
        } finally {
            store.close();
        }
    }

    @Test
    void updateOverviewAfterExpireShouldClearTtlWhenSameJobIdRestarts() {
        IMap<Long, CheckpointOverview> iMap =
                hazelcastInstance.getMap("checkpoint-overview-restart-" + System.nanoTime());
        HazelcastCheckpointOverviewStateStore store =
                new HazelcastCheckpointOverviewStateStore(iMap);
        try {
            store.updateOverview(
                    20L, 1, pipeline -> pipeline.addHistory(historyEntry(20L, 1, 400L), 8));
            awaitOverviewStats(store, 1L, 0L, 1L, 1);

            // Simulate SAVEPOINT_DONE setting a short TTL, followed by restarting the same jobId
            // from savepoint and recording a new checkpoint event.
            store.expire(20L, 2L, TimeUnit.SECONDS);
            Assertions.assertTrue(iMap.getEntryView(20L).getTtl() < Long.MAX_VALUE);

            store.updateOverview(
                    20L, 1, pipeline -> pipeline.addHistory(historyEntry(20L, 1, 401L), 8));
            assertEquals(Long.MAX_VALUE, iMap.getEntryView(20L).getTtl());

            // Confirm the active entry survives past the former 2-second TTL.
            await().pollDelay(3, TimeUnit.SECONDS)
                    .atMost(5, TimeUnit.SECONDS)
                    .untilAsserted(
                            () -> {
                                CheckpointOverview active = store.get(20L);
                                Assertions.assertNotNull(active);
                                assertEquals(2, active.getPipelines().get(1).getHistory().size());
                            });
        } finally {
            store.close();
        }
    }

    private static void awaitOverviewStats(
            HazelcastCheckpointOverviewStateStore store,
            long expectedOverviewJobCount,
            long expectedInProgressCheckpointCount,
            long expectedRetainedHistoryCount,
            int expectedSize) {
        await().atMost(10, TimeUnit.SECONDS)
                .untilAsserted(
                        () -> {
                            assertEquals(expectedOverviewJobCount, store.getOverviewJobCount());
                            assertEquals(
                                    expectedInProgressCheckpointCount,
                                    store.getInProgressCheckpointCount());
                            assertEquals(
                                    expectedRetainedHistoryCount, store.getRetainedHistoryCount());
                            assertEquals(expectedSize, store.size());
                        });
    }

    private static CheckpointHistoryEntry historyEntry(
            long jobId, int pipelineId, long checkpointId) {
        return CheckpointHistoryEntry.builder()
                .jobId(jobId)
                .pipelineId(pipelineId)
                .checkpointInfo(
                        CheckpointInfo.builder()
                                .checkpointId(checkpointId)
                                .checkpointType(CheckpointType.CHECKPOINT_TYPE)
                                .status(CheckpointStatus.COMPLETED)
                                .triggerTimestamp(checkpointId)
                                .build())
                .build();
    }
}
