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

package org.apache.seatunnel.engine.server.checkpoint.monitor;

import org.apache.seatunnel.api.common.JobContext;
import org.apache.seatunnel.common.constants.JobMode;
import org.apache.seatunnel.engine.checkpoint.storage.api.CheckpointStorage;
import org.apache.seatunnel.engine.common.config.EngineConfig;
import org.apache.seatunnel.engine.common.config.JobConfig;
import org.apache.seatunnel.engine.common.config.server.CheckpointConfig;
import org.apache.seatunnel.engine.common.config.server.ServerConfigOptions;
import org.apache.seatunnel.engine.common.job.JobStatus;
import org.apache.seatunnel.engine.core.checkpoint.CheckpointOverview;
import org.apache.seatunnel.engine.core.job.JobImmutableInformation;
import org.apache.seatunnel.engine.server.CheckpointService;
import org.apache.seatunnel.engine.server.CoordinatorService;
import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.server.checkpoint.CheckpointManager;
import org.apache.seatunnel.engine.server.common.SeaTunnelEngineContext;
import org.apache.seatunnel.engine.server.common.statestore.AuxiliaryStateStores;
import org.apache.seatunnel.engine.server.common.statestore.EngineStateStores;
import org.apache.seatunnel.engine.server.common.statestore.checkpoint.CheckpointOverviewStateStore;
import org.apache.seatunnel.engine.server.common.statestore.checkpoint.hazelcast.HazelcastCheckpointOverviewStateStore;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import com.hazelcast.map.IMap;

import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.util.concurrent.TimeUnit;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class CheckpointMonitorExpirationTest {

    @Test
    void testHazelcastStateStoreExpireValidatesArgumentsAndDelegates() {
        @SuppressWarnings("unchecked")
        IMap<Long, CheckpointOverview> map = mock(IMap.class);
        when(map.addEntryListener(any(), anyBoolean())).thenReturn(java.util.UUID.randomUUID());

        HazelcastCheckpointOverviewStateStore store =
                new HazelcastCheckpointOverviewStateStore(map);

        Assertions.assertThrows(
                NullPointerException.class, () -> store.expire(null, 60L, TimeUnit.MINUTES));
        Assertions.assertThrows(NullPointerException.class, () -> store.expire(101L, 60L, null));

        when(map.get(101L)).thenReturn(new CheckpointOverview(101L));
        store.expire(101L, 60L, TimeUnit.MINUTES);
        verify(map).setTtl(101L, 60L, TimeUnit.MINUTES);
        verify(map, never()).remove(101L);

        store.expire(102L, 0L, TimeUnit.MINUTES);
        verify(map).remove(102L);
    }

    @Test
    void testCheckpointMonitorServiceExpireJobUsesConfiguredOrDefaultTtl() {
        SeaTunnelEngineContext engineContext = mock(SeaTunnelEngineContext.class);
        EngineStateStores stateStores = mock(EngineStateStores.class);
        AuxiliaryStateStores auxiliary = mock(AuxiliaryStateStores.class);
        CheckpointOverviewStateStore store = mock(CheckpointOverviewStateStore.class);
        when(engineContext.getStateStores()).thenReturn(stateStores);
        when(stateStores.auxiliary()).thenReturn(auxiliary);
        when(auxiliary.checkpointOverviewStateStore()).thenReturn(store);

        CheckpointMonitorService defaultTtl = new CheckpointMonitorService(engineContext, 20);
        defaultTtl.expireJob(1L);
        verify(store)
                .expire(
                        1L,
                        ServerConfigOptions.MasterServerConfigOptions.HISTORY_JOB_EXPIRE_MINUTES
                                .defaultValue()
                                .longValue(),
                        TimeUnit.MINUTES);

        CheckpointMonitorService customTtl = new CheckpointMonitorService(engineContext, 20, 60);
        customTtl.expireJob(2L);
        verify(store).expire(2L, 60L, TimeUnit.MINUTES);

        CheckpointMonitorService withoutTtl = new CheckpointMonitorService(engineContext, 20, 0);
        withoutTtl.expireJob(3L);
        verify(store).remove(3L);
    }

    @Test
    void testCheckpointManagerExpiresFailedAndSavepointDoneMonitorEntries() throws Exception {
        CheckpointMonitorService monitorService = mock(CheckpointMonitorService.class);
        CheckpointManager manager =
                Mockito.mock(CheckpointManager.class, Mockito.CALLS_REAL_METHODS);

        CheckpointConfig checkpointConfig = new CheckpointConfig();
        checkpointConfig.setCheckpointEnable(false);
        setField(CheckpointManager.class, manager, "jobId", 77L);
        setField(CheckpointManager.class, manager, "checkpointConfig", checkpointConfig);
        setField(CheckpointManager.class, manager, "checkpointMonitorService", monitorService);

        manager.clearCheckpointIfNeed(JobStatus.FAILED);
        verify(monitorService).expireJob(77L);

        manager.clearCheckpointIfNeed(JobStatus.SAVEPOINT_DONE);
        verify(monitorService, times(2)).expireJob(77L);

        manager.clearCheckpointIfNeed(JobStatus.FINISHED);
        verify(monitorService).cleanupJob(77L);

        manager.clearCheckpointIfNeed(JobStatus.CANCELED);
        verify(monitorService, times(2)).cleanupJob(77L);

        manager.clearCheckpointIfNeed(JobStatus.RUNNING);
        verify(monitorService, times(2)).expireJob(77L);
        verify(monitorService, times(2)).cleanupJob(77L);
    }

    @Test
    void testCoordinatorServiceZombieCleanupExpiresFailedAndSavepointDoneWithoutDeletingStorage()
            throws Exception {
        CoordinatorService coordinator =
                Mockito.mock(CoordinatorService.class, Mockito.CALLS_REAL_METHODS);
        SeaTunnelServer server = mock(SeaTunnelServer.class);
        CheckpointService checkpointService = mock(CheckpointService.class);
        CheckpointStorage checkpointStorage = mock(CheckpointStorage.class);
        CheckpointMonitorService monitorService = mock(CheckpointMonitorService.class);
        EngineConfig engineConfig = new EngineConfig();

        when(server.getCheckpointService()).thenReturn(checkpointService);
        when(checkpointService.getCheckpointStorage()).thenReturn(checkpointStorage);
        when(server.getCheckpointMonitorService()).thenReturn(monitorService);
        setField(CoordinatorService.class, coordinator, "seaTunnelServer", server);
        setField(CoordinatorService.class, coordinator, "engineConfig", engineConfig);

        JobConfig jobConfig = new JobConfig();
        JobContext jobContext = new JobContext();
        jobContext.setJobMode(JobMode.STREAMING);
        jobConfig.setJobContext(jobContext);
        JobImmutableInformation jobInfo = mock(JobImmutableInformation.class);
        when(jobInfo.getJobConfig()).thenReturn(jobConfig);

        Method method =
                CoordinatorService.class.getDeclaredMethod(
                        "cleanupTerminalZombieCheckpointIfNecessary",
                        long.class,
                        JobImmutableInformation.class,
                        JobStatus.class);
        method.setAccessible(true);

        method.invoke(coordinator, 88L, jobInfo, JobStatus.FAILED);
        method.invoke(coordinator, 89L, jobInfo, JobStatus.SAVEPOINT_DONE);
        verify(monitorService).expireJob(88L);
        verify(monitorService).expireJob(89L);
        verify(checkpointStorage, never()).deleteCheckpoint("88");
        verify(checkpointStorage, never()).deleteCheckpoint("89");
        verify(monitorService, never()).cleanupJob(88L);
        verify(monitorService, never()).cleanupJob(89L);

        method.invoke(coordinator, 90L, jobInfo, JobStatus.FINISHED);
        method.invoke(coordinator, 91L, jobInfo, JobStatus.CANCELED);
        verify(checkpointStorage).deleteCheckpoint("90");
        verify(checkpointStorage).deleteCheckpoint("91");
        verify(monitorService).cleanupJob(90L);
        verify(monitorService).cleanupJob(91L);

        method.invoke(coordinator, 92L, jobInfo, JobStatus.RUNNING);
        method.invoke(coordinator, 93L, jobInfo, null);
        verify(monitorService, never()).expireJob(92L);
        verify(monitorService, never()).cleanupJob(92L);
        verify(monitorService, never()).expireJob(93L);
        verify(monitorService, never()).cleanupJob(93L);
    }

    private static void setField(Class<?> owner, Object target, String name, Object value)
            throws Exception {
        Field field = owner.getDeclaredField(name);
        field.setAccessible(true);
        field.set(target, value);
    }
}
