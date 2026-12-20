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
import org.apache.seatunnel.engine.checkpoint.storage.PipelineState;
import org.apache.seatunnel.engine.checkpoint.storage.api.CheckpointStorage;
import org.apache.seatunnel.engine.common.config.EngineConfig;
import org.apache.seatunnel.engine.common.config.JobConfig;
import org.apache.seatunnel.engine.common.config.server.CheckpointConfig;
import org.apache.seatunnel.engine.common.config.server.ServerConfigOptions;
import org.apache.seatunnel.engine.common.job.JobResult;
import org.apache.seatunnel.engine.common.job.JobStatus;
import org.apache.seatunnel.engine.common.utils.PassiveCompletableFuture;
import org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture;
import org.apache.seatunnel.engine.core.checkpoint.CheckpointIDCounter;
import org.apache.seatunnel.engine.core.checkpoint.CheckpointOverview;
import org.apache.seatunnel.engine.core.checkpoint.CheckpointType;
import org.apache.seatunnel.engine.core.job.JobDAGInfo;
import org.apache.seatunnel.engine.core.job.JobImmutableInformation;
import org.apache.seatunnel.engine.core.job.JobInfo;
import org.apache.seatunnel.engine.core.job.RestoreMode;
import org.apache.seatunnel.engine.server.CheckpointService;
import org.apache.seatunnel.engine.server.CoordinatorService;
import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.server.TestUtils;
import org.apache.seatunnel.engine.server.checkpoint.CheckpointBarrier;
import org.apache.seatunnel.engine.server.checkpoint.CheckpointCloseReason;
import org.apache.seatunnel.engine.server.checkpoint.CheckpointCoordinator;
import org.apache.seatunnel.engine.server.checkpoint.CheckpointCoordinatorStatus;
import org.apache.seatunnel.engine.server.checkpoint.CheckpointManager;
import org.apache.seatunnel.engine.server.checkpoint.CheckpointPlan;
import org.apache.seatunnel.engine.server.checkpoint.CompletedCheckpoint;
import org.apache.seatunnel.engine.server.checkpoint.operation.TaskAcknowledgeOperation;
import org.apache.seatunnel.engine.server.common.SeaTunnelEngineContext;
import org.apache.seatunnel.engine.server.common.statestore.AuxiliaryStateStores;
import org.apache.seatunnel.engine.server.common.statestore.EngineStateStores;
import org.apache.seatunnel.engine.server.common.statestore.checkpoint.CheckpointOverviewStateStore;
import org.apache.seatunnel.engine.server.common.statestore.checkpoint.hazelcast.HazelcastCheckpointOverviewStateStore;
import org.apache.seatunnel.engine.server.common.statestore.counter.CounterStateStore;
import org.apache.seatunnel.engine.server.dag.physical.PhysicalPlan;
import org.apache.seatunnel.engine.server.dag.physical.PipelineLocation;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.execution.TaskLocation;
import org.apache.seatunnel.engine.server.master.JobHistoryService;
import org.apache.seatunnel.engine.server.master.JobMaster;
import org.apache.seatunnel.engine.server.master.cleanup.JobCleanupRecord;
import org.apache.seatunnel.engine.server.master.cleanup.PipelineCleanupRecord;
import org.apache.seatunnel.engine.server.resourcemanager.ResourceManager;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import com.hazelcast.config.Config;
import com.hazelcast.core.Hazelcast;
import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.core.OperationTimeoutException;
import com.hazelcast.internal.serialization.Data;
import com.hazelcast.internal.serialization.InternalSerializationService;
import com.hazelcast.internal.serialization.impl.DefaultSerializationServiceBuilder;
import com.hazelcast.logging.Logger;
import com.hazelcast.map.EntryProcessor;
import com.hazelcast.map.IMap;
import com.hazelcast.spi.impl.NodeEngine;
import com.hazelcast.spi.impl.operationservice.impl.InvocationFuture;

import java.io.ObjectStreamClass;
import java.lang.reflect.Field;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.awaitility.Awaitility.await;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class CheckpointMonitorExpirationTest {

    private static HazelcastInstance hazelcastInstance;

    @BeforeAll
    static void beforeAll() {
        Config config = new Config();
        config.setClusterName("CheckpointMonitorExpirationTest-" + System.nanoTime());
        config.getNetworkConfig().getJoin().getMulticastConfig().setEnabled(false);
        hazelcastInstance = Hazelcast.newHazelcastInstance(config);
    }

    @AfterAll
    static void afterAll() {
        if (hazelcastInstance != null) {
            hazelcastInstance.shutdown();
        }
    }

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

        store.expire(101L, 60L, TimeUnit.MINUTES);
        verify(map).executeOnKey(eq(101L), any(EntryProcessor.class));
        verify(map, never()).remove(101L);

        store.expire(102L, 0L, TimeUnit.MINUTES);
        verify(map).remove(102L);
    }

    @Test
    void testCheckpointMonitorServiceExpireJobUsesConfiguredOrDefaultTtl() {
        CheckpointOverviewStateStore store = mock(CheckpointOverviewStateStore.class);
        SeaTunnelEngineContext engineContext = mockEngineContext(store);

        long defaultMinutes =
                ServerConfigOptions.MasterServerConfigOptions.HISTORY_JOB_EXPIRE_MINUTES
                        .defaultValue();
        CheckpointMonitorService defaultTtl = new CheckpointMonitorService(engineContext, 20);
        defaultTtl.expireJob(1L);
        verify(store).expire(1L, 0L, defaultMinutes, TimeUnit.MINUTES, false);

        CheckpointMonitorService customTtl = new CheckpointMonitorService(engineContext, 20, 60);
        customTtl.expireJob(2L);
        verify(store).expire(2L, 0L, 60L, TimeUnit.MINUTES, false);

        CheckpointMonitorService withoutTtl = new CheckpointMonitorService(engineContext, 20, 0);
        withoutTtl.expireJob(3L);
        verify(store).remove(3L, 0L);
    }

    @Test
    void testCheckpointManagerExpiresFailedAndSavepointDoneMonitorEntries() throws Exception {
        CheckpointMonitorService monitorService = mock(CheckpointMonitorService.class);
        CheckpointManager manager =
                Mockito.mock(CheckpointManager.class, Mockito.CALLS_REAL_METHODS);
        JobMaster jobMaster = mock(JobMaster.class);
        when(jobMaster.getInitializationTimestamp()).thenReturn(1234L);

        CheckpointConfig checkpointConfig = new CheckpointConfig();
        checkpointConfig.setCheckpointEnable(false);
        setField(CheckpointManager.class, manager, "jobId", 77L);
        setField(CheckpointManager.class, manager, "jobMaster", jobMaster);
        setField(CheckpointManager.class, manager, "checkpointConfig", checkpointConfig);
        setField(CheckpointManager.class, manager, "checkpointMonitorService", monitorService);

        manager.clearCheckpointIfNeed(JobStatus.FAILED);
        verify(monitorService).expireJob(77L, 1234L);

        manager.clearCheckpointIfNeed(JobStatus.SAVEPOINT_DONE);
        verify(monitorService, times(2)).expireJob(77L, 1234L);

        manager.clearCheckpointIfNeed(JobStatus.FINISHED);
        verify(monitorService).cleanupJob(77L, 1234L);

        manager.clearCheckpointIfNeed(JobStatus.CANCELED);
        verify(monitorService, times(2)).cleanupJob(77L, 1234L);

        manager.clearCheckpointIfNeed(JobStatus.RUNNING);
        verify(monitorService, times(2)).expireJob(77L, 1234L);
        verify(monitorService, times(2)).cleanupJob(77L, 1234L);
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
        when(monitorService.expireJob(anyLong(), anyLong())).thenReturn(true);
        when(monitorService.cleanupJob(anyLong(), anyLong())).thenReturn(true);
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
                        long.class,
                        JobImmutableInformation.class,
                        JobStatus.class);
        method.setAccessible(true);

        method.invoke(coordinator, 88L, 1000L, jobInfo, JobStatus.FAILED);
        method.invoke(coordinator, 89L, 1000L, jobInfo, JobStatus.SAVEPOINT_DONE);
        verify(monitorService).expireJob(88L, 1000L);
        verify(monitorService).expireJob(89L, 1000L);
        verify(checkpointStorage, never()).deleteCheckpoint("88");
        verify(checkpointStorage, never()).deleteCheckpoint("89");
        verify(monitorService, never()).cleanupJob(88L, 1000L);
        verify(monitorService, never()).cleanupJob(89L, 1000L);

        method.invoke(coordinator, 90L, 1000L, jobInfo, JobStatus.FINISHED);
        method.invoke(coordinator, 91L, 1000L, jobInfo, JobStatus.CANCELED);
        verify(checkpointStorage).deleteCheckpoint("90");
        verify(checkpointStorage).deleteCheckpoint("91");
        verify(monitorService).cleanupJob(90L, 1000L);
        verify(monitorService).cleanupJob(91L, 1000L);

        method.invoke(coordinator, 92L, 1000L, jobInfo, JobStatus.RUNNING);
        method.invoke(coordinator, 93L, 1000L, jobInfo, null);
        verify(monitorService, never()).expireJob(92L, 1000L);
        verify(monitorService, never()).cleanupJob(92L, 1000L);
        verify(monitorService, never()).expireJob(93L, 1000L);
        verify(monitorService, never()).cleanupJob(93L, 1000L);
    }

    @Test
    void testMonitorExpireFailureDoesNotBlockJobMasterCleanJobOrFutureCompletion()
            throws Exception {
        for (JobStatus terminalStatus :
                new JobStatus[] {JobStatus.FAILED, JobStatus.SAVEPOINT_DONE}) {
            CheckpointOverviewStateStore failingStore = mock(CheckpointOverviewStateStore.class);
            doThrow(new RuntimeException("transient hazelcast failure"))
                    .when(failingStore)
                    .expire(anyLong(), anyLong(), anyLong(), any(TimeUnit.class), anyBoolean());

            CheckpointMonitorService monitorService =
                    new CheckpointMonitorService(
                            mockEngineContext(failingStore), 20, 60L, TimeUnit.MINUTES);
            CheckpointManager checkpointManager =
                    Mockito.mock(CheckpointManager.class, Mockito.CALLS_REAL_METHODS);
            CheckpointConfig checkpointConfig = new CheckpointConfig();
            checkpointConfig.setCheckpointEnable(false);
            setField(CheckpointManager.class, checkpointManager, "jobId", 501L);
            setField(
                    CheckpointManager.class,
                    checkpointManager,
                    "checkpointConfig",
                    checkpointConfig);
            setField(
                    CheckpointManager.class,
                    checkpointManager,
                    "checkpointMonitorService",
                    monitorService);

            JobMaster jobMaster = Mockito.mock(JobMaster.class, Mockito.CALLS_REAL_METHODS);
            PhysicalPlan physicalPlan = mock(PhysicalPlan.class);
            CompletableFuture<JobResult> planFuture = new CompletableFuture<>();
            when(physicalPlan.initStateFuture())
                    .thenReturn(new PassiveCompletableFuture<>(planFuture));
            when(physicalPlan.getJobStatus()).thenReturn(terminalStatus);
            when(physicalPlan.getPipelineList()).thenReturn(Collections.emptyList());

            JobImmutableInformation jobInfo = mock(JobImmutableInformation.class);
            when(jobInfo.getJobId()).thenReturn(501L);

            JobHistoryService historyService = mock(JobHistoryService.class);
            ResourceManager resourceManager = mock(ResourceManager.class);
            NodeEngine nodeEngine = mock(NodeEngine.class);
            HazelcastInstance hz = mock(HazelcastInstance.class);
            @SuppressWarnings("unchecked")
            IMap<Object, Object> cleanupMap = mock(IMap.class);
            when(nodeEngine.getHazelcastInstance()).thenReturn(hz);
            when(hz.getMap(any())).thenReturn(cleanupMap);
            SeaTunnelServer server = mock(SeaTunnelServer.class);
            CoordinatorService coordinatorService = mock(CoordinatorService.class);
            when(server.getCoordinatorService()).thenReturn(coordinatorService);

            setField(JobMaster.class, jobMaster, "checkpointManager", checkpointManager);
            setField(JobMaster.class, jobMaster, "physicalPlan", physicalPlan);
            setField(JobMaster.class, jobMaster, "jobImmutableInformation", jobInfo);
            setField(JobMaster.class, jobMaster, "jobHistoryService", historyService);
            setField(JobMaster.class, jobMaster, "resourceManager", resourceManager);
            setField(JobMaster.class, jobMaster, "nodeEngine", nodeEngine);
            setField(JobMaster.class, jobMaster, "seaTunnelServer", server);
            setField(JobMaster.class, jobMaster, "engineConfig", new EngineConfig());
            setField(JobMaster.class, jobMaster, "jobDAGInfo", mock(JobDAGInfo.class));

            jobMaster.initStateFuture();
            planFuture.complete(new JobResult(terminalStatus, "boom"));

            Assertions.assertTrue(
                    jobMaster.getJobMasterCompleteFuture().isDone(),
                    "JobMaster future must complete even when monitor expiration throws for "
                            + terminalStatus);
            verify(historyService).storeJobInfo(eq(501L), any(JobDAGInfo.class));
            verify(historyService).storeFinishedJobState(jobMaster);
            verify(resourceManager).resetSlotAllocationState(501L);
            verify(coordinatorService).schedulePendingJobCleanup(eq(501L), any());
        }
    }

    @Test
    void testCoordinatorZombieCleanupIsolatesMonitorFailureButPropagatesStorageFailure()
            throws Exception {
        CheckpointOverviewStateStore failingStore = mock(CheckpointOverviewStateStore.class);
        doThrow(new RuntimeException("monitor store unavailable"))
                .when(failingStore)
                .expire(anyLong(), anyLong(), anyLong(), any(TimeUnit.class), anyBoolean());
        CheckpointMonitorService monitorService =
                new CheckpointMonitorService(
                        mockEngineContext(failingStore), 20, 60L, TimeUnit.MINUTES);
        CoordinatorService coordinator =
                Mockito.mock(CoordinatorService.class, Mockito.CALLS_REAL_METHODS);
        SeaTunnelServer server = mock(SeaTunnelServer.class);
        CheckpointService checkpointService = mock(CheckpointService.class);
        CheckpointStorage checkpointStorage = mock(CheckpointStorage.class);
        when(server.getCheckpointService()).thenReturn(checkpointService);
        when(checkpointService.getCheckpointStorage()).thenReturn(checkpointStorage);
        when(server.getCheckpointMonitorService()).thenReturn(monitorService);
        setField(CoordinatorService.class, coordinator, "seaTunnelServer", server);
        setField(CoordinatorService.class, coordinator, "engineConfig", new EngineConfig());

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
                        long.class,
                        JobImmutableInformation.class,
                        JobStatus.class);
        method.setAccessible(true);

        // Auxiliary monitor expiration failure must not break zombie cleanup.
        Object result = method.invoke(coordinator, 601L, 1000L, jobInfo, JobStatus.FAILED);
        Assertions.assertEquals(Boolean.FALSE, result);

        // Real checkpoint storage deletion errors must still propagate.
        doThrow(new RuntimeException("storage delete failure"))
                .when(checkpointStorage)
                .deleteCheckpoint("602");
        InvocationTargetException thrown =
                Assertions.assertThrows(
                        InvocationTargetException.class,
                        () -> method.invoke(coordinator, 602L, 1000L, jobInfo, JobStatus.FINISHED));
        Assertions.assertEquals("storage delete failure", thrown.getCause().getMessage());
    }

    @Test
    void testFailedSavepointRestorePreservesExistingTerminalTtl() throws Exception {
        IMap<Long, CheckpointOverview> iMap =
                hazelcastInstance.getMap("checkpoint-monitor-bad-restore-" + System.nanoTime());
        HazelcastCheckpointOverviewStateStore store =
                new HazelcastCheckpointOverviewStateStore(iMap);
        CheckpointMonitorService service =
                new CheckpointMonitorService(mockEngineContext(store), 20, 2L, TimeUnit.SECONDS);
        java.util.concurrent.ExecutorService executor = Executors.newSingleThreadExecutor();
        try {
            long jobId = 750L;
            service.onCheckpointTriggered(
                    jobId, 1000L, 1, 1L, CheckpointType.SAVEPOINT_TYPE, 1_000L, 1);
            service.expireJob(jobId, 1000L);
            long ttlBeforeRestore = iMap.getEntryView(jobId).getTtl();
            Assertions.assertTrue(ttlBeforeRestore < Long.MAX_VALUE);

            // Simulate same-jobId savepoint restart whose stored PipelineState is corrupted.
            CheckpointStorage corruptedStorage = mock(CheckpointStorage.class);
            PipelineState badState =
                    PipelineState.builder()
                            .jobId(String.valueOf(jobId))
                            .pipelineId(1)
                            .checkpointId(1L)
                            .states("corrupted-payload".getBytes())
                            .build();
            when(corruptedStorage.getCheckpointsByJobIdAndPipelineId(String.valueOf(jobId), "1"))
                    .thenReturn(Collections.singletonList(badState));

            SeaTunnelEngineContext engineContext = mock(SeaTunnelEngineContext.class);
            EngineStateStores stateStores = mock(EngineStateStores.class);
            @SuppressWarnings("unchecked")
            CounterStateStore<String> counterStore = mock(CounterStateStore.class);
            when(engineContext.getStateStores()).thenReturn(stateStores);
            when(stateStores.checkpointCounterStore()).thenReturn(counterStore);

            JobMaster newMaster = mock(JobMaster.class);
            when(newMaster.getInitializationTimestamp()).thenReturn(2000L);
            CheckpointPlan plan = mock(CheckpointPlan.class);
            when(plan.getPipelineId()).thenReturn(1);
            CheckpointConfig config = new CheckpointConfig();
            config.setCheckpointEnable(true);
            @SuppressWarnings("unchecked")
            IMap<Object, Object> stateMap = mock(IMap.class);

            Assertions.assertThrows(
                    RuntimeException.class,
                    () ->
                            new CheckpointManager(
                                    jobId,
                                    true,
                                    RestoreMode.SAVEPOINT,
                                    jobId,
                                    false,
                                    mock(NodeEngine.class),
                                    newMaster,
                                    Collections.singletonMap(1, plan),
                                    config,
                                    corruptedStorage,
                                    executor,
                                    stateMap,
                                    engineContext,
                                    service));

            // Failed restore must NOT have called onJobStarted() or cleared the existing TTL.
            Assertions.assertTrue(
                    iMap.getEntryView(jobId).getTtl() < Long.MAX_VALUE,
                    "failed savepoint restore must keep original terminal TTL");
            await().atMost(10, TimeUnit.SECONDS)
                    .untilAsserted(
                            () -> Assertions.assertFalse(service.getOverview(jobId).isPresent()));
        } finally {
            executor.shutdownNow();
            store.close();
        }
    }

    @Test
    void testDistributedJobCleanupRecordEnforcesMonitorExpirationAfterMasterTakeover()
            throws Exception {
        String suffix = String.valueOf(System.nanoTime());
        IMap<Long, CheckpointOverview> overviewIMap =
                hazelcastInstance.getMap("checkpoint-monitor-takeover-" + suffix);
        IMap<Object, Object> stateIMap = hazelcastInstance.getMap("takeover-state-" + suffix);
        IMap<Object, Object> tsIMap = hazelcastInstance.getMap("takeover-ts-" + suffix);
        IMap<Long, JobInfo> infoIMap = hazelcastInstance.getMap("takeover-info-" + suffix);
        IMap<Long, JobCleanupRecord> cleanupIMap =
                hazelcastInstance.getMap("takeover-cleanup-" + suffix);
        HazelcastCheckpointOverviewStateStore store =
                new HazelcastCheckpointOverviewStateStore(overviewIMap);
        try {
            long jobId = 760L;
            long round1 = 1000L;

            // Master A recorded an active checkpoint; initial expireJob failed, leaving infinite
            // TTL
            // and residual in-progress state, while JobMaster persisted JobCleanupRecord.
            CheckpointMonitorService masterAMonitor =
                    new CheckpointMonitorService(
                            mockEngineContext(store), 20, 2L, TimeUnit.SECONDS);
            masterAMonitor.onCheckpointTriggered(
                    jobId, round1, 1, 10L, CheckpointType.CHECKPOINT_TYPE, 1_000L, 2);
            Assertions.assertEquals(Long.MAX_VALUE, overviewIMap.getEntryView(jobId).getTtl());

            stateIMap.put(jobId, JobStatus.FAILED);
            infoIMap.put(jobId, new JobInfo(round1, null));
            JobCleanupRecord record =
                    new JobCleanupRecord(
                            round1,
                            JobStatus.FAILED,
                            new LinkedHashSet<>(Collections.singletonList(jobId)),
                            new LinkedHashSet<>(),
                            System.currentTimeMillis());
            cleanupIMap.put(jobId, record);

            // Master B takes over with a fresh CoordinatorService + CheckpointMonitorService.
            CheckpointMonitorService masterBMonitor =
                    new CheckpointMonitorService(
                            mockEngineContext(store), 20, 2L, TimeUnit.SECONDS);
            CoordinatorService masterBCoordinator =
                    Mockito.mock(CoordinatorService.class, Mockito.CALLS_REAL_METHODS);
            SeaTunnelServer masterBServer = mock(SeaTunnelServer.class);
            when(masterBServer.getCheckpointMonitorService()).thenReturn(masterBMonitor);
            EngineConfig engineConfig = new EngineConfig();
            engineConfig.setStateCleanupDelayMillis(0L);
            setField(
                    CoordinatorService.class, masterBCoordinator, "seaTunnelServer", masterBServer);
            setField(CoordinatorService.class, masterBCoordinator, "engineConfig", engineConfig);
            setField(
                    CoordinatorService.class, masterBCoordinator, "runningJobStateIMap", stateIMap);
            setField(
                    CoordinatorService.class,
                    masterBCoordinator,
                    "runningJobStateTimestampsIMap",
                    tsIMap);
            setField(CoordinatorService.class, masterBCoordinator, "runningJobInfoIMap", infoIMap);
            setField(
                    CoordinatorService.class,
                    masterBCoordinator,
                    "pendingJobCleanupIMap",
                    cleanupIMap);

            Method runOnce = CoordinatorService.class.getDeclaredMethod("runPendingJobCleanupOnce");
            runOnce.setAccessible(true);
            runOnce.invoke(masterBCoordinator);

            Assertions.assertTrue(stateIMap.isEmpty());
            Assertions.assertTrue(infoIMap.isEmpty());
            Assertions.assertTrue(cleanupIMap.isEmpty());

            CheckpointOverview expired = masterBMonitor.getOverview(jobId).orElse(null);
            Assertions.assertNotNull(expired);
            Assertions.assertTrue(expired.getPipelines().get(1).getInProgress().isEmpty());
            Assertions.assertTrue(overviewIMap.getEntryView(jobId).getTtl() < Long.MAX_VALUE);

            await().atMost(10, TimeUnit.SECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertFalse(
                                            masterBMonitor.getOverview(jobId).isPresent()));
        } finally {
            store.close();
        }
    }

    @Test
    void testTwoMemberClusterStaleMasterCleanupCannotAffectNewerExecutionRound() {
        String clusterName = "CheckpointMonitorTwoMembers-" + System.nanoTime();
        int portA = TestUtils.getAvailablePort();
        int portB = TestUtils.getAvailablePort();
        Config configA = twoMemberLoopbackConfig(clusterName, portA, portB);
        Config configB = twoMemberLoopbackConfig(clusterName, portB, portA);

        HazelcastInstance memberA = Hazelcast.newHazelcastInstance(configA);
        HazelcastInstance memberB = Hazelcast.newHazelcastInstance(configB);
        HazelcastCheckpointOverviewStateStore storeA = null;
        HazelcastCheckpointOverviewStateStore storeB = null;
        try {
            await().atMost(15, TimeUnit.SECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertEquals(
                                            2, memberA.getCluster().getMembers().size()));

            String mapName = "checkpoint-monitor-two-members-" + System.nanoTime();
            IMap<Long, CheckpointOverview> mapA = memberA.getMap(mapName);
            IMap<Long, CheckpointOverview> mapB = memberB.getMap(mapName);
            storeA = new HazelcastCheckpointOverviewStateStore(mapA);
            storeB = new HazelcastCheckpointOverviewStateStore(mapB);

            CheckpointMonitorService serviceA =
                    new CheckpointMonitorService(
                            mockEngineContext(storeA), 20, 2L, TimeUnit.SECONDS);
            CheckpointMonitorService serviceB =
                    new CheckpointMonitorService(
                            mockEngineContext(storeB), 20, 2L, TimeUnit.SECONDS);

            long jobId = 770L;
            long round1 = 1000L;
            long round2 = 2000L;

            // Round 1 ran on member A.
            serviceA.onCheckpointTriggered(
                    jobId, round1, 1, 10L, CheckpointType.CHECKPOINT_TYPE, 1_000L, 2);

            // Member B starts Round 2 for the same jobId and triggers checkpoint 20.
            serviceB.onJobStarted(jobId, round2);
            serviceB.onCheckpointTriggered(
                    jobId, round2, 1, 20L, CheckpointType.CHECKPOINT_TYPE, 2_000L, 2);

            // Stale member A attempts late expire, fallback cleanup, and immediate removal for
            // Round 1 across the cluster.
            serviceA.expireJob(jobId, round1);
            serviceA.ensureTerminalCleanup(
                    jobId, round1, JobStatus.FAILED, System.currentTimeMillis());
            serviceA.cleanupJob(jobId, round1);

            // Member B's active Round 2 must remain intact with infinite TTL and in-progress cp 20.
            Assertions.assertEquals(Long.MAX_VALUE, mapB.getEntryView(jobId).getTtl());
            CheckpointOverview active = serviceB.getOverview(jobId).orElse(null);
            Assertions.assertNotNull(active);
            Assertions.assertEquals(round2, active.getOwnerInitializationTimestamp());
            Assertions.assertTrue(
                    active.getPipelines().get(1).getInProgress().stream()
                            .anyMatch(cp -> cp.getCheckpointId() == 20L));

            // Entry must survive past member A's 2-second TTL.
            await().pollDelay(3, TimeUnit.SECONDS)
                    .atMost(5, TimeUnit.SECONDS)
                    .untilAsserted(
                            () -> Assertions.assertTrue(serviceB.getOverview(jobId).isPresent()));
        } finally {
            if (storeA != null) {
                storeA.close();
            }
            if (storeB != null) {
                storeB.close();
            }
            memberB.shutdown();
            memberA.shutdown();
        }
    }

    @Test
    void testLateCallbacksPreserveTtlAndNeverResurrectWithoutLocalState() {
        IMap<Long, CheckpointOverview> iMap =
                hazelcastInstance.getMap("checkpoint-monitor-late-callbacks-" + System.nanoTime());
        HazelcastCheckpointOverviewStateStore store =
                new HazelcastCheckpointOverviewStateStore(iMap);
        CheckpointMonitorService service =
                new CheckpointMonitorService(mockEngineContext(store), 20, 2L, TimeUnit.SECONDS);
        // Independent instance with zero local history of prior jobs (proves no LRU dependency).
        CheckpointMonitorService statelessPeer =
                new CheckpointMonitorService(mockEngineContext(store), 20, 2L, TimeUnit.SECONDS);
        try {
            // 1. Late ACK after expireJob from a stateless peer must be ignored and keep TTL.
            long ackJobId = 801L;
            service.onCheckpointTriggered(
                    ackJobId, 1000L, 1, 1L, CheckpointType.CHECKPOINT_TYPE, 1_000L, 2);
            service.expireJob(ackJobId, 1000L);
            statelessPeer.onCheckpointAcknowledge(ackJobId, 1000L, 1, 1L, 1, 2);

            Assertions.assertTrue(
                    iMap.getEntryView(ackJobId).getTtl() < Long.MAX_VALUE,
                    "late ACK must not reset TTL to infinite");
            await().atMost(10, TimeUnit.SECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertFalse(
                                            service.getOverview(ackJobId).isPresent()));

            // Late ACK after expiry must not resurrect the entry.
            statelessPeer.onCheckpointAcknowledge(ackJobId, 1000L, 1, 1L, 2, 2);
            Assertions.assertFalse(service.getOverview(ackJobId).isPresent());

            // 2. Late onCheckpointFailed after expireJob records failure while preserving TTL.
            long failedJobId = 802L;
            service.onCheckpointTriggered(
                    failedJobId, 1000L, 1, 1L, CheckpointType.CHECKPOINT_TYPE, 2_000L, 2);
            service.expireJob(failedJobId, 1000L);
            statelessPeer.onCheckpointFailed(
                    failedJobId,
                    1000L,
                    1,
                    1L,
                    CheckpointType.CHECKPOINT_TYPE,
                    CheckpointCloseReason.PIPELINE_END,
                    new RuntimeException("late error"),
                    2_000L);

            CheckpointOverview failedOverview = service.getOverview(failedJobId).orElse(null);
            Assertions.assertNotNull(failedOverview);
            Assertions.assertNotNull(failedOverview.getPipelines().get(1).getLatestFailed());
            Assertions.assertEquals(
                    0L, failedOverview.getPipelines().get(1).getCounts().getInProgress());
            Assertions.assertTrue(
                    iMap.getEntryView(failedJobId).getTtl() < Long.MAX_VALUE,
                    "late failure callback must preserve bounded TTL instead of resetting to infinite");
            await().atMost(10, TimeUnit.SECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertFalse(
                                            service.getOverview(failedJobId).isPresent()));

            // Late failure after TTL already elapsed must not resurrect the entry.
            statelessPeer.onCheckpointFailed(
                    failedJobId,
                    1000L,
                    1,
                    2L,
                    CheckpointType.CHECKPOINT_TYPE,
                    CheckpointCloseReason.PIPELINE_END,
                    null,
                    3_000L);
            Assertions.assertFalse(service.getOverview(failedJobId).isPresent());

            // 3. Late callbacks after cleanupJob (FINISHED/CANCELED) must not resurrect the entry.
            long cleanedJobId = 803L;
            service.onCheckpointTriggered(
                    cleanedJobId, 1000L, 1, 1L, CheckpointType.CHECKPOINT_TYPE, 4_000L, 1);
            service.cleanupJob(cleanedJobId, 1000L);
            statelessPeer.onCheckpointAcknowledge(cleanedJobId, 1000L, 1, 1L, 1, 1);
            statelessPeer.onCheckpointFailed(
                    cleanedJobId,
                    1000L,
                    1,
                    1L,
                    CheckpointType.CHECKPOINT_TYPE,
                    CheckpointCloseReason.PIPELINE_END,
                    null,
                    4_000L);
            Assertions.assertFalse(service.getOverview(cleanedJobId).isPresent());

            // 4. Successful savepoint restart (onJobStarted with newer round) clears old TTL.
            long restartJobId = 804L;
            service.onCheckpointTriggered(
                    restartJobId, 1000L, 1, 1L, CheckpointType.SAVEPOINT_TYPE, 5_000L, 1);
            service.expireJob(restartJobId, 1000L);
            Assertions.assertTrue(iMap.getEntryView(restartJobId).getTtl() < Long.MAX_VALUE);

            service.onJobStarted(restartJobId, 2000L);
            Assertions.assertEquals(Long.MAX_VALUE, iMap.getEntryView(restartJobId).getTtl());
            service.onCheckpointTriggered(
                    restartJobId, 2000L, 1, 2L, CheckpointType.CHECKPOINT_TYPE, 6_000L, 1);
            await().pollDelay(3, TimeUnit.SECONDS)
                    .atMost(5, TimeUnit.SECONDS)
                    .untilAsserted(
                            () -> {
                                CheckpointOverview restarted =
                                        service.getOverview(restartJobId).orElse(null);
                                Assertions.assertNotNull(restarted);
                                Assertions.assertEquals(
                                        2L,
                                        restarted.getPipelines().get(1).getCounts().getTriggered());
                            });
        } finally {
            store.close();
        }
    }

    @Test
    void testMonitorOnlyRetryNeverDeletesRunningStateOfNewJobRound() throws Exception {
        String suffix = String.valueOf(System.nanoTime());
        IMap<Long, CheckpointOverview> overviewIMap =
                hazelcastInstance.getMap("checkpoint-monitor-p1-" + suffix);
        IMap<Object, Object> stateIMap = hazelcastInstance.getMap("p1-state-" + suffix);
        IMap<Object, Object> tsIMap = hazelcastInstance.getMap("p1-ts-" + suffix);
        IMap<Long, JobInfo> infoIMap = hazelcastInstance.getMap("p1-info-" + suffix);
        IMap<Long, JobCleanupRecord> cleanupIMap = hazelcastInstance.getMap("p1-cleanup-" + suffix);
        HazelcastCheckpointOverviewStateStore store =
                spy(new HazelcastCheckpointOverviewStateStore(overviewIMap));
        try {
            long jobId = 901L;
            long round1 = 100L;
            long round2 = 200L;

            doThrow(new IllegalStateException("retry failed"))
                    .doCallRealMethod()
                    .when(store)
                    .expire(eq(jobId), eq(round1), anyLong(), any(TimeUnit.class), anyBoolean());

            CheckpointMonitorService monitor =
                    new CheckpointMonitorService(
                            mockEngineContext(store), 20, 60L, TimeUnit.SECONDS);
            monitor.onCheckpointTriggered(
                    jobId, round1, 1, 10L, CheckpointType.CHECKPOINT_TYPE, 1_000L, 1);

            infoIMap.put(jobId, new JobInfo(round1, null));
            stateIMap.put(jobId, JobStatus.SAVEPOINT_DONE);
            tsIMap.put(jobId, new Long[JobStatus.values().length]);
            cleanupIMap.put(
                    jobId,
                    new JobCleanupRecord(
                            round1,
                            JobStatus.SAVEPOINT_DONE,
                            new LinkedHashSet<>(Collections.singletonList(jobId)),
                            new LinkedHashSet<>(Collections.singletonList(jobId)),
                            System.currentTimeMillis()));

            CoordinatorService coordinator =
                    Mockito.mock(CoordinatorService.class, Mockito.CALLS_REAL_METHODS);
            SeaTunnelServer server = mock(SeaTunnelServer.class);
            when(server.getCheckpointMonitorService()).thenReturn(monitor);
            EngineConfig engineConfig = new EngineConfig();
            engineConfig.setStateCleanupDelayMillis(0L);
            setField(CoordinatorService.class, coordinator, "seaTunnelServer", server);
            setField(CoordinatorService.class, coordinator, "engineConfig", engineConfig);
            setField(CoordinatorService.class, coordinator, "runningJobStateIMap", stateIMap);
            setField(
                    CoordinatorService.class, coordinator, "runningJobStateTimestampsIMap", tsIMap);
            setField(CoordinatorService.class, coordinator, "runningJobInfoIMap", infoIMap);
            setField(CoordinatorService.class, coordinator, "pendingJobCleanupIMap", cleanupIMap);
            setField(CoordinatorService.class, coordinator, "isActive", true);

            Method runOnce = CoordinatorService.class.getDeclaredMethod("runPendingJobCleanupOnce");
            runOnce.setAccessible(true);
            runOnce.invoke(coordinator);

            // Engine state maps must be cleaned while the retained retry record carries no engine
            // state keys.
            Assertions.assertNull(infoIMap.get(jobId));
            Assertions.assertNull(stateIMap.get(jobId));
            Assertions.assertNull(tsIMap.get(jobId));
            JobCleanupRecord retained = cleanupIMap.get(jobId);
            Assertions.assertNotNull(retained);
            Assertions.assertTrue(retained.getStateKeys().isEmpty());
            Assertions.assertTrue(retained.getTimestampKeys().isEmpty());

            // A new round for the same jobId starts before the monitor retry sweep runs.
            infoIMap.put(jobId, new JobInfo(round2, null));
            stateIMap.put(jobId, JobStatus.RUNNING);
            tsIMap.put(jobId, new Long[JobStatus.values().length]);
            monitor.onJobStarted(jobId, round2);

            Method sweep = CoordinatorService.class.getDeclaredMethod("cleanupOverduePendingJobs");
            sweep.setAccessible(true);
            sweep.invoke(coordinator);

            // Stale monitor-only retry must leave round2 engine state and monitor state intact.
            Assertions.assertEquals(round2, infoIMap.get(jobId).getInitializationTimestamp());
            Assertions.assertEquals(JobStatus.RUNNING, stateIMap.get(jobId));
            Assertions.assertTrue(tsIMap.containsKey(jobId));
            Assertions.assertFalse(cleanupIMap.containsKey(jobId));
            Assertions.assertEquals(
                    round2, overviewIMap.get(jobId).getOwnerInitializationTimestamp());
            Assertions.assertEquals(Long.MAX_VALUE, overviewIMap.getEntryView(jobId).getTtl());
        } finally {
            store.close();
        }
    }

    @Test
    void testFailedRestorePreservesMonitorOnlyRetryRecord() throws Exception {
        String suffix = String.valueOf(System.nanoTime());
        IMap<Long, CheckpointOverview> overviewIMap =
                hazelcastInstance.getMap("checkpoint-monitor-restore-loss-" + suffix);
        IMap<Object, Object> stateIMap = hazelcastInstance.getMap("restore-state-" + suffix);
        IMap<Object, Object> tsIMap = hazelcastInstance.getMap("restore-ts-" + suffix);
        IMap<Long, JobInfo> infoIMap = hazelcastInstance.getMap("restore-info-" + suffix);
        IMap<Long, JobCleanupRecord> cleanupIMap =
                hazelcastInstance.getMap("restore-cleanup-" + suffix);
        HazelcastCheckpointOverviewStateStore store =
                spy(new HazelcastCheckpointOverviewStateStore(overviewIMap));
        try {
            long jobId = 902L;
            long round1 = 100L;

            doThrow(new IllegalStateException("restore retry failed"))
                    .doCallRealMethod()
                    .when(store)
                    .expire(eq(jobId), eq(round1), anyLong(), any(TimeUnit.class), anyBoolean());

            CheckpointMonitorService monitor =
                    new CheckpointMonitorService(
                            mockEngineContext(store), 20, 2L, TimeUnit.SECONDS);
            monitor.onCheckpointTriggered(
                    jobId, round1, 1, 10L, CheckpointType.CHECKPOINT_TYPE, 1_000L, 1);

            infoIMap.put(jobId, new JobInfo(round1, null));
            stateIMap.put(jobId, JobStatus.SAVEPOINT_DONE);
            tsIMap.put(jobId, new Long[JobStatus.values().length]);
            JobCleanupRecord record =
                    new JobCleanupRecord(
                            round1,
                            JobStatus.SAVEPOINT_DONE,
                            new LinkedHashSet<>(Collections.singletonList(jobId)),
                            new LinkedHashSet<>(Collections.singletonList(jobId)),
                            System.currentTimeMillis());
            cleanupIMap.put(jobId, record);

            CoordinatorService coordinator =
                    Mockito.mock(CoordinatorService.class, Mockito.CALLS_REAL_METHODS);
            SeaTunnelServer server = mock(SeaTunnelServer.class);
            when(server.getCheckpointMonitorService()).thenReturn(monitor);
            EngineConfig engineConfig = new EngineConfig();
            engineConfig.setStateCleanupDelayMillis(60_000L);
            setField(CoordinatorService.class, coordinator, "seaTunnelServer", server);
            setField(CoordinatorService.class, coordinator, "engineConfig", engineConfig);
            setField(CoordinatorService.class, coordinator, "runningJobStateIMap", stateIMap);
            setField(
                    CoordinatorService.class, coordinator, "runningJobStateTimestampsIMap", tsIMap);
            setField(CoordinatorService.class, coordinator, "runningJobInfoIMap", infoIMap);
            setField(CoordinatorService.class, coordinator, "pendingJobCleanupIMap", cleanupIMap);
            setField(CoordinatorService.class, coordinator, "isActive", true);

            Method cleanupForRestore =
                    CoordinatorService.class.getDeclaredMethod(
                            "cleanupPendingJobStateForRestore", long.class, JobCleanupRecord.class);
            cleanupForRestore.setAccessible(true);
            JobCleanupRecord monitorOnly =
                    (JobCleanupRecord) cleanupForRestore.invoke(coordinator, jobId, record);

            Method ensureMonitorCleanup =
                    CoordinatorService.class.getDeclaredMethod(
                            "ensureTerminalCheckpointMonitorCleanup",
                            long.class,
                            JobCleanupRecord.class);
            ensureMonitorCleanup.setAccessible(true);
            Assertions.assertFalse(
                    (Boolean) ensureMonitorCleanup.invoke(coordinator, jobId, monitorOnly));

            // Engine state is cleared for restore, while monitor-only record survives restore
            // failure.
            Assertions.assertNull(infoIMap.get(jobId));
            Assertions.assertNull(stateIMap.get(jobId));
            Assertions.assertNull(tsIMap.get(jobId));
            Assertions.assertTrue(cleanupIMap.containsKey(jobId));
            Assertions.assertTrue(cleanupIMap.get(jobId).getStateKeys().isEmpty());

            // Subsequent periodic sweep retries monitor-only cleanup immediately without waiting
            // for stateCleanupDelayMillis.
            Method sweep = CoordinatorService.class.getDeclaredMethod("cleanupOverduePendingJobs");
            sweep.setAccessible(true);
            sweep.invoke(coordinator);

            Assertions.assertFalse(cleanupIMap.containsKey(jobId));
            Assertions.assertTrue(overviewIMap.getEntryView(jobId).getTtl() < Long.MAX_VALUE);
            await().atMost(10, TimeUnit.SECONDS)
                    .untilAsserted(() -> Assertions.assertFalse(overviewIMap.containsKey(jobId)));
        } finally {
            store.close();
        }
    }

    @Test
    void testLateAsyncTriggerAfterCancelNeverResurrectsMonitorEntry() throws Exception {
        IMap<Long, CheckpointOverview> overviewIMap =
                hazelcastInstance.getMap("checkpoint-monitor-late-trigger-" + System.nanoTime());
        IMap<Object, Object> runningStateIMap =
                hazelcastInstance.getMap("checkpoint-running-late-trigger-" + System.nanoTime());
        HazelcastCheckpointOverviewStateStore store =
                new HazelcastCheckpointOverviewStateStore(overviewIMap);
        ExecutorService executor = Executors.newCachedThreadPool();
        try {
            long jobId = 903L;
            long round1 = 100L;
            CheckpointMonitorService service =
                    new CheckpointMonitorService(
                            mockEngineContext(store), 20, 60L, TimeUnit.SECONDS);

            CheckpointManager manager =
                    Mockito.mock(CheckpointManager.class, Mockito.CALLS_REAL_METHODS);
            JobMaster jobMaster = mock(JobMaster.class);
            when(jobMaster.getInitializationTimestamp()).thenReturn(round1);
            setField(CheckpointManager.class, manager, "jobMaster", jobMaster);
            CheckpointPlan plan = mock(CheckpointPlan.class);
            when(plan.getPipelineId()).thenReturn(1);
            when(plan.getPipelineSubtasks()).thenReturn(Collections.emptySet());
            when(plan.getPipelineActions()).thenReturn(Collections.emptyMap());
            when(plan.getSubtaskActions()).thenReturn(Collections.emptyMap());
            when(plan.getStartingSubtasks()).thenReturn(Collections.emptySet());

            CountDownLatch counterEntered = new CountDownLatch(1);
            CountDownLatch counterRelease = new CountDownLatch(1);
            CheckpointIDCounter counter = mock(CheckpointIDCounter.class);
            when(counter.getAndIncrement())
                    .thenAnswer(
                            invocation -> {
                                counterEntered.countDown();
                                counterRelease.await(10, TimeUnit.SECONDS);
                                return 20L;
                            });

            CheckpointConfig config = mock(CheckpointConfig.class, Mockito.RETURNS_DEEP_STUBS);
            when(config.getCheckpointInterval()).thenReturn(300_000L);
            runningStateIMap.set(
                    "checkpoint_state_" + jobId + "_1", CheckpointCoordinatorStatus.RUNNING);

            CheckpointCoordinator coordinator =
                    new CheckpointCoordinator(
                            manager,
                            null,
                            config,
                            jobId,
                            plan,
                            counter,
                            null,
                            executor,
                            runningStateIMap,
                            false,
                            service);
            Field readyField = CheckpointCoordinator.class.getDeclaredField("isAllTaskReady");
            readyField.setAccessible(true);
            ((AtomicBoolean) readyField.get(coordinator)).set(true);

            service.onJobStarted(jobId, round1);
            service.onCheckpointTriggered(
                    jobId, round1, 1, 12L, CheckpointType.CHECKPOINT_TYPE, 1_000L, 1);

            Method tryTrigger =
                    CheckpointCoordinator.class.getDeclaredMethod(
                            "tryTriggerPendingCheckpoint", CheckpointType.class);
            tryTrigger.setAccessible(true);
            tryTrigger.invoke(coordinator, CheckpointType.CHECKPOINT_TYPE);

            Assertions.assertTrue(counterEntered.await(5, TimeUnit.SECONDS));
            Assertions.assertEquals(
                    CheckpointCoordinatorStatus.CANCELED,
                    coordinator.cancelCheckpoint().join().getCheckpointCoordinatorStatus());
            Assertions.assertTrue(service.cleanupJob(jobId, round1));
            Assertions.assertFalse(overviewIMap.containsKey(jobId));

            counterRelease.countDown();
            executor.shutdown();
            Assertions.assertTrue(executor.awaitTermination(5, TimeUnit.SECONDS));

            Assertions.assertFalse(
                    overviewIMap.containsKey(jobId),
                    "late async trigger after cancel must not resurrect removed monitor entry");
        } finally {
            executor.shutdownNow();
            store.close();
        }
    }

    @Test
    @SuppressWarnings("unchecked")
    void testPeriodicCleanupSurvivesOperationTimeoutOnIsEmpty() throws Exception {
        CoordinatorService coordinator =
                Mockito.mock(CoordinatorService.class, Mockito.CALLS_REAL_METHODS);
        IMap<Long, JobCleanupRecord> jobCleanupIMap = mock(IMap.class);
        IMap<PipelineLocation, PipelineCleanupRecord> pipelineCleanupIMap = mock(IMap.class);
        when(jobCleanupIMap.isEmpty())
                .thenThrow(new OperationTimeoutException("injected job timeout"))
                .thenReturn(true);
        when(pipelineCleanupIMap.isEmpty())
                .thenThrow(new OperationTimeoutException("injected pipeline timeout"))
                .thenReturn(true);

        setField(CoordinatorService.class, coordinator, "isActive", true);
        setField(
                CoordinatorService.class,
                coordinator,
                "logger",
                Logger.getLogger(CoordinatorService.class));
        setField(CoordinatorService.class, coordinator, "pendingJobCleanupIMap", jobCleanupIMap);
        setField(
                CoordinatorService.class,
                coordinator,
                "pendingPipelineCleanupIMap",
                pipelineCleanupIMap);

        Method cleanupPipelines =
                CoordinatorService.class.getDeclaredMethod("cleanupPendingPipelines");
        cleanupPipelines.setAccessible(true);
        Method cleanupJobs =
                CoordinatorService.class.getDeclaredMethod("cleanupOverduePendingJobs");
        cleanupJobs.setAccessible(true);

        ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor();
        AtomicInteger ticks = new AtomicInteger();
        try {
            ScheduledFuture<?> future =
                    scheduler.scheduleAtFixedRate(
                            () -> {
                                try {
                                    cleanupPipelines.invoke(coordinator);
                                    cleanupJobs.invoke(coordinator);
                                    ticks.incrementAndGet();
                                } catch (Exception e) {
                                    throw new RuntimeException(e);
                                }
                            },
                            0L,
                            20L,
                            TimeUnit.MILLISECONDS);

            await().atMost(5, TimeUnit.SECONDS)
                    .untilAsserted(() -> Assertions.assertTrue(ticks.get() >= 2));
            Assertions.assertFalse(
                    future.isDone(),
                    "periodic cleanup schedule must survive Hazelcast OperationTimeoutException");
            future.cancel(false);
        } finally {
            scheduler.shutdownNow();
        }
    }

    @Test
    void testCheckpointOverviewPreservesLegacySerialVersionUid() {
        Assertions.assertEquals(
                5236616083406089488L,
                ObjectStreamClass.lookup(CheckpointOverview.class).getSerialVersionUID());

        InternalSerializationService serializationService =
                new DefaultSerializationServiceBuilder().build();
        try {
            CheckpointOverview overview = new CheckpointOverview(905L);
            overview.setOwnerInitializationTimestamp(1234L);
            overview.setExpireAtMillis(5678L);
            overview.getOrCreatePipeline(1).getCounts().incrementTriggered();

            Data serialized = serializationService.toData(overview);
            CheckpointOverview restored = serializationService.toObject(serialized);

            Assertions.assertEquals(905L, restored.getJobId());
            Assertions.assertEquals(1234L, restored.getOwnerInitializationTimestamp());
            Assertions.assertEquals(5678L, restored.getExpireAtMillis());
            Assertions.assertEquals(1L, restored.getOrCreatePipeline(1).getCounts().getTriggered());
        } finally {
            serializationService.dispose();
        }
    }

    @Test
    void testSavepointDoesNotDeadlockWithInFlightCheckpointIdAllocation() throws Exception {
        IMap<Long, CheckpointOverview> overviewIMap =
                hazelcastInstance.getMap("checkpoint-monitor-savepoint-lock-" + System.nanoTime());
        IMap<Object, Object> runningStateIMap =
                hazelcastInstance.getMap("checkpoint-running-savepoint-lock-" + System.nanoTime());
        HazelcastCheckpointOverviewStateStore store =
                new HazelcastCheckpointOverviewStateStore(overviewIMap);
        ExecutorService executor = Executors.newCachedThreadPool();
        ExecutorService savepointCaller = Executors.newSingleThreadExecutor();
        try {
            long jobId = 906L;
            long round1 = 100L;
            CheckpointMonitorService service =
                    new CheckpointMonitorService(
                            mockEngineContext(store), 20, 60L, TimeUnit.SECONDS);

            CheckpointManager manager =
                    Mockito.mock(CheckpointManager.class, Mockito.CALLS_REAL_METHODS);
            JobMaster jobMaster = mock(JobMaster.class);
            when(jobMaster.getInitializationTimestamp()).thenReturn(round1);
            setField(CheckpointManager.class, manager, "jobMaster", jobMaster);

            TaskLocation location = new TaskLocation(new TaskGroupLocation(jobId, 1, 11L), 0, 0);
            CheckpointPlan plan = mock(CheckpointPlan.class);
            when(plan.getPipelineId()).thenReturn(1);
            when(plan.getPipelineSubtasks()).thenReturn(Collections.singleton(location));
            when(plan.getPipelineActions()).thenReturn(Collections.emptyMap());
            when(plan.getSubtaskActions()).thenReturn(Collections.emptyMap());
            when(plan.getStartingSubtasks()).thenReturn(Collections.singleton(location));

            CountDownLatch counterEntered = new CountDownLatch(1);
            CountDownLatch counterRelease = new CountDownLatch(1);
            CheckpointIDCounter counter = mock(CheckpointIDCounter.class);
            when(counter.getAndIncrement())
                    .thenAnswer(
                            invocation -> {
                                counterEntered.countDown();
                                counterRelease.await(10, TimeUnit.SECONDS);
                                return 20L;
                            })
                    .thenReturn(21L);

            CheckpointConfig config = mock(CheckpointConfig.class, Mockito.RETURNS_DEEP_STUBS);
            when(config.getCheckpointInterval()).thenReturn(300_000L);
            when(config.getStorage().getMaxRetainedCheckpoints()).thenReturn(3);
            runningStateIMap.set(
                    "checkpoint_state_" + jobId + "_1", CheckpointCoordinatorStatus.RUNNING);

            CheckpointCoordinator coordinator =
                    spy(
                            new CheckpointCoordinator(
                                    manager,
                                    mock(CheckpointStorage.class),
                                    config,
                                    jobId,
                                    plan,
                                    counter,
                                    null,
                                    executor,
                                    runningStateIMap,
                                    false,
                                    service));
            CompletableFuture<CheckpointBarrier> firstBarrier = new CompletableFuture<>();
            CompletableFuture<CheckpointBarrier> secondBarrier = new CompletableFuture<>();
            doAnswer(
                            invocation -> {
                                CheckpointBarrier barrier = invocation.getArgument(0);
                                if (barrier.getId() == 20L) {
                                    firstBarrier.complete(barrier);
                                } else if (barrier.getId() == 21L) {
                                    secondBarrier.complete(barrier);
                                }
                                return new InvocationFuture<?>[0];
                            })
                    .when(coordinator)
                    .triggerCheckpoint(any(CheckpointBarrier.class));
            doReturn(new InvocationFuture<?>[0])
                    .when(coordinator)
                    .notifyCheckpointCompleted(any(CompletedCheckpoint.class));
            doReturn(new InvocationFuture<?>[0])
                    .when(coordinator)
                    .notifyCheckpointEnd(any(CompletedCheckpoint.class));
            Field readyField = CheckpointCoordinator.class.getDeclaredField("isAllTaskReady");
            readyField.setAccessible(true);
            ((AtomicBoolean) readyField.get(coordinator)).set(true);

            service.onJobStarted(jobId, round1);
            Method tryTrigger =
                    CheckpointCoordinator.class.getDeclaredMethod(
                            "tryTriggerPendingCheckpoint", CheckpointType.class);
            tryTrigger.setAccessible(true);
            tryTrigger.invoke(coordinator, CheckpointType.CHECKPOINT_TYPE);
            Assertions.assertTrue(counterEntered.await(5, TimeUnit.SECONDS));

            // Start savepoint while periodic checkpoint 20 is still awaiting ID allocation.
            Future<PassiveCompletableFuture<CompletedCheckpoint>> savepointFuture =
                    savepointCaller.submit(coordinator::startSavepoint);

            // Release checkpoint 20 ID; startSavepoint must release lock while waiting so
            // checkpoint 20 can register, emit barrier, complete, and unblock savepoint 21.
            counterRelease.countDown();
            CheckpointBarrier barrier20 = firstBarrier.get(5, TimeUnit.SECONDS);
            Assertions.assertEquals(20L, barrier20.getId());

            Method acknowledgeTask =
                    CheckpointCoordinator.class.getDeclaredMethod(
                            "acknowledgeTask", TaskAcknowledgeOperation.class);
            acknowledgeTask.setAccessible(true);
            acknowledgeTask.invoke(
                    coordinator,
                    new TaskAcknowledgeOperation(location, barrier20, Collections.emptyList()));

            Assertions.assertNotNull(savepointFuture.get(5, TimeUnit.SECONDS));
            CheckpointBarrier barrier21 = secondBarrier.get(5, TimeUnit.SECONDS);
            Assertions.assertEquals(21L, barrier21.getId());
            Assertions.assertTrue(barrier21.getCheckpointType().isSavepoint());

            coordinator.cancelCheckpoint().join();
        } finally {
            savepointCaller.shutdownNow();
            executor.shutdownNow();
            store.close();
        }
    }

    @Test
    void testStaleTakeoverZombieCleanupSkipsNewerJobRound() throws Exception {
        String suffix = String.valueOf(System.nanoTime());
        IMap<Object, Object> stateIMap = hazelcastInstance.getMap("takeover-race-state-" + suffix);
        IMap<Object, Object> tsIMap = hazelcastInstance.getMap("takeover-race-ts-" + suffix);
        IMap<Long, JobInfo> infoIMap = hazelcastInstance.getMap("takeover-race-info-" + suffix);
        IMap<Long, JobCleanupRecord> cleanupIMap =
                hazelcastInstance.getMap("takeover-race-cleanup-" + suffix);

        long jobId = 907L;
        long round1 = 100L;
        long round2 = 200L;
        JobInfo staleRound1Info = new JobInfo(round1, null);
        JobInfo activeRound2Info = new JobInfo(round2, null);

        // Round 2 is already active, while a monitor-only record from round 1 still exists.
        infoIMap.put(jobId, activeRound2Info);
        stateIMap.put(jobId, JobStatus.RUNNING);
        tsIMap.put(jobId, new Long[JobStatus.values().length]);
        cleanupIMap.put(
                jobId,
                new JobCleanupRecord(
                        round1,
                        JobStatus.SAVEPOINT_DONE,
                        new LinkedHashSet<>(),
                        new LinkedHashSet<>(),
                        System.currentTimeMillis()));

        CoordinatorService coordinator =
                Mockito.mock(CoordinatorService.class, Mockito.CALLS_REAL_METHODS);
        setField(CoordinatorService.class, coordinator, "runningJobStateIMap", stateIMap);
        setField(CoordinatorService.class, coordinator, "runningJobStateTimestampsIMap", tsIMap);
        setField(CoordinatorService.class, coordinator, "runningJobInfoIMap", infoIMap);
        setField(CoordinatorService.class, coordinator, "pendingJobCleanupIMap", cleanupIMap);

        Method cleanupZombie =
                CoordinatorService.class.getDeclaredMethod(
                        "cleanupTerminalZombieJob", long.class, JobInfo.class, JobStatus.class);
        cleanupZombie.setAccessible(true);
        cleanupZombie.invoke(coordinator, jobId, staleRound1Info, JobStatus.SAVEPOINT_DONE);

        Assertions.assertEquals(round2, infoIMap.get(jobId).getInitializationTimestamp());
        Assertions.assertEquals(JobStatus.RUNNING, stateIMap.get(jobId));
        Assertions.assertTrue(tsIMap.containsKey(jobId));
    }

    @Test
    void testLateCheckpointCompletedAfterCancelNeverResurrectsMonitorEntry() {
        IMap<Long, CheckpointOverview> overviewIMap =
                hazelcastInstance.getMap("checkpoint-monitor-late-complete-" + System.nanoTime());
        HazelcastCheckpointOverviewStateStore store =
                new HazelcastCheckpointOverviewStateStore(overviewIMap);
        CheckpointMonitorService service =
                new CheckpointMonitorService(mockEngineContext(store), 20, 60L, TimeUnit.SECONDS);
        try {
            long jobId = 908L;
            long round1 = 100L;
            service.onCheckpointTriggered(
                    jobId, round1, 1, 20L, CheckpointType.CHECKPOINT_TYPE, 1_000L, 1);
            Assertions.assertTrue(service.cleanupJob(jobId, round1));
            Assertions.assertFalse(overviewIMap.containsKey(jobId));

            CompletedCheckpoint lateCompleted =
                    new CompletedCheckpoint(
                            jobId,
                            1,
                            20L,
                            1_000L,
                            CheckpointType.CHECKPOINT_TYPE,
                            2_000L,
                            Collections.emptyMap(),
                            Collections.emptyMap());
            service.onCheckpointCompleted(lateCompleted, round1, 64L);

            Assertions.assertFalse(
                    overviewIMap.containsKey(jobId),
                    "late checkpoint completion after cleanupJob must not resurrect removed monitor entry");
        } finally {
            store.close();
        }
    }

    private static Config twoMemberLoopbackConfig(String clusterName, int myPort, int peerPort) {
        Config config = new Config();
        config.setClusterName(clusterName);
        config.getNetworkConfig().setPort(myPort);
        config.getNetworkConfig().setPortAutoIncrement(false);
        config.getNetworkConfig().getInterfaces().setEnabled(true).addInterface("127.0.0.1");
        config.getNetworkConfig().getJoin().getMulticastConfig().setEnabled(false);
        config.getNetworkConfig()
                .getJoin()
                .getTcpIpConfig()
                .setEnabled(true)
                .addMember("127.0.0.1:" + myPort)
                .addMember("127.0.0.1:" + peerPort);
        return config;
    }

    private static SeaTunnelEngineContext mockEngineContext(CheckpointOverviewStateStore store) {
        SeaTunnelEngineContext engineContext = mock(SeaTunnelEngineContext.class);
        EngineStateStores stateStores = mock(EngineStateStores.class);
        AuxiliaryStateStores auxiliary = mock(AuxiliaryStateStores.class);
        when(engineContext.getStateStores()).thenReturn(stateStores);
        when(stateStores.auxiliary()).thenReturn(auxiliary);
        when(auxiliary.checkpointOverviewStateStore()).thenReturn(store);
        return engineContext;
    }

    private static void setField(Class<?> owner, Object target, String name, Object value)
            throws Exception {
        Field field = owner.getDeclaredField(name);
        field.setAccessible(true);
        field.set(target, value);
    }
}
