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

import org.apache.seatunnel.common.utils.ReflectionUtils;
import org.apache.seatunnel.engine.common.config.EngineConfig;
import org.apache.seatunnel.engine.common.exception.SavePointFailedException;
import org.apache.seatunnel.engine.common.utils.PassiveCompletableFuture;
import org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture;
import org.apache.seatunnel.engine.core.job.JobImmutableInformation;
import org.apache.seatunnel.engine.server.common.SeaTunnelEngineContext;
import org.apache.seatunnel.engine.server.dag.physical.PhysicalPlan;
import org.apache.seatunnel.engine.server.dag.physical.PipelineLocation;
import org.apache.seatunnel.engine.server.execution.PendingJobInfo;
import org.apache.seatunnel.engine.server.execution.PendingSourceState;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.master.JobMaster;
import org.apache.seatunnel.engine.server.resourcemanager.AbstractResourceManager;
import org.apache.seatunnel.engine.server.resourcemanager.OrphanSlotReconciler;
import org.apache.seatunnel.engine.server.resourcemanager.resource.CPU;
import org.apache.seatunnel.engine.server.resourcemanager.resource.Memory;
import org.apache.seatunnel.engine.server.resourcemanager.resource.ResourceProfile;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SlotProfile;
import org.apache.seatunnel.engine.server.resourcemanager.worker.WorkerProfile;
import org.apache.seatunnel.engine.server.rest.RestConstant;
import org.apache.seatunnel.engine.server.rest.service.BaseService;
import org.apache.seatunnel.engine.server.utils.PeekBlockingQueue;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import com.hazelcast.cluster.Address;
import com.hazelcast.instance.impl.HazelcastInstanceImpl;
import com.hazelcast.logging.ILogger;
import com.hazelcast.map.IMap;
import com.hazelcast.spi.impl.NodeEngine;
import com.hazelcast.spi.impl.NodeEngineImpl;
import com.hazelcast.spi.impl.operationservice.Operation;

import java.net.UnknownHostException;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.FutureTask;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class CoordinatorServiceOrphanAndSavePointTest {

    @SuppressWarnings("unchecked")
    @Test
    public void testCollectValidSlotSnapshotPrefersOwnedSlotOverSupersededPreApplySlot()
            throws Exception {
        CoordinatorService coordinatorService = newMockCoordinatorService();
        try {
            Address workerA = new Address("10.0.0.1", 5801);
            Address workerB = new Address("10.0.0.2", 5801);
            PipelineLocation pipeline1 = new PipelineLocation(100L, 1);
            TaskGroupLocation tg1 = new TaskGroupLocation(100L, 1, 1L);
            TaskGroupLocation tg2 = new TaskGroupLocation(100L, 1, 2L);

            SlotProfile currentOwned = assignedSlot(workerA, 1, 100L, "seq-current");
            SlotProfile stalePreApply = assignedSlot(workerB, 2, 100L, "seq-stale");
            SlotProfile newlyPreApplied = assignedSlot(workerA, 3, 100L, "seq-preapply");

            IMap<PipelineLocation, Map<TaskGroupLocation, SlotProfile>> ownedMap = mock(IMap.class);
            Map<TaskGroupLocation, SlotProfile> pipelineSlots = new HashMap<>();
            pipelineSlots.put(tg1, currentOwned);
            when(ownedMap.values()).thenReturn(Collections.singletonList(pipelineSlots));
            ReflectionUtils.setField(coordinatorService, "ownedSlotProfilesIMap", ownedMap);

            Map<TaskGroupLocation, CompletableFuture<SlotProfile>> preApplyFutures =
                    new ConcurrentHashMap<>();
            preApplyFutures.put(tg1, CompletableFuture.completedFuture(stalePreApply));
            preApplyFutures.put(tg2, CompletableFuture.completedFuture(newlyPreApplied));

            PhysicalPlan physicalPlan = mock(PhysicalPlan.class);
            when(physicalPlan.getPreApplyResourceFutures()).thenReturn(preApplyFutures);
            JobMaster runningMaster = mock(JobMaster.class);
            when(runningMaster.getPhysicalPlan()).thenReturn(physicalPlan);
            Map<Long, JobMaster> runningJobMasterMap =
                    (Map<Long, JobMaster>)
                            ReflectionUtils.getField(coordinatorService, "runningJobMasterMap")
                                    .get();
            runningJobMasterMap.put(100L, runningMaster);

            // Also verify protected jobs include initializing, schedulingPending, and
            // schedulingJobMasters.
            Map<Long, CoordinatorService.InitializingJobContext> initializingJobs =
                    (Map<Long, CoordinatorService.InitializingJobContext>)
                            ReflectionUtils.getField(coordinatorService, "initializingJobs").get();
            initializingJobs.put(
                    200L, new CoordinatorService.InitializingJobContext(200L, "init-job", 1L));

            Set<Long> schedulingPendingJobIds =
                    (Set<Long>)
                            ReflectionUtils.getField(coordinatorService, "schedulingPendingJobIds")
                                    .get();
            schedulingPendingJobIds.add(300L);

            JobImmutableInformation schedulingInfo = mock(JobImmutableInformation.class);
            when(schedulingInfo.getJobId()).thenReturn(400L);
            JobMaster schedulingMaster = mock(JobMaster.class);
            when(schedulingMaster.getJobImmutableInformation()).thenReturn(schedulingInfo);
            Set<JobMaster> schedulingJobMasters =
                    (Set<JobMaster>)
                            ReflectionUtils.getField(coordinatorService, "schedulingJobMasters")
                                    .get();
            schedulingJobMasters.add(schedulingMaster);

            OrphanSlotReconciler.ValidSlotSnapshot snapshot =
                    coordinatorService.collectValidSlotSnapshot();
            Assertions.assertNotNull(snapshot);
            Assertions.assertTrue(snapshot.getValidSlots().contains(currentOwned));
            Assertions.assertTrue(snapshot.getValidSlots().contains(newlyPreApplied));
            Assertions.assertFalse(snapshot.getValidSlots().contains(stalePreApply));
            Assertions.assertTrue(snapshot.getProtectedJobIds().contains(200L));
            Assertions.assertTrue(snapshot.getProtectedJobIds().contains(300L));
            Assertions.assertTrue(snapshot.getProtectedJobIds().contains(400L));
        } finally {
            coordinatorService.shutdown();
        }
    }

    @SuppressWarnings("unchecked")
    @Test
    public void testSavePointDelegatesPendingInitializingAndCheckpointDisabledJobsToCancel()
            throws Exception {
        CoordinatorService coordinatorService = newMockCoordinatorService();
        try {
            // 1. PENDING job -> delegates to cancelJob, removes from pendingJobQueue
            long pendingJobId = 1001L;
            JobMaster pendingMaster = mock(JobMaster.class);
            when(pendingMaster.getJobId()).thenReturn(pendingJobId);
            PeekBlockingQueue<PendingJobInfo> pendingJobQueue =
                    (PeekBlockingQueue<PendingJobInfo>)
                            ReflectionUtils.getField(coordinatorService, "pendingJobQueue").get();
            pendingJobQueue.put(new PendingJobInfo(PendingSourceState.SUBMIT, pendingMaster));

            coordinatorService.savePoint(pendingJobId).join();
            Assertions.assertFalse(pendingJobQueue.contains(pendingJobId));
            verify(pendingMaster, times(1)).cancelJob();
            verify(pendingMaster, never()).savePoint();

            // 2. INITIALIZING job -> delegates to cancelJob and cancels initializing context
            long initJobId = 1002L;
            Map<Long, CoordinatorService.InitializingJobContext> initializingJobs =
                    (Map<Long, CoordinatorService.InitializingJobContext>)
                            ReflectionUtils.getField(coordinatorService, "initializingJobs").get();
            CoordinatorService.InitializingJobContext initCtx =
                    new CoordinatorService.InitializingJobContext(initJobId, "init-job", 1L);
            FutureTask<Void> initFuture = new FutureTask<>(() -> null);
            ReflectionUtils.setField(initCtx, "future", initFuture);
            initializingJobs.put(initJobId, initCtx);

            coordinatorService.savePoint(initJobId).join();
            Assertions.assertTrue(initCtx.isCancelled());
            Assertions.assertTrue(initFuture.isCancelled());

            // 3. Running BATCH job (checkpoint disabled) -> delegates to cancelJob instead of
            // hanging in DOING_SAVEPOINT
            long batchJobId = 1003L;
            JobMaster batchMaster = mock(JobMaster.class);
            when(batchMaster.isCheckpointDisabled()).thenReturn(true);
            Map<Long, JobMaster> runningJobMasterMap =
                    (Map<Long, JobMaster>)
                            ReflectionUtils.getField(coordinatorService, "runningJobMasterMap")
                                    .get();
            runningJobMasterMap.put(batchJobId, batchMaster);

            coordinatorService.savePoint(batchJobId).join();
            verify(batchMaster, times(1)).cancelJob();
            verify(batchMaster, never()).savePoint();

            // 4. Non-existent job -> still fails with SavePointFailedException
            CompletionException ex =
                    Assertions.assertThrows(
                            CompletionException.class,
                            () -> coordinatorService.savePoint(9999L).join());
            Assertions.assertInstanceOf(SavePointFailedException.class, ex.getCause());
            Assertions.assertEquals(
                    "The job with id '9999' not running, save point failed",
                    ex.getCause().getMessage());
        } finally {
            coordinatorService.shutdown();
        }
    }

    @Test
    public void testHandleStopJobOnMasterPropagatesImmediateSavePointFailureWithoutBlockingAsync() {
        NodeEngineImpl nodeEngine = mock(NodeEngineImpl.class);
        SeaTunnelServer server = mock(SeaTunnelServer.class);
        CoordinatorService coordinatorService = mock(CoordinatorService.class);
        when(server.isMasterNode()).thenReturn(true);
        when(server.getCoordinatorService()).thenReturn(coordinatorService);

        // Immediate failure (e.g., non-existent job) is propagated instead of silently returning
        // HTTP 200.
        CompletableFuture<Void> failedFuture = new CompletableFuture<>();
        failedFuture.completeExceptionally(
                new SavePointFailedException(
                        "The job with id '42' not running, save point failed"));
        when(coordinatorService.savePoint(42L))
                .thenReturn(new PassiveCompletableFuture<>(failedFuture));

        TestBaseService baseService = new TestBaseService(nodeEngine);
        Map<String, Object> missingJobBody = new HashMap<>();
        missingJobBody.put(RestConstant.JOB_ID, 42L);
        missingJobBody.put(RestConstant.IS_STOP_WITH_SAVE_POINT, true);

        CompletionException ex =
                Assertions.assertThrows(
                        CompletionException.class,
                        () -> baseService.invokeHandleStopJob(missingJobBody, server));
        Assertions.assertInstanceOf(SavePointFailedException.class, ex.getCause());

        // Active in-progress streaming savepoint returns immediately without blocking HTTP callers.
        CompletableFuture<Void> inProgressFuture = new CompletableFuture<>();
        when(coordinatorService.savePoint(99L))
                .thenReturn(new PassiveCompletableFuture<>(inProgressFuture));
        Map<String, Object> runningJobBody = new HashMap<>();
        runningJobBody.put(RestConstant.JOB_ID, 99L);
        runningJobBody.put(RestConstant.IS_STOP_WITH_SAVE_POINT, true);

        Assertions.assertDoesNotThrow(
                () -> baseService.invokeHandleStopJob(runningJobBody, server));
        verify(coordinatorService, times(1)).savePoint(99L);
    }

    @Test
    public void testAbstractResourceManagerTracksInFlightAllocationJobIds()
            throws UnknownHostException {
        NodeEngine nodeEngine = mock(NodeEngine.class);
        EngineConfig engineConfig = new EngineConfig();
        CompletableFuture<Object> pendingRpc = new CompletableFuture<>();

        AbstractResourceManager resourceManager =
                new AbstractResourceManager(nodeEngine, engineConfig) {
                    @SuppressWarnings("unchecked")
                    @Override
                    protected <E> CompletableFuture<E> sendToMember(
                            Operation operation, Address address) {
                        return (CompletableFuture<E>) pendingRpc;
                    }
                };
        try {
            Address workerAddr = new Address("127.0.0.1", 5801);
            WorkerProfile worker = new WorkerProfile(workerAddr);
            worker.setDynamicSlot(false);
            worker.setProfile(new ResourceProfile(CPU.of(4), Memory.of(4096)));
            worker.setUnassignedResource(new ResourceProfile(CPU.of(4), Memory.of(4096)));
            worker.setAssignedSlots(new SlotProfile[0]);
            worker.setUnassignedSlots(
                    new SlotProfile[] {
                        new SlotProfile(
                                workerAddr,
                                0,
                                new ResourceProfile(CPU.of(1), Memory.of(1024)),
                                "init-seq")
                    });
            resourceManager.getRegisterWorker().put(workerAddr, worker);

            CompletableFuture<List<SlotProfile>> applyFuture =
                    resourceManager.applyResources(
                            777L,
                            Collections.singletonList(
                                    new ResourceProfile(CPU.of(1), Memory.of(1024))),
                            Collections.emptyMap());

            Assertions.assertTrue(resourceManager.getInFlightAllocationJobIds().contains(777L));

            pendingRpc.completeExceptionally(new RuntimeException("simulated failure"));
            Assertions.assertThrows(CompletionException.class, applyFuture::join);
            Assertions.assertFalse(resourceManager.getInFlightAllocationJobIds().contains(777L));
        } finally {
            resourceManager.close();
        }
    }

    private static final class TestBaseService extends BaseService {
        private TestBaseService(NodeEngineImpl nodeEngine) {
            super(nodeEngine);
        }

        private void invokeHandleStopJob(Map<String, Object> map, SeaTunnelServer server) {
            handleStopJob(map, server, null);
        }
    }

    @SuppressWarnings("unchecked")
    private CoordinatorService newMockCoordinatorService() {
        SeaTunnelServer server = mock(SeaTunnelServer.class);
        NodeEngineImpl nodeEngine = mock(NodeEngineImpl.class);
        ILogger logger = mock(ILogger.class);
        HazelcastInstanceImpl hazelcastInstance = mock(HazelcastInstanceImpl.class);
        IMap<Object, Object> map = mock(IMap.class);
        when(map.entrySet()).thenReturn(Collections.emptySet());
        when(nodeEngine.getLogger(Mockito.any(Class.class))).thenReturn(logger);
        when(nodeEngine.getHazelcastInstance()).thenReturn(hazelcastInstance);
        when(hazelcastInstance.getMap(Mockito.anyString())).thenReturn(map);
        SeaTunnelEngineContext engineContext = mock(SeaTunnelEngineContext.class);
        when(server.getEngineContext()).thenReturn(engineContext);

        EngineConfig engineConfig = new EngineConfig();
        CoordinatorService coordinatorService =
                new CoordinatorService(nodeEngine, server, engineContext, engineConfig);
        stopScheduler(coordinatorService, "masterActiveListener");
        stopScheduler(coordinatorService, "pipelineCleanupScheduler");
        stopScheduler(coordinatorService, "orphanSlotReconcileScheduler");
        return coordinatorService;
    }

    private void stopScheduler(CoordinatorService coordinatorService, String fieldName) {
        ReflectionUtils.getField(coordinatorService, fieldName)
                .map(ScheduledExecutorService.class::cast)
                .ifPresent(
                        scheduler -> {
                            scheduler.shutdownNow();
                            try {
                                scheduler.awaitTermination(5, TimeUnit.SECONDS);
                            } catch (InterruptedException e) {
                                Thread.currentThread().interrupt();
                            }
                        });
    }

    private static SlotProfile assignedSlot(
            Address address, int slotId, long ownerJobId, String sequence) {
        SlotProfile profile =
                new SlotProfile(
                        address, slotId, new ResourceProfile(CPU.of(1), Memory.of(1024)), sequence);
        profile.assign(ownerJobId, sequence);
        return profile;
    }
}
