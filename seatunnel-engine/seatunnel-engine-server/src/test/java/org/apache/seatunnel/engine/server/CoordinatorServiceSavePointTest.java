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
import org.apache.seatunnel.engine.server.common.SeaTunnelEngineContext;
import org.apache.seatunnel.engine.server.execution.PendingJobInfo;
import org.apache.seatunnel.engine.server.execution.PendingSourceState;
import org.apache.seatunnel.engine.server.master.JobMaster;
import org.apache.seatunnel.engine.server.rest.RestConstant;
import org.apache.seatunnel.engine.server.rest.service.BaseService;
import org.apache.seatunnel.engine.server.utils.PeekBlockingQueue;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import com.hazelcast.instance.impl.HazelcastInstanceImpl;
import com.hazelcast.logging.ILogger;
import com.hazelcast.map.IMap;
import com.hazelcast.spi.impl.NodeEngineImpl;

import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class CoordinatorServiceSavePointTest {

    @SuppressWarnings("unchecked")
    @Test
    void testSavePointDelegatesCheckpointDisabledJobToCancel() throws Exception {
        CoordinatorService coordinatorService = newMockCoordinatorService();
        try {
            long batchJobId = 1001L;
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
        } finally {
            coordinatorService.shutdown();
        }
    }

    @SuppressWarnings("unchecked")
    @Test
    void testSavePointRejectsQueuedJobAndPreservesQueueEntry() throws Exception {
        CoordinatorService coordinatorService = newMockCoordinatorService();
        try {
            long pendingJobId = 1002L;
            JobMaster pendingMaster = mock(JobMaster.class);
            when(pendingMaster.getJobId()).thenReturn(pendingJobId);
            PeekBlockingQueue<PendingJobInfo> pendingJobQueue =
                    (PeekBlockingQueue<PendingJobInfo>)
                            ReflectionUtils.getField(coordinatorService, "pendingJobQueue").get();
            pendingJobQueue.put(new PendingJobInfo(PendingSourceState.SUBMIT, pendingMaster));

            PassiveCompletableFuture<Void> future = coordinatorService.savePoint(pendingJobId);

            Assertions.assertTrue(future.isCompletedExceptionally());
            CompletionException ex =
                    Assertions.assertThrows(CompletionException.class, future::join);
            Assertions.assertInstanceOf(SavePointFailedException.class, ex.getCause());
            Assertions.assertTrue(pendingJobQueue.contains(pendingJobId));
            verify(pendingMaster, never()).cancelJob();
            verify(pendingMaster, never()).savePoint();
        } finally {
            coordinatorService.shutdown();
        }
    }

    @SuppressWarnings("unchecked")
    @Test
    void testSavePointThrowsSavePointFailedWhenJobDisappearsBeforeAsyncExecution()
            throws Exception {
        CoordinatorService coordinatorService = newMockCoordinatorService();
        try {
            long jobId = 1003L;
            JobMaster runningMaster = mock(JobMaster.class);
            when(runningMaster.isCheckpointDisabled()).thenReturn(false);
            Map<Long, JobMaster> runningJobMasterMap =
                    (Map<Long, JobMaster>)
                            ReflectionUtils.getField(coordinatorService, "runningJobMasterMap")
                                    .get();
            runningJobMasterMap.put(jobId, runningMaster);

            // Delay the async task until the job is removed from runningJobMasterMap to simulate
            // a job completing right after the admission check.
            CountDownLatch releaseTask = new CountDownLatch(1);
            ExecutorService originalExecutor =
                    (ExecutorService)
                            ReflectionUtils.getField(coordinatorService, "executorService").get();
            ExecutorService gatedExecutor = mock(ExecutorService.class);
            doAnswer(
                            invocation -> {
                                Runnable runnable = invocation.getArgument(0);
                                originalExecutor.execute(
                                        () -> {
                                            try {
                                                releaseTask.await(10, TimeUnit.SECONDS);
                                            } catch (InterruptedException e) {
                                                Thread.currentThread().interrupt();
                                            }
                                            runnable.run();
                                        });
                                return null;
                            })
                    .when(gatedExecutor)
                    .execute(any(Runnable.class));
            ReflectionUtils.setField(coordinatorService, "executorService", gatedExecutor);

            PassiveCompletableFuture<Void> future = coordinatorService.savePoint(jobId);
            runningJobMasterMap.remove(jobId);
            releaseTask.countDown();

            CompletionException ex =
                    Assertions.assertThrows(CompletionException.class, future::join);
            Assertions.assertInstanceOf(SavePointFailedException.class, ex.getCause());
            verify(runningMaster, never()).savePoint();
        } finally {
            coordinatorService.shutdown();
        }
    }

    @Test
    void testBaseServiceHandleStopJobPropagatesImmediateSavePointFailureOnMaster() {
        NodeEngineImpl nodeEngine = mock(NodeEngineImpl.class);
        SeaTunnelServer server = mock(SeaTunnelServer.class);
        CoordinatorService coordinatorService = mock(CoordinatorService.class);
        when(server.isMasterNode()).thenReturn(true);
        when(server.getCoordinatorService()).thenReturn(coordinatorService);

        long missingJobId = 9999L;
        CompletableFuture<Void> failedFuture = new CompletableFuture<>();
        failedFuture.completeExceptionally(
                new SavePointFailedException(
                        "The job with id '" + missingJobId + "' not running, save point failed"));
        when(coordinatorService.savePoint(missingJobId))
                .thenReturn(new PassiveCompletableFuture<>(failedFuture));

        Map<String, Object> body = new HashMap<>();
        body.put(RestConstant.JOB_ID, String.valueOf(missingJobId));
        body.put(RestConstant.IS_STOP_WITH_SAVE_POINT, true);

        TestBaseService baseService = new TestBaseService(nodeEngine);
        CompletionException ex =
                Assertions.assertThrows(
                        CompletionException.class,
                        () -> baseService.invokeHandleStopJob(body, server));
        Assertions.assertInstanceOf(SavePointFailedException.class, ex.getCause());
    }

    @Test
    void testBaseServiceHandleStopJobDoesNotBlockOnInFlightSavePointOnMaster() {
        NodeEngineImpl nodeEngine = mock(NodeEngineImpl.class);
        SeaTunnelServer server = mock(SeaTunnelServer.class);
        CoordinatorService coordinatorService = mock(CoordinatorService.class);
        when(server.isMasterNode()).thenReturn(true);
        when(server.getCoordinatorService()).thenReturn(coordinatorService);

        long runningJobId = 8888L;
        CompletableFuture<Void> inFlightFuture = new CompletableFuture<>();
        when(coordinatorService.savePoint(runningJobId))
                .thenReturn(new PassiveCompletableFuture<>(inFlightFuture));

        Map<String, Object> body = new HashMap<>();
        body.put(RestConstant.JOB_ID, String.valueOf(runningJobId));
        body.put(RestConstant.IS_STOP_WITH_SAVE_POINT, true);

        TestBaseService baseService = new TestBaseService(nodeEngine);
        Assertions.assertDoesNotThrow(() -> baseService.invokeHandleStopJob(body, server));
        verify(coordinatorService, times(1)).savePoint(runningJobId);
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
}
