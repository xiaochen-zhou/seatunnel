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

import org.apache.seatunnel.api.common.metrics.JobMetrics;
import org.apache.seatunnel.api.common.metrics.Measurement;
import org.apache.seatunnel.api.common.metrics.MetricTags;
import org.apache.seatunnel.api.common.metrics.RawJobMetrics;
import org.apache.seatunnel.api.common.metrics.Unit;
import org.apache.seatunnel.engine.core.classloader.ClassLoaderService;
import org.apache.seatunnel.engine.server.common.SeaTunnelEngineContext;
import org.apache.seatunnel.engine.server.execution.ProgressState;
import org.apache.seatunnel.engine.server.execution.Task;
import org.apache.seatunnel.engine.server.execution.TaskGroupContext;
import org.apache.seatunnel.engine.server.execution.TaskGroupDefaultImpl;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.metrics.JobMetricsCollector;
import org.apache.seatunnel.engine.server.metrics.JobMetricsUtil;
import org.apache.seatunnel.engine.server.metrics.SeaTunnelMetricsContext;
import org.apache.seatunnel.engine.server.metrics.ZetaMetricsCollector;
import org.apache.seatunnel.engine.server.task.operation.GetMetricsOperation;
import org.apache.seatunnel.engine.server.task.operation.GetTaskGroupMetricsOperation;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import com.hazelcast.cluster.Address;
import com.hazelcast.cluster.impl.MemberImpl;
import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.instance.impl.Node;
import com.hazelcast.instance.impl.NodeState;
import com.hazelcast.internal.cluster.ClusterService;
import com.hazelcast.internal.metrics.MetricDescriptor;
import com.hazelcast.internal.metrics.MetricsCollectionContext;
import com.hazelcast.internal.metrics.ProbeLevel;
import com.hazelcast.internal.metrics.ProbeUnit;
import com.hazelcast.internal.metrics.impl.MetricsRegistryImpl;
import com.hazelcast.logging.ILogger;
import com.hazelcast.logging.Logger;
import com.hazelcast.logging.LoggingService;
import com.hazelcast.spi.impl.NodeEngineImpl;
import com.hazelcast.spi.impl.operationservice.OperationAccessor;

import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.atomic.AtomicInteger;

class WorkerTargetedMetricsCollectionTest {

    private NodeEngineImpl nodeEngine;
    private MetricsRegistryImpl metricsRegistry;
    private TaskExecutionService taskExecutionService;
    private SeaTunnelServer server;
    private MemberImpl localMember;
    private Address masterAddress;
    private ILogger logger;

    @BeforeEach
    void setUp() throws Exception {
        logger = Logger.getLogger(WorkerTargetedMetricsCollectionTest.class);
        metricsRegistry = Mockito.spy(new MetricsRegistryImpl(logger, ProbeLevel.INFO));

        nodeEngine = Mockito.mock(NodeEngineImpl.class);
        HazelcastInstance hzInstance = Mockito.mock(HazelcastInstance.class);
        LoggingService loggingService = Mockito.mock(LoggingService.class);
        Node node = Mockito.mock(Node.class);
        ClusterService clusterService = Mockito.mock(ClusterService.class);
        localMember = Mockito.mock(MemberImpl.class);
        masterAddress = new Address("127.0.0.1", 5801);

        Mockito.when(hzInstance.getName()).thenReturn("worker-targeted-metrics-test");
        Mockito.when(nodeEngine.getHazelcastInstance()).thenReturn(hzInstance);
        Mockito.when(nodeEngine.getLoggingService()).thenReturn(loggingService);
        Mockito.when(loggingService.getLogger(Mockito.any(Class.class))).thenReturn(logger);
        Mockito.when(nodeEngine.getLogger(Mockito.any(Class.class))).thenReturn(logger);
        Mockito.when(nodeEngine.getLogger(Mockito.anyString())).thenReturn(logger);
        Mockito.when(nodeEngine.getMetricsRegistry()).thenReturn(metricsRegistry);
        Mockito.when(nodeEngine.getNode()).thenReturn(node);
        Mockito.when(node.getState()).thenReturn(NodeState.SHUT_DOWN);
        Mockito.when(nodeEngine.getLocalMember()).thenReturn(localMember);
        Mockito.when(nodeEngine.getMasterAddress()).thenReturn(masterAddress);
        Mockito.when(nodeEngine.getClusterService()).thenReturn(clusterService);
        Mockito.when(clusterService.getMember(masterAddress)).thenReturn(localMember);
        Mockito.when(localMember.getUuid()).thenReturn(UUID.randomUUID());
        Mockito.when(localMember.getAddress()).thenReturn(new Address("127.0.0.1", 5802));

        server = Mockito.mock(SeaTunnelServer.class);
        Mockito.when(nodeEngine.getService(SeaTunnelServer.SERVICE_NAME)).thenReturn(server);

        taskExecutionService =
                new TaskExecutionService(
                        Mockito.mock(ClassLoaderService.class),
                        nodeEngine,
                        Mockito.mock(SeaTunnelEngineContext.class),
                        Mockito.mock(EventService.class));
        Mockito.when(server.getTaskExecutionService()).thenReturn(taskExecutionService);
    }

    @AfterEach
    void tearDown() {
        if (taskExecutionService != null) {
            taskExecutionService.shutdown();
        }
        if (metricsRegistry != null) {
            metricsRegistry.shutdown();
        }
    }

    @Test
    void collectMetricsByTaskGroupLocationsSkipsUnrelatedJobsAndDeduplicates() throws Exception {
        TaskGroupLocation loc1 = new TaskGroupLocation(101L, 1, 1);
        TaskGroupLocation loc2 = new TaskGroupLocation(202L, 1, 1);
        CountingMetricsTask task1 = new CountingMetricsTask(11L, "SourceReceivedCount", 42L, 1.5d);
        CountingMetricsTask task2 = new CountingMetricsTask(22L, "SourceReceivedCount", 99L, 9.5d);

        putActiveContext(loc1, 1001L, task1);
        putActiveContext(loc2, 2001L, task2);

        JobMetricsCollector collector = new JobMetricsCollector(localMember, logger);
        taskExecutionService.collectMetrics(Arrays.asList(loc1, loc1), collector);

        Assertions.assertEquals(1, task1.invocations.get());
        Assertions.assertEquals(0, task2.invocations.get());

        JobMetrics metrics =
                JobMetricsUtil.toJobMetrics(Collections.singletonList(collector.getMetrics()));
        List<Measurement> counts = metrics.get("SourceReceivedCount");
        Assertions.assertEquals(1, counts.size());
        Assertions.assertEquals(42L, counts.get(0).value());
        Assertions.assertEquals("101", counts.get(0).tag(MetricTags.JOB_ID));
        Assertions.assertEquals(loc1.toString(), counts.get(0).tag(MetricTags.TASK_GROUP_LOCATION));
        Assertions.assertEquals("11", counts.get(0).tag(MetricTags.TASK_ID));
        Assertions.assertEquals(
                TaskExecutionService.class.getSimpleName(), counts.get(0).tag(MetricTags.SERVICE));
    }

    @Test
    void collectMetricsPrefersActiveOverFinishedAndFallsBackToFinished() throws Exception {
        TaskGroupLocation restoredLoc = new TaskGroupLocation(101L, 1, 1);
        TaskGroupLocation finishedOnlyLoc = new TaskGroupLocation(101L, 1, 2);

        CountingMetricsTask staleFinishedTask =
                new CountingMetricsTask(11L, "SourceReceivedCount", 10L, 1.0d);
        CountingMetricsTask activeTask =
                new CountingMetricsTask(12L, "SourceReceivedCount", 55L, 2.0d);
        CountingMetricsTask finishedOnlyTask =
                new CountingMetricsTask(21L, "SinkWriteCount", 77L, 3.0d);

        putFinishedContext(restoredLoc, 1001L, staleFinishedTask);
        putActiveContext(restoredLoc, 1002L, activeTask);
        putFinishedContext(finishedOnlyLoc, 2001L, finishedOnlyTask);

        JobMetricsCollector collector = new JobMetricsCollector(localMember, logger);
        taskExecutionService.collectMetrics(Arrays.asList(restoredLoc, finishedOnlyLoc), collector);

        Assertions.assertEquals(0, staleFinishedTask.invocations.get());
        Assertions.assertEquals(1, activeTask.invocations.get());
        Assertions.assertEquals(1, finishedOnlyTask.invocations.get());

        JobMetrics metrics =
                JobMetricsUtil.toJobMetrics(Collections.singletonList(collector.getMetrics()));
        Assertions.assertEquals(55L, metrics.get("SourceReceivedCount").get(0).value());
        Assertions.assertEquals(77L, metrics.get("SinkWriteCount").get(0).value());
    }

    @Test
    void collectMetricsByJobIdsFiltersByJobIdAndPrefixAndTracksCleanup() throws Exception {
        TaskGroupLocation job1Loc = new TaskGroupLocation(1001L, 1, 1);
        TaskGroupLocation job2Loc = new TaskGroupLocation(1002L, 1, 1);
        TaskGroupLocation job3Loc = new TaskGroupLocation(1003L, 1, 1);

        CountingMetricsTask task1 =
                new CountingMetricsTask(
                        1L, "intermediate_queue_size", 12L, 0.5d, "SourceReceivedCount", 100L);
        CountingMetricsTask task2 =
                new CountingMetricsTask(
                        2L, "intermediate_queue_size", 24L, 1.5d, "SourceReceivedCount", 200L);
        CountingMetricsTask task3 =
                new CountingMetricsTask(
                        3L, "intermediate_queue_size", 36L, 2.5d, "SourceReceivedCount", 300L);

        putActiveContext(job1Loc, 1L, task1);
        putFinishedContext(job2Loc, 2L, task2);
        putActiveContext(job3Loc, 3L, task3);

        // Request fewer jobIds than local jobs (jobIds.size() <= localJobs.size()) with prefix
        // filter.
        ZetaMetricsCollector prefixCollector =
                new ZetaMetricsCollector(d -> true, localMember, logger);
        taskExecutionService.collectMetricsByJobIds(
                Collections.singleton(1001L),
                new String[] {"intermediate_queue_"},
                prefixCollector);

        Assertions.assertEquals(1, task1.invocations.get());
        Assertions.assertEquals(0, task2.invocations.get());
        Assertions.assertEquals(0, task3.invocations.get());

        Map<Long, JobMetrics> byJob =
                JobMetricsUtil.toJobMetricsMap(
                        Collections.singletonList(prefixCollector.getMetrics()));
        Assertions.assertEquals(Collections.singleton(1001L), byJob.keySet());
        Assertions.assertEquals(
                12L, byJob.get(1001L).get("intermediate_queue_size").get(0).value());
        Assertions.assertTrue(byJob.get(1001L).get("SourceReceivedCount").isEmpty());

        // Request more jobIds than local jobs (jobIds.size() > localJobs.size()).
        ZetaMetricsCollector wideCollector =
                new ZetaMetricsCollector(d -> true, localMember, logger);
        Set<Long> wideJobIds = new HashSet<>(Arrays.asList(1002L, 9001L, 9002L, 9003L, 9004L));
        taskExecutionService.collectMetricsByJobIds(wideJobIds, null, wideCollector);

        Assertions.assertEquals(1, task1.invocations.get());
        Assertions.assertEquals(1, task2.invocations.get());
        Assertions.assertEquals(0, task3.invocations.get());

        Map<Long, JobMetrics> wideMetrics =
                JobMetricsUtil.toJobMetricsMap(
                        Collections.singletonList(wideCollector.getMetrics()));
        Assertions.assertEquals(Collections.singleton(1002L), wideMetrics.keySet());
        Assertions.assertEquals(
                200L, wideMetrics.get(1002L).get("SourceReceivedCount").get(0).value());

        // Cleaning finished job2 removes it from secondary index.
        taskExecutionService.notifyCleanTaskGroupContext(job2Loc);
        ConcurrentMap<Long, Set<TaskGroupLocation>> index =
                getField(taskExecutionService, "jobTaskGroupLocations");
        Assertions.assertFalse(index.containsKey(1002L));

        // Cleaning a stale finished context when an active context exists at the same location must
        // keep index.
        putFinishedContext(job1Loc, 99L, task1);
        taskExecutionService.notifyCleanTaskGroupContext(job1Loc);
        Assertions.assertTrue(index.containsKey(1001L));
        Assertions.assertTrue(index.get(1001L).contains(job1Loc));
    }

    @Test
    void operationsCollectDirectlyWithoutCallingMetricsRegistryCollect() throws Exception {
        TaskGroupLocation loc1 = new TaskGroupLocation(501L, 1, 1);
        TaskGroupLocation loc2 = new TaskGroupLocation(502L, 1, 1);
        CountingMetricsTask task1 = new CountingMetricsTask(1L, "SourceReceivedCount", 88L, 4.0d);
        CountingMetricsTask task2 = new CountingMetricsTask(2L, "SourceReceivedCount", 99L, 5.0d);
        putActiveContext(loc1, 1L, task1);
        putActiveContext(loc2, 2L, task2);

        GetTaskGroupMetricsOperation tgOp =
                new GetTaskGroupMetricsOperation(Collections.singletonList(loc1));
        tgOp.setNodeEngine(nodeEngine);
        tgOp.setService(server);
        OperationAccessor.setCallerAddress(tgOp, masterAddress);
        tgOp.run();

        RawJobMetrics tgRaw = (RawJobMetrics) tgOp.getResponse();
        JobMetrics tgMetrics = JobMetricsUtil.toJobMetrics(Collections.singletonList(tgRaw));
        Assertions.assertEquals(88L, tgMetrics.get("SourceReceivedCount").get(0).value());
        Assertions.assertEquals(1, task1.invocations.get());
        Assertions.assertEquals(0, task2.invocations.get());

        GetMetricsOperation allOp = new GetMetricsOperation(Collections.singleton(502L));
        allOp.setNodeEngine(nodeEngine);
        allOp.setService(server);
        OperationAccessor.setCallerAddress(allOp, masterAddress);
        allOp.run();

        RawJobMetrics allRaw = (RawJobMetrics) allOp.getResponse();
        Map<Long, JobMetrics> allMetrics =
                JobMetricsUtil.toJobMetricsMap(Collections.singletonList(allRaw));
        Assertions.assertEquals(Collections.singleton(502L), allMetrics.keySet());
        Assertions.assertEquals(
                99L, allMetrics.get(502L).get("SourceReceivedCount").get(0).value());
        Assertions.assertEquals(1, task1.invocations.get());
        Assertions.assertEquals(1, task2.invocations.get());

        // Critical invariant: global MetricsRegistry.collect must never be invoked.
        Mockito.verify(metricsRegistry, Mockito.never()).collect(Mockito.any());
    }

    @Test
    void operationsOnMasterOnlyNodeReturnEmptyMetricsWithoutFailure() {
        SeaTunnelServer masterOnlyServer = Mockito.mock(SeaTunnelServer.class);
        Mockito.when(masterOnlyServer.getTaskExecutionService()).thenReturn(null);

        GetTaskGroupMetricsOperation tgOp =
                new GetTaskGroupMetricsOperation(
                        Collections.singletonList(new TaskGroupLocation(1L, 1, 1)));
        tgOp.setNodeEngine(nodeEngine);
        tgOp.setService(masterOnlyServer);
        OperationAccessor.setCallerAddress(tgOp, masterAddress);
        tgOp.run();

        Assertions.assertTrue(
                JobMetricsUtil.toJobMetrics(
                                Collections.singletonList((RawJobMetrics) tgOp.getResponse()))
                        .metrics()
                        .isEmpty());

        GetMetricsOperation allOp = new GetMetricsOperation(Collections.singleton(1L));
        allOp.setNodeEngine(nodeEngine);
        allOp.setService(masterOnlyServer);
        OperationAccessor.setCallerAddress(allOp, masterAddress);
        allOp.run();

        Assertions.assertTrue(
                JobMetricsUtil.toJobMetricsMap(
                                Collections.singletonList((RawJobMetrics) allOp.getResponse()))
                        .isEmpty());
        Mockito.verify(metricsRegistry, Mockito.never()).collect(Mockito.any());
    }

    @Test
    void collectMetricsIsolatesFailingTaskAndJobMetricsCollectorSetFilteringWorks()
            throws Exception {
        TaskGroupLocation loc = new TaskGroupLocation(701L, 1, 1);
        Task failingTask =
                new Task() {
                    @Override
                    public Long getTaskID() {
                        return 1L;
                    }

                    @Override
                    public ProgressState call() {
                        return ProgressState.DONE;
                    }

                    @Override
                    public void provideDynamicMetrics(
                            MetricDescriptor tagger, MetricsCollectionContext context) {
                        throw new IllegalStateException("broken metric provider");
                    }
                };
        CountingMetricsTask healthyTask = new CountingMetricsTask(2L, "SinkWriteCount", 123L, 2.5d);

        putActiveContext(loc, 1L, failingTask, healthyTask);

        JobMetricsCollector setFilteredCollector =
                new JobMetricsCollector(Collections.singletonList(loc), localMember, logger);
        taskExecutionService.collectMetrics(Collections.singletonList(loc), setFilteredCollector);

        // Unrelated metric fed directly into Set-filtered JobMetricsCollector must be dropped.
        MetricDescriptor unrelated =
                metricsRegistry
                        .newMetricDescriptor()
                        .withTag(
                                MetricTags.TASK_GROUP_LOCATION,
                                new TaskGroupLocation(999L, 1, 1).toString())
                        .withMetric("UnrelatedMetric")
                        .withUnit(ProbeUnit.COUNT);
        setFilteredCollector.collectLong(unrelated, 999L);

        JobMetrics metrics =
                JobMetricsUtil.toJobMetrics(
                        Collections.singletonList(setFilteredCollector.getMetrics()));
        Assertions.assertEquals(123L, metrics.get("SinkWriteCount").get(0).value());
        Assertions.assertTrue(metrics.get("UnrelatedMetric").isEmpty());
    }

    private void putActiveContext(TaskGroupLocation location, long executionId, Task... tasks)
            throws Exception {
        ConcurrentMap<TaskGroupLocation, TaskGroupContext> executionContexts =
                getField(taskExecutionService, "executionContexts");
        executionContexts.put(location, createContext(location, executionId, tasks));
        invokeRegister(location);
    }

    private void putFinishedContext(TaskGroupLocation location, long executionId, Task... tasks)
            throws Exception {
        ConcurrentMap<TaskGroupLocation, TaskGroupContext> finishedExecutionContexts =
                getField(taskExecutionService, "finishedExecutionContexts");
        finishedExecutionContexts.put(location, createContext(location, executionId, tasks));
        invokeRegister(location);
    }

    private TaskGroupContext createContext(
            TaskGroupLocation location, long executionId, Task... tasks) {
        TaskGroupDefaultImpl taskGroup =
                new TaskGroupDefaultImpl(location, "test-group", Arrays.asList(tasks));
        return new TaskGroupContext(
                executionId, taskGroup, new ConcurrentHashMap<>(), new ConcurrentHashMap<>());
    }

    private void invokeRegister(TaskGroupLocation location) throws Exception {
        Method method =
                TaskExecutionService.class.getDeclaredMethod(
                        "registerJobTaskGroupLocation", TaskGroupLocation.class);
        method.setAccessible(true);
        method.invoke(taskExecutionService, location);
    }

    @SuppressWarnings("unchecked")
    private <T> T getField(Object target, String fieldName) throws Exception {
        Field field = target.getClass().getDeclaredField(fieldName);
        field.setAccessible(true);
        return (T) field.get(target);
    }

    private static final class CountingMetricsTask implements Task {

        private final long taskId;
        private final SeaTunnelMetricsContext metricsContext = new SeaTunnelMetricsContext();
        private final AtomicInteger invocations = new AtomicInteger();

        private CountingMetricsTask(
                long taskId, String counterName, long counterValue, double rateValue) {
            this.taskId = taskId;
            metricsContext.counter(counterName).inc(counterValue);
            metricsContext.meter(counterName + "QPS").markEvent((long) Math.max(1, rateValue));
        }

        private CountingMetricsTask(
                long taskId,
                String counterName1,
                long counterValue1,
                double rateValue,
                String counterName2,
                long counterValue2) {
            this(taskId, counterName1, counterValue1, rateValue);
            metricsContext.counter(counterName2).inc(counterValue2);
            metricsContext.meter(counterName2 + "Rate").markEvent(1);
            // Ensure unit conversion path is exercised cleanly.
            Assertions.assertEquals(Unit.COUNT, metricsContext.counter(counterName1).unit());
        }

        @Override
        public Long getTaskID() {
            return taskId;
        }

        @Override
        public ProgressState call() {
            return ProgressState.DONE;
        }

        @Override
        public void provideDynamicMetrics(
                MetricDescriptor tagger, MetricsCollectionContext context) {
            invocations.incrementAndGet();
            metricsContext.provideDynamicMetrics(
                    tagger.copy().withTag(MetricTags.TASK_NAME, this.getClass().getSimpleName()),
                    context);
        }
    }
}
