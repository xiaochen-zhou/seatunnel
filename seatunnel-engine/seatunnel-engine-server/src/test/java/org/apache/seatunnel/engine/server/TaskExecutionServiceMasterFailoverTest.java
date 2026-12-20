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

import org.apache.seatunnel.engine.server.execution.ExecutionState;
import org.apache.seatunnel.engine.server.execution.TaskExecutionState;
import org.apache.seatunnel.engine.server.execution.TaskGroupContext;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import com.hazelcast.cluster.Address;
import com.hazelcast.instance.impl.Node;
import com.hazelcast.instance.impl.NodeState;
import com.hazelcast.logging.ILogger;
import com.hazelcast.spi.impl.NodeEngineImpl;
import com.hazelcast.spi.impl.operationservice.InvocationBuilder;
import com.hazelcast.spi.impl.operationservice.Operation;
import com.hazelcast.spi.impl.operationservice.impl.InvocationFuture;
import com.hazelcast.spi.impl.operationservice.impl.OperationServiceImpl;

import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class TaskExecutionServiceMasterFailoverTest {

    private static TaskExecutionService createService(
            NodeEngineImpl nodeEngine, OperationServiceImpl operationService) throws Exception {
        Node node = mock(Node.class);
        ILogger logger = mock(ILogger.class);
        when(node.getState()).thenReturn(NodeState.ACTIVE);
        when(nodeEngine.getNode()).thenReturn(node);
        when(nodeEngine.getOperationService()).thenReturn(operationService);

        TaskExecutionService service =
                Mockito.mock(TaskExecutionService.class, Mockito.CALLS_REAL_METHODS);
        setField(service, "nodeEngine", nodeEngine);
        setField(service, "logger", logger);
        setField(service, "isRunning", true);
        setField(
                service,
                "executionContexts",
                new ConcurrentHashMap<TaskGroupLocation, TaskGroupContext>());
        setField(
                service,
                "finishedExecutionContexts",
                new ConcurrentHashMap<TaskGroupLocation, TaskGroupContext>());
        setField(service, "reportMetricsOperationSuccessCount", new AtomicLong());
        setField(service, "reportMetricsOperationFailureCount", new AtomicLong());
        setField(service, "reportMetricsOperationInterruptedCount", new AtomicLong());
        setField(service, "reportMetricsOperationLastPayloadTaskCount", new AtomicLong());
        setField(service, "reportMetricsOperationLastInvocationLatencyMs", new AtomicLong());
        setField(service, "reportMetricsOperationMaxInvocationLatencyMs", new AtomicLong());
        return service;
    }

    private static void setField(Object target, String name, Object value) throws Exception {
        Field field = TaskExecutionService.class.getDeclaredField(name);
        field.setAccessible(true);
        field.set(target, value);
    }

    @Test
    void testUpdateMetricsSkipsNullMasterAddressAndCatchesInvocationFailure() throws Exception {
        NodeEngineImpl nodeEngine = mock(NodeEngineImpl.class);
        OperationServiceImpl operationService = mock(OperationServiceImpl.class);
        TaskExecutionService service = createService(nodeEngine, operationService);

        Method method = TaskExecutionService.class.getDeclaredMethod("updateMetricsContextInImap");
        method.setAccessible(true);

        // Null master address during failover must not throw and must not invoke RPC
        when(nodeEngine.getMasterAddress()).thenReturn(null);
        Assertions.assertDoesNotThrow(() -> method.invoke(service));
        verify(operationService, never())
                .createInvocationBuilder(anyString(), any(Operation.class), any());

        // Transient invocation builder failure must be caught and recorded instead of escaping
        Address master = new Address("127.0.0.1", 5801);
        when(nodeEngine.getMasterAddress()).thenReturn(master);
        when(operationService.createInvocationBuilder(
                        eq(SeaTunnelServer.SERVICE_NAME), any(Operation.class), eq(master)))
                .thenThrow(new IllegalStateException("master switching"));
        Assertions.assertDoesNotThrow(() -> method.invoke(service));
        Assertions.assertEquals(1L, service.getReportMetricsOperationStats().getFailureCount());
    }

    @Test
    void testNotifyTaskStatusRetriesWhenMasterAddressIsNull() throws Exception {
        NodeEngineImpl nodeEngine = mock(NodeEngineImpl.class);
        OperationServiceImpl operationService = mock(OperationServiceImpl.class);
        InvocationBuilder builder = mock(InvocationBuilder.class);
        @SuppressWarnings("unchecked")
        InvocationFuture<Object> future = mock(InvocationFuture.class);
        Address master = new Address("127.0.0.1", 5801);

        when(nodeEngine.getMasterAddress()).thenReturn(null, master, master);
        when(operationService.createInvocationBuilder(
                        eq(SeaTunnelServer.SERVICE_NAME), any(Operation.class), eq(master)))
                .thenThrow(new IllegalStateException("master switching"))
                .thenReturn(builder);
        when(builder.invoke()).thenReturn(future);
        when(future.get()).thenReturn(null);

        TaskExecutionService service = createService(nodeEngine, operationService);
        TaskGroupLocation location = new TaskGroupLocation(1L, 1, 1);
        TaskExecutionState state = new TaskExecutionState(location, ExecutionState.FINISHED);
        Assertions.assertDoesNotThrow(() -> service.notifyTaskStatusToMaster(location, state));
        verify(operationService, Mockito.times(2))
                .createInvocationBuilder(
                        eq(SeaTunnelServer.SERVICE_NAME), any(Operation.class), eq(master));
    }

    @Test
    void testNotifyTaskStatusExitsWhenInterruptedDuringNullMasterWait() throws Exception {
        NodeEngineImpl nodeEngine = mock(NodeEngineImpl.class);
        OperationServiceImpl operationService = mock(OperationServiceImpl.class);
        when(nodeEngine.getMasterAddress()).thenReturn(null);

        TaskExecutionService service = createService(nodeEngine, operationService);
        TaskGroupLocation location = new TaskGroupLocation(1L, 1, 1);
        TaskExecutionState state = new TaskExecutionState(location, ExecutionState.FINISHED);

        Thread.currentThread().interrupt();
        try {
            service.notifyTaskStatusToMaster(location, state);
            Assertions.assertTrue(Thread.currentThread().isInterrupted());
        } finally {
            Thread.interrupted();
        }
        verify(nodeEngine, Mockito.times(1)).getMasterAddress();
        verify(operationService, never())
                .createInvocationBuilder(anyString(), any(Operation.class), any());
    }
}
