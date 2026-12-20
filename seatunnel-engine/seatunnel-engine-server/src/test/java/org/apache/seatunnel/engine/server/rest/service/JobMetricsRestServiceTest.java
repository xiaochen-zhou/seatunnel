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

package org.apache.seatunnel.engine.server.rest.service;

import org.apache.seatunnel.api.common.metrics.JobMetrics;
import org.apache.seatunnel.api.common.metrics.Measurement;
import org.apache.seatunnel.api.common.metrics.MetricTags;
import org.apache.seatunnel.common.constants.PluginType;
import org.apache.seatunnel.engine.common.exception.JobNotFoundException;
import org.apache.seatunnel.engine.common.exception.SeaTunnelEngineException;
import org.apache.seatunnel.engine.core.job.JobDAGInfo;
import org.apache.seatunnel.engine.core.job.VertexInfo;
import org.apache.seatunnel.engine.server.CoordinatorService;
import org.apache.seatunnel.engine.server.NodeExtension;
import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.server.rest.servlet.JobMetricsServlet;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import com.hazelcast.instance.impl.Node;
import com.hazelcast.internal.json.Json;
import com.hazelcast.internal.json.JsonArray;
import com.hazelcast.internal.json.JsonObject;
import com.hazelcast.spi.exception.TargetDisconnectedException;
import com.hazelcast.spi.impl.NodeEngineImpl;
import com.hazelcast.spi.impl.operationservice.Operation;
import com.hazelcast.spi.impl.operationservice.impl.InvocationFuture;

import javax.servlet.http.HttpServletRequest;
import javax.servlet.http.HttpServletResponse;

import java.io.PrintWriter;
import java.io.StringWriter;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class JobMetricsRestServiceTest {

    private static Map<String, String> tags(String... kv) {
        Map<String, String> map = new HashMap<>();
        for (int i = 0; i < kv.length; i += 2) {
            map.put(kv[i], kv[i + 1]);
        }
        return map;
    }

    private static Measurement scopedMeasurement(
            String metricName,
            Object value,
            String taskId,
            String role,
            String connectorName,
            String subtask) {
        return Measurement.of(
                metricName,
                value,
                1000L,
                tags(
                        MetricTags.PIPELINE_ID,
                        "1",
                        MetricTags.TASK_ID,
                        taskId,
                        MetricTags.CONNECTOR_ROLE,
                        role,
                        MetricTags.CONNECTOR_NAME,
                        connectorName,
                        MetricTags.SUBTASK_INDEX,
                        subtask));
    }

    private static JobMetrics sampleJobMetrics() {
        String paimonSource = "pipeline-1 [Source[0]-Paimon]";
        String paimonSink = "pipeline-1 [Sink[0]-Paimon]";
        String consoleSink = "pipeline-1 [Sink[1]-Console]";
        Map<String, List<Measurement>> map = new HashMap<>();
        map.put(
                "paimon.scan.lastScanDuration#db.src",
                Collections.singletonList(
                        scopedMeasurement(
                                "paimon.scan.lastScanDuration#db.src",
                                42L,
                                "1000000000000",
                                "source",
                                paimonSource,
                                "enumerator")));
        map.put(
                "SourceReceivedCount",
                Collections.singletonList(
                        scopedMeasurement(
                                "SourceReceivedCount",
                                10000L,
                                "1000100000000",
                                "source",
                                paimonSource,
                                "0")));
        map.put(
                "paimon.compaction.maxLevel0FileCount#db.dst",
                Arrays.asList(
                        scopedMeasurement(
                                "paimon.compaction.maxLevel0FileCount#db.dst",
                                8L,
                                "1000100000000",
                                "sink",
                                paimonSink,
                                "0"),
                        scopedMeasurement(
                                "paimon.compaction.maxLevel0FileCount#db.dst",
                                3L,
                                "1000100000001",
                                "sink",
                                paimonSink,
                                "1")));
        map.put(
                "paimon.compaction.compactionThreadBusy#db.dst",
                Collections.singletonList(
                        scopedMeasurement(
                                "paimon.compaction.compactionThreadBusy#db.dst",
                                0.35d,
                                "1000100000000",
                                "sink",
                                paimonSink,
                                "0")));
        map.put(
                "paimon.commit.lastCommitDuration#db.dst",
                Collections.singletonList(
                        scopedMeasurement(
                                "paimon.commit.lastCommitDuration#db.dst",
                                310L,
                                "1000200000000",
                                "sink",
                                paimonSink,
                                "committer")));
        // Two distinct sinks in the same pipeline must remain strictly separated (11 vs 22)
        map.put(
                "SinkWriteCount",
                Arrays.asList(
                        scopedMeasurement(
                                "SinkWriteCount", 11L, "1000100000000", "sink", paimonSink, "0"),
                        scopedMeasurement(
                                "SinkWriteCount", 22L, "1000300000000", "sink", consoleSink, "0")));
        // Non-connector internal metric must not leak into sources/sinks
        map.put(
                "IntermediateQueueSize",
                Collections.singletonList(
                        Measurement.of(
                                "IntermediateQueueSize",
                                12L,
                                1000L,
                                tags(MetricTags.PIPELINE_ID, "1"))));
        return JobMetrics.of(map);
    }

    private static JobDAGInfo sampleDagInfo() {
        JobDAGInfo dagInfo = new JobDAGInfo();
        Map<Long, VertexInfo> vertices = new HashMap<>();
        vertices.put(
                1L,
                new VertexInfo(
                        1L,
                        PluginType.SOURCE,
                        "pipeline-1 [Source[0]-Paimon]",
                        Collections.emptyList()));
        vertices.put(
                2L,
                new VertexInfo(
                        2L,
                        PluginType.SINK,
                        "pipeline-1 [Sink[0]-Paimon]",
                        Collections.emptyList()));
        vertices.put(
                3L,
                new VertexInfo(
                        3L,
                        PluginType.SINK,
                        "pipeline-1 [Sink[1]-Console]",
                        Collections.emptyList()));
        dagInfo.setVertexInfoMap(vertices);
        return dagInfo;
    }

    private static NodeEngineImpl mockMasterNodeEngine(CoordinatorService coordinatorService) {
        return mockNodeEngine(true, coordinatorService);
    }

    private static NodeEngineImpl mockNonMasterNodeEngine() {
        return mockNodeEngine(false, null);
    }

    private static NodeEngineImpl mockNodeEngine(
            boolean isMaster, CoordinatorService coordinatorService) {
        NodeEngineImpl nodeEngine = mock(NodeEngineImpl.class);
        Node node = mock(Node.class);
        NodeExtension nodeExtension = mock(NodeExtension.class);
        SeaTunnelServer server = mock(SeaTunnelServer.class);

        when(nodeEngine.getNode()).thenReturn(node);
        when(node.getNodeExtension()).thenReturn(nodeExtension);
        when(nodeExtension.getSeaTunnelServer()).thenReturn(server);
        when(server.isMasterNode()).thenReturn(isMaster);
        if (coordinatorService != null) {
            when(server.getCoordinatorService()).thenReturn(coordinatorService);
        }
        return nodeEngine;
    }

    @Test
    public void testGroupsSourceAndMultipleSinksBySubtaskAndSupportsFilters() {
        CoordinatorService coordinatorService = mock(CoordinatorService.class);
        when(coordinatorService.getJobInfo(12345L)).thenReturn(sampleDagInfo());
        when(coordinatorService.getJobMetrics(12345L)).thenReturn(sampleJobMetrics());
        JobMetricsRestService service =
                new JobMetricsRestService(mockMasterNodeEngine(coordinatorService));

        JsonObject response = service.getJobMetrics(12345L, null, null);
        Assertions.assertEquals("12345", response.getString("jobId", null));

        JsonArray sources = response.get("sources").asArray();
        Assertions.assertEquals(1, sources.size());
        JsonObject source = sources.get(0).asObject();
        Assertions.assertEquals("pipeline-1 [Source[0]-Paimon]", source.getString("name", null));
        JsonArray sourceSubtasks = source.get("subtasks").asArray();
        Assertions.assertEquals(2, sourceSubtasks.size());
        Assertions.assertEquals(
                "enumerator", sourceSubtasks.get(0).asObject().getString("subtask", null));
        Assertions.assertEquals(
                42L,
                sourceSubtasks
                        .get(0)
                        .asObject()
                        .get("metrics")
                        .asObject()
                        .getLong("paimon.scan.lastScanDuration#db.src", -1L));
        Assertions.assertEquals("0", sourceSubtasks.get(1).asObject().getString("subtask", null));
        Assertions.assertEquals(
                10000L,
                sourceSubtasks
                        .get(1)
                        .asObject()
                        .get("metrics")
                        .asObject()
                        .getLong("SourceReceivedCount", -1L));

        JsonArray sinks = response.get("sinks").asArray();
        Assertions.assertEquals(2, sinks.size());
        JsonObject paimonSink = sinks.get(0).asObject();
        Assertions.assertEquals("pipeline-1 [Sink[0]-Paimon]", paimonSink.getString("name", null));
        JsonArray paimonSubtasks = paimonSink.get("subtasks").asArray();
        Assertions.assertEquals(3, paimonSubtasks.size());
        Assertions.assertEquals("0", paimonSubtasks.get(0).asObject().getString("subtask", null));
        JsonObject sub0Metrics = paimonSubtasks.get(0).asObject().get("metrics").asObject();
        Assertions.assertEquals(11L, sub0Metrics.getLong("SinkWriteCount", -1L));
        Assertions.assertEquals(
                8L, sub0Metrics.getLong("paimon.compaction.maxLevel0FileCount#db.dst", -1L));
        Assertions.assertEquals(
                0.35d,
                sub0Metrics.getDouble("paimon.compaction.compactionThreadBusy#db.dst", -1d),
                1e-9);
        Assertions.assertEquals("1", paimonSubtasks.get(1).asObject().getString("subtask", null));
        Assertions.assertEquals(
                "committer", paimonSubtasks.get(2).asObject().getString("subtask", null));
        Assertions.assertEquals(
                310L,
                paimonSubtasks
                        .get(2)
                        .asObject()
                        .get("metrics")
                        .asObject()
                        .getLong("paimon.commit.lastCommitDuration#db.dst", -1L));

        JsonObject consoleSink = sinks.get(1).asObject();
        Assertions.assertEquals(
                "pipeline-1 [Sink[1]-Console]", consoleSink.getString("name", null));
        Assertions.assertEquals(
                22L,
                consoleSink
                        .get("subtasks")
                        .asArray()
                        .get(0)
                        .asObject()
                        .get("metrics")
                        .asObject()
                        .getLong("SinkWriteCount", -1L));

        // Filter by role=sink and prefix=paimon.compaction.
        JsonObject filtered = service.getJobMetrics(12345L, "sink", "paimon.compaction.");
        Assertions.assertNull(filtered.get("sources"));
        Assertions.assertEquals(1, filtered.get("sinks").asArray().size());
        JsonArray filteredSinkSubtasks =
                filtered.get("sinks").asArray().get(0).asObject().get("subtasks").asArray();
        Assertions.assertEquals(2, filteredSinkSubtasks.size());
        Assertions.assertNull(
                filteredSinkSubtasks
                        .get(0)
                        .asObject()
                        .get("metrics")
                        .asObject()
                        .get("SinkWriteCount"));

        Assertions.assertThrows(
                IllegalArgumentException.class,
                () -> service.getJobMetrics(12345L, "invalid", null));
    }

    @Test
    public void testLegacyUntaggedMultiSinkMetricsDoNotOverwriteEachOther() {
        Map<String, List<Measurement>> map = new HashMap<>();
        map.put(
                "paimon.compaction.maxLevel0FileCount#db.dst",
                Collections.singletonList(
                        Measurement.of(
                                "paimon.compaction.maxLevel0FileCount#db.dst",
                                4L,
                                1000L,
                                tags(
                                        MetricTags.PIPELINE_ID,
                                        "1",
                                        MetricTags.TASK_ID,
                                        "1000100000000",
                                        MetricTags.CONNECTOR_ROLE,
                                        "sink",
                                        MetricTags.CONNECTOR_NAME,
                                        "pipeline-1 [Sink[0]-Paimon]",
                                        MetricTags.SUBTASK_INDEX,
                                        "0"))));
        // Legacy untagged measurements on two different sink tasks
        map.put(
                "SinkWriteCount",
                Arrays.asList(
                        Measurement.of(
                                "SinkWriteCount",
                                11L,
                                1000L,
                                tags(
                                        MetricTags.PIPELINE_ID,
                                        "1",
                                        MetricTags.TASK_ID,
                                        "1000100000000")),
                        Measurement.of(
                                "SinkWriteCount",
                                22L,
                                1000L,
                                tags(
                                        MetricTags.PIPELINE_ID,
                                        "1",
                                        MetricTags.TASK_ID,
                                        "1000300000000"))));

        JobMetricsRestService service =
                new JobMetricsRestService(mockMasterNodeEngine(mock(CoordinatorService.class)));
        JsonObject response =
                service.buildResponseFromJson(
                        123L, JobMetrics.of(map).toJsonString(), sampleDagInfo(), "sink", null);
        JsonArray sinks = response.get("sinks").asArray();
        Assertions.assertEquals(2, sinks.size());
        Assertions.assertEquals(
                11L,
                sinks.get(0)
                        .asObject()
                        .get("subtasks")
                        .asArray()
                        .get(0)
                        .asObject()
                        .get("metrics")
                        .asObject()
                        .getLong("SinkWriteCount", -1L));
        Assertions.assertEquals(
                22L,
                sinks.get(1)
                        .asObject()
                        .get("subtasks")
                        .asArray()
                        .get(0)
                        .asObject()
                        .get("metrics")
                        .asObject()
                        .getLong("SinkWriteCount", -1L));
    }

    @Test
    public void testServletDispatchesJobIdFiltersAndStatusCodes() throws Exception {
        CoordinatorService coordinatorService = mock(CoordinatorService.class);
        when(coordinatorService.getJobMetrics(99L)).thenReturn(sampleJobMetrics());
        when(coordinatorService.getJobInfo(99L)).thenReturn(sampleDagInfo());
        when(coordinatorService.getJobInfo(404L))
                .thenThrow(new JobNotFoundException("Job 404 not found"));

        NodeEngineImpl nodeEngine = mockMasterNodeEngine(coordinatorService);
        JobMetricsServlet servlet = new JobMetricsServlet(nodeEngine);

        // 200 OK with filters
        HttpServletRequest req = mock(HttpServletRequest.class);
        HttpServletResponse resp = mock(HttpServletResponse.class);
        when(req.getMethod()).thenReturn("GET");
        when(req.getPathInfo()).thenReturn("/99");
        when(req.getParameter("role")).thenReturn("sink");
        when(req.getParameter("prefix")).thenReturn("paimon.commit.");

        StringWriter writer = new StringWriter();
        when(resp.getWriter()).thenReturn(new PrintWriter(writer));
        servlet.service(req, resp);

        JsonObject body = Json.parse(writer.toString()).asObject();
        Assertions.assertEquals("99", body.getString("jobId", null));
        Assertions.assertNull(body.get("sources"));
        Assertions.assertEquals(1, body.get("sinks").asArray().size());

        // 404 Not Found when jobId does not exist
        HttpServletRequest notFoundReq = mock(HttpServletRequest.class);
        HttpServletResponse notFoundResp = mock(HttpServletResponse.class);
        when(notFoundReq.getMethod()).thenReturn("GET");
        when(notFoundReq.getPathInfo()).thenReturn("/404");
        StringWriter notFoundWriter = new StringWriter();
        when(notFoundResp.getWriter()).thenReturn(new PrintWriter(notFoundWriter));
        servlet.service(notFoundReq, notFoundResp);

        verify(notFoundResp).setStatus(HttpServletResponse.SC_NOT_FOUND);
        Assertions.assertEquals(
                "fail", Json.parse(notFoundWriter.toString()).asObject().getString("status", null));

        // 400 Bad Request on invalid path/jobId formats
        for (String badPath : Arrays.asList(null, "/", "/0", "/-5", "/abc", "/99/extra")) {
            HttpServletRequest badReq = mock(HttpServletRequest.class);
            when(badReq.getMethod()).thenReturn("GET");
            when(badReq.getPathInfo()).thenReturn(badPath);
            Assertions.assertThrows(
                    IllegalArgumentException.class,
                    () -> servlet.service(badReq, mock(HttpServletResponse.class)),
                    "Expected IllegalArgumentException for pathInfo=" + badPath);
        }
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testNonMasterForwardTimeoutAndTransientFailoverReturn503() throws Exception {
        NodeEngineImpl nonMasterEngine = mockNonMasterNodeEngine();

        // 1. Timeout returns 503 and cancels the in-flight InvocationFuture
        InvocationFuture<Object> hangingFuture = mock(InvocationFuture.class);
        when(hangingFuture.get(anyLong(), any(TimeUnit.class)))
                .thenThrow(new TimeoutException("timed out"));
        JobMetricsRestService timeoutService =
                new JobMetricsRestService(nonMasterEngine, 50L) {
                    @Override
                    protected InvocationFuture<Object> sendToMaster(Operation operation) {
                        return hangingFuture;
                    }
                };
        JobMetricsServlet timeoutServlet = new JobMetricsServlet(nonMasterEngine, timeoutService);
        HttpServletRequest req = mock(HttpServletRequest.class);
        HttpServletResponse resp = mock(HttpServletResponse.class);
        when(req.getMethod()).thenReturn("GET");
        when(req.getPathInfo()).thenReturn("/77");
        StringWriter writer = new StringWriter();
        when(resp.getWriter()).thenReturn(new PrintWriter(writer));
        timeoutServlet.service(req, resp);

        verify(hangingFuture).cancel(false);
        verify(resp).setStatus(HttpServletResponse.SC_SERVICE_UNAVAILABLE);

        // 2. Transient master disconnect returns 503
        InvocationFuture<Object> disconnectedFuture = mock(InvocationFuture.class);
        when(disconnectedFuture.get(anyLong(), any(TimeUnit.class)))
                .thenThrow(
                        new ExecutionException(
                                new TargetDisconnectedException("master left cluster")));
        JobMetricsRestService disconnectService =
                new JobMetricsRestService(nonMasterEngine, 50L) {
                    @Override
                    protected InvocationFuture<Object> sendToMaster(Operation operation) {
                        return disconnectedFuture;
                    }
                };
        JobMetricsServlet disconnectServlet =
                new JobMetricsServlet(nonMasterEngine, disconnectService);
        HttpServletResponse resp2 = mock(HttpServletResponse.class);
        StringWriter writer2 = new StringWriter();
        when(resp2.getWriter()).thenReturn(new PrintWriter(writer2));
        disconnectServlet.service(req, resp2);

        verify(resp2).setStatus(HttpServletResponse.SC_SERVICE_UNAVAILABLE);

        // 3. Forwarded JobNotFoundException (including wrapped inside SeaTunnelEngineException ->
        // ExecutionException as produced by GetJobInfoOperation on non-master nodes) maps to 404
        InvocationFuture<Object> missingFuture = mock(InvocationFuture.class);
        when(missingFuture.get(anyLong(), any(TimeUnit.class)))
                .thenThrow(
                        new ExecutionException(
                                new SeaTunnelEngineException(
                                        new ExecutionException(
                                                new JobNotFoundException("Job 77 not found")))));
        JobMetricsRestService missingService =
                new JobMetricsRestService(nonMasterEngine, 50L) {
                    @Override
                    protected InvocationFuture<Object> sendToMaster(Operation operation) {
                        return missingFuture;
                    }
                };
        JobMetricsServlet missingServlet = new JobMetricsServlet(nonMasterEngine, missingService);
        HttpServletResponse resp3 = mock(HttpServletResponse.class);
        StringWriter writer3 = new StringWriter();
        when(resp3.getWriter()).thenReturn(new PrintWriter(writer3));
        missingServlet.service(req, resp3);

        verify(resp3).setStatus(HttpServletResponse.SC_NOT_FOUND);

        // 4. Null master address returns 503 instead of empty 200
        when(nonMasterEngine.getMasterAddress()).thenReturn(null);
        JobMetricsServlet nullMasterServlet =
                new JobMetricsServlet(
                        nonMasterEngine, new JobMetricsRestService(nonMasterEngine, 50L));
        HttpServletResponse resp4 = mock(HttpServletResponse.class);
        StringWriter writer4 = new StringWriter();
        when(resp4.getWriter()).thenReturn(new PrintWriter(writer4));
        nullMasterServlet.service(req, resp4);

        verify(resp4).setStatus(HttpServletResponse.SC_SERVICE_UNAVAILABLE);
    }
}
