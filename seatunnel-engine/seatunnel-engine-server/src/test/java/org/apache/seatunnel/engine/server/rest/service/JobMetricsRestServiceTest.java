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
import com.hazelcast.spi.impl.NodeEngineImpl;

import javax.servlet.http.HttpServletRequest;
import javax.servlet.http.HttpServletResponse;

import java.io.PrintWriter;
import java.io.StringWriter;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

public class JobMetricsRestServiceTest {

    private static Map<String, String> tags(String... kv) {
        Map<String, String> map = new HashMap<>();
        for (int i = 0; i < kv.length; i += 2) {
            map.put(kv[i], kv[i + 1]);
        }
        return map;
    }

    private static JobMetrics sampleJobMetrics() {
        Map<String, List<Measurement>> map = new HashMap<>();
        // Source enumerator custom Paimon scan metric
        map.put(
                "paimon.scan.lastScanDuration#db.src",
                Collections.singletonList(
                        Measurement.of(
                                "paimon.scan.lastScanDuration#db.src",
                                42L,
                                1000L,
                                tags(
                                        MetricTags.PIPELINE_ID,
                                        "1",
                                        MetricTags.TASK_ID,
                                        "1000000000000",
                                        MetricTags.CONNECTOR_ROLE,
                                        "source",
                                        MetricTags.CONNECTOR_NAME,
                                        "pipeline-1 [Source[0]-Paimon]",
                                        MetricTags.SUBTASK_INDEX,
                                        "enumerator"))));
        // Built-in source metric on subtask 0 (no connectorRole tag)
        map.put(
                "SourceReceivedCount",
                Collections.singletonList(
                        Measurement.of(
                                "SourceReceivedCount",
                                10000L,
                                1000L,
                                tags(
                                        MetricTags.PIPELINE_ID,
                                        "1",
                                        MetricTags.TASK_ID,
                                        "1000100000000"))));
        // Sink writer custom Paimon metrics on subtasks 0 and 1
        map.put(
                "paimon.compaction.maxLevel0FileCount#db.dst",
                Arrays.asList(
                        Measurement.of(
                                "paimon.compaction.maxLevel0FileCount#db.dst",
                                8L,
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
                                        "0")),
                        Measurement.of(
                                "paimon.compaction.maxLevel0FileCount#db.dst",
                                3L,
                                1000L,
                                tags(
                                        MetricTags.PIPELINE_ID,
                                        "1",
                                        MetricTags.TASK_ID,
                                        "1000100000001",
                                        MetricTags.CONNECTOR_ROLE,
                                        "sink",
                                        MetricTags.CONNECTOR_NAME,
                                        "pipeline-1 [Sink[0]-Paimon]",
                                        MetricTags.SUBTASK_INDEX,
                                        "1"))));
        map.put(
                "paimon.compaction.compactionThreadBusy#db.dst",
                Collections.singletonList(
                        Measurement.of(
                                "paimon.compaction.compactionThreadBusy#db.dst",
                                0.35d,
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
        // Sink committer custom Paimon commit metric
        map.put(
                "paimon.commit.lastCommitDuration#db.dst",
                Collections.singletonList(
                        Measurement.of(
                                "paimon.commit.lastCommitDuration#db.dst",
                                310L,
                                1000L,
                                tags(
                                        MetricTags.PIPELINE_ID,
                                        "1",
                                        MetricTags.TASK_ID,
                                        "1000200000000",
                                        MetricTags.CONNECTOR_ROLE,
                                        "sink",
                                        MetricTags.CONNECTOR_NAME,
                                        "pipeline-1 [Sink[0]-Paimon]",
                                        MetricTags.SUBTASK_INDEX,
                                        "committer"))));
        // Built-in sink metric on subtask 0
        map.put(
                "SinkWriteCount",
                Collections.singletonList(
                        Measurement.of(
                                "SinkWriteCount",
                                5000L,
                                1000L,
                                tags(
                                        MetricTags.PIPELINE_ID,
                                        "1",
                                        MetricTags.TASK_ID,
                                        "1000100000000"))));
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
        dagInfo.setVertexInfoMap(vertices);
        return dagInfo;
    }

    @Test
    public void testGroupsSourceAndSinkMetricsBySubtaskAndSupportsFilters() {
        JobMetricsRestService service =
                new JobMetricsRestService(mock(NodeEngineImpl.class)) {
                    @Override
                    protected String fetchJobMetricsJson(long jobId) {
                        return sampleJobMetrics().toJsonString();
                    }

                    @Override
                    protected JobDAGInfo fetchJobDAGInfo(long jobId) {
                        return sampleDagInfo();
                    }
                };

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
        Assertions.assertEquals(1, sinks.size());
        JsonObject sink = sinks.get(0).asObject();
        Assertions.assertEquals("pipeline-1 [Sink[0]-Paimon]", sink.getString("name", null));
        JsonArray sinkSubtasks = sink.get("subtasks").asArray();
        Assertions.assertEquals(3, sinkSubtasks.size());
        Assertions.assertEquals("0", sinkSubtasks.get(0).asObject().getString("subtask", null));
        JsonObject sub0Metrics = sinkSubtasks.get(0).asObject().get("metrics").asObject();
        Assertions.assertEquals(5000L, sub0Metrics.getLong("SinkWriteCount", -1L));
        Assertions.assertEquals(
                8L, sub0Metrics.getLong("paimon.compaction.maxLevel0FileCount#db.dst", -1L));
        Assertions.assertEquals(
                0.35d,
                sub0Metrics.getDouble("paimon.compaction.compactionThreadBusy#db.dst", -1d),
                1e-9);
        Assertions.assertEquals("1", sinkSubtasks.get(1).asObject().getString("subtask", null));
        Assertions.assertEquals(
                3L,
                sinkSubtasks
                        .get(1)
                        .asObject()
                        .get("metrics")
                        .asObject()
                        .getLong("paimon.compaction.maxLevel0FileCount#db.dst", -1L));
        Assertions.assertEquals(
                "committer", sinkSubtasks.get(2).asObject().getString("subtask", null));
        Assertions.assertEquals(
                310L,
                sinkSubtasks
                        .get(2)
                        .asObject()
                        .get("metrics")
                        .asObject()
                        .getLong("paimon.commit.lastCommitDuration#db.dst", -1L));

        // Filter by role=sink and prefix=paimon.compaction.
        JsonObject filtered = service.getJobMetrics(12345L, "sink", "paimon.compaction.");
        Assertions.assertNull(filtered.get("sources"));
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
    public void testServletDispatchesJobIdAndQueryParams() throws Exception {
        NodeEngineImpl nodeEngine = mock(NodeEngineImpl.class);
        Node node = mock(Node.class);
        NodeExtension nodeExtension = mock(NodeExtension.class);
        SeaTunnelServer server = mock(SeaTunnelServer.class);
        CoordinatorService coordinatorService = mock(CoordinatorService.class);

        when(nodeEngine.getNode()).thenReturn(node);
        when(node.getNodeExtension()).thenReturn(nodeExtension);
        when(nodeExtension.getSeaTunnelServer()).thenReturn(server);
        when(server.isMasterNode()).thenReturn(true);
        when(server.getCoordinatorService()).thenReturn(coordinatorService);
        when(coordinatorService.getJobMetrics(99L)).thenReturn(sampleJobMetrics());
        when(coordinatorService.getJobInfo(99L)).thenReturn(sampleDagInfo());

        HttpServletRequest req = mock(HttpServletRequest.class);
        HttpServletResponse resp = mock(HttpServletResponse.class);
        when(req.getMethod()).thenReturn("GET");
        when(req.getPathInfo()).thenReturn("/99");
        when(req.getParameter("role")).thenReturn("sink");
        when(req.getParameter("prefix")).thenReturn("paimon.commit.");

        StringWriter writer = new StringWriter();
        when(resp.getWriter()).thenReturn(new PrintWriter(writer));
        new JobMetricsServlet(nodeEngine).service(req, resp);

        JsonObject body = Json.parse(writer.toString()).asObject();
        Assertions.assertEquals("99", body.getString("jobId", null));
        Assertions.assertNull(body.get("sources"));
        Assertions.assertEquals(1, body.get("sinks").asArray().size());

        // Missing jobId throws IllegalArgumentException
        when(req.getPathInfo()).thenReturn("/");
        Assertions.assertThrows(
                IllegalArgumentException.class,
                () -> new JobMetricsServlet(nodeEngine).service(req, resp));
    }
}
