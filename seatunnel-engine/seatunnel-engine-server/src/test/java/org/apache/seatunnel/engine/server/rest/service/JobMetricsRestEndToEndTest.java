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

import org.apache.seatunnel.api.common.JobContext;
import org.apache.seatunnel.api.common.metrics.Unit;
import org.apache.seatunnel.api.sink.SeaTunnelSink;
import org.apache.seatunnel.api.sink.SinkWriter;
import org.apache.seatunnel.api.source.Boundedness;
import org.apache.seatunnel.api.source.Collector;
import org.apache.seatunnel.api.source.SeaTunnelSource;
import org.apache.seatunnel.api.source.SourceReader;
import org.apache.seatunnel.api.source.SourceSplit;
import org.apache.seatunnel.api.source.SourceSplitEnumerator;
import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.catalog.PhysicalColumn;
import org.apache.seatunnel.api.table.catalog.TableIdentifier;
import org.apache.seatunnel.api.table.catalog.TablePath;
import org.apache.seatunnel.api.table.catalog.TableSchema;
import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.common.constants.JobMode;
import org.apache.seatunnel.engine.common.config.ConfigProvider;
import org.apache.seatunnel.engine.common.config.JobConfig;
import org.apache.seatunnel.engine.common.config.SeaTunnelConfig;
import org.apache.seatunnel.engine.common.config.server.HttpConfig;
import org.apache.seatunnel.engine.common.job.JobStatus;
import org.apache.seatunnel.engine.common.runtime.ExecutionMode;
import org.apache.seatunnel.engine.common.utils.IdGenerator;
import org.apache.seatunnel.engine.core.dag.actions.Action;
import org.apache.seatunnel.engine.core.dag.actions.SinkAction;
import org.apache.seatunnel.engine.core.dag.actions.SourceAction;
import org.apache.seatunnel.engine.core.dag.logical.LogicalDag;
import org.apache.seatunnel.engine.core.dag.logical.LogicalEdge;
import org.apache.seatunnel.engine.core.dag.logical.LogicalVertex;
import org.apache.seatunnel.engine.core.job.JobImmutableInformation;
import org.apache.seatunnel.engine.server.AbstractSeaTunnelServerTest;
import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.server.SeaTunnelServerStarter;
import org.apache.seatunnel.engine.server.TestUtils;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.condition.DisabledOnOs;
import org.junit.jupiter.api.condition.OS;

import com.hazelcast.config.Config;
import com.hazelcast.instance.impl.HazelcastInstanceImpl;
import com.hazelcast.internal.json.Json;
import com.hazelcast.internal.json.JsonArray;
import com.hazelcast.internal.json.JsonObject;
import com.hazelcast.internal.json.JsonValue;
import com.hazelcast.internal.serialization.Data;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.Serializable;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.net.HttpURLConnection;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.awaitility.Awaitility.await;

@DisabledOnOs(OS.WINDOWS)
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class JobMetricsRestEndToEndTest extends AbstractSeaTunnelServerTest<JobMetricsRestEndToEndTest> {

    private static final int HTTP_PORT = TestUtils.getAvailablePort();
    private static final ConcurrentMap<String, AtomicInteger> WRITER_ROWS =
            new ConcurrentHashMap<>();
    private static final ConcurrentMap<String, AtomicInteger> GAUGE_CALLS =
            new ConcurrentHashMap<>();

    @Override
    @BeforeAll
    public void before() {
        String name = this.getClass().getName();
        Config hazelcastConfig = Config.loadFromString(getHazelcastConfig());
        hazelcastConfig.setClusterName(
                TestUtils.getClusterName("JobMetricsRestEndToEndTest_" + name));
        SeaTunnelConfig seaTunnelConfig = loadSeaTunnelConfig();
        seaTunnelConfig.setHazelcastConfig(hazelcastConfig);
        seaTunnelConfig.getEngineConfig().setMode(ExecutionMode.LOCAL);
        seaTunnelConfig.getEngineConfig().setJobMetricsBackupInterval(600);

        HttpConfig httpConfig = seaTunnelConfig.getEngineConfig().getHttpConfig();
        httpConfig.setEnabled(true);
        httpConfig.setPort(HTTP_PORT);

        instance = SeaTunnelServerStarter.createHazelcastInstance(seaTunnelConfig);
        nodeEngine = instance.node.nodeEngine;
        server = nodeEngine.getService(SeaTunnelServer.SERVICE_NAME);
        LOGGER = nodeEngine.getLogger(AbstractSeaTunnelServerTest.class);
    }

    @Test
    void testMultiSinkJobMetricsAndHttpStatusCodes() throws Exception {
        long jobId = System.currentTimeMillis() + 101L;
        String sink0Key = "multi-sink-0-" + jobId;
        String sink1Key = "multi-sink-1-" + jobId;
        WRITER_ROWS.put(sink0Key, new AtomicInteger(0));
        WRITER_ROWS.put(sink1Key, new AtomicInteger(0));

        LogicalDag dag =
                buildFanOutDag(
                        jobId,
                        11,
                        new GaugeTrackingSink(
                                "CustomSink", sink0Key, "custom.sink.backlog", 7L, false),
                        new GaugeTrackingSink("PlainSink", sink1Key, null, 0L, false));
        submitLogicalDag(jobId, "multi-sink-metrics-job", dag);

        try {
            await().atMost(60, TimeUnit.SECONDS)
                    .untilAsserted(
                            () -> {
                                Assertions.assertEquals(11, WRITER_ROWS.get(sink0Key).get());
                                Assertions.assertEquals(11, WRITER_ROWS.get(sink1Key).get());
                            });

            HttpResult allResult = httpGet("/jobs/metrics/" + jobId);
            Assertions.assertEquals(200, allResult.status);
            JsonObject body = Json.parse(allResult.body).asObject();
            Assertions.assertEquals(String.valueOf(jobId), body.getString("jobId", null));

            JsonArray sources = body.get("sources").asArray();
            Assertions.assertEquals(1, sources.size());
            JsonObject sourceMetrics =
                    sources.get(0)
                            .asObject()
                            .get("subtasks")
                            .asArray()
                            .get(0)
                            .asObject()
                            .get("metrics")
                            .asObject();
            Assertions.assertEquals(11L, sourceMetrics.getLong("SourceReceivedCount", -1L));

            JsonArray sinks = body.get("sinks").asArray();
            Assertions.assertEquals(
                    2,
                    sinks.size(),
                    "Both sinks in the 1-source -> 2-sink job must be preserved: "
                            + allResult.body);
            Map<String, JsonObject> sinkMetricsByName = new HashMap<>();
            for (JsonValue value : sinks) {
                JsonObject sinkObj = value.asObject();
                String sinkName = sinkObj.getString("name", "");
                JsonObject metrics =
                        sinkObj.get("subtasks")
                                .asArray()
                                .get(0)
                                .asObject()
                                .get("metrics")
                                .asObject();
                sinkMetricsByName.put(sinkName, metrics);
            }

            JsonObject customSinkMetrics =
                    sinkMetricsByName.entrySet().stream()
                            .filter(e -> e.getKey().contains("CustomSink"))
                            .map(Map.Entry::getValue)
                            .findFirst()
                            .orElseThrow(
                                    () ->
                                            new AssertionError(
                                                    "Missing CustomSink in " + allResult.body));
            JsonObject plainSinkMetrics =
                    sinkMetricsByName.entrySet().stream()
                            .filter(e -> e.getKey().contains("PlainSink"))
                            .map(Map.Entry::getValue)
                            .findFirst()
                            .orElseThrow(
                                    () ->
                                            new AssertionError(
                                                    "Missing PlainSink in " + allResult.body));

            Assertions.assertEquals(11L, customSinkMetrics.getLong("SinkWriteCount", -1L));
            Assertions.assertEquals(7L, customSinkMetrics.getLong("custom.sink.backlog", -1L));
            Assertions.assertEquals(11L, plainSinkMetrics.getLong("SinkWriteCount", -1L));
            Assertions.assertNull(plainSinkMetrics.get("custom.sink.backlog"));

            HttpResult filteredResult =
                    httpGet("/jobs/metrics/" + jobId + "?role=sink&prefix=custom.sink.");
            Assertions.assertEquals(200, filteredResult.status);
            JsonObject filteredBody = Json.parse(filteredResult.body).asObject();
            Assertions.assertNull(filteredBody.get("sources"));
            JsonArray filteredSinks = filteredBody.get("sinks").asArray();
            Assertions.assertEquals(1, filteredSinks.size());
            Assertions.assertTrue(
                    filteredSinks.get(0).asObject().getString("name", "").contains("CustomSink"));
            Assertions.assertEquals(
                    7L,
                    filteredSinks
                            .get(0)
                            .asObject()
                            .get("subtasks")
                            .asArray()
                            .get(0)
                            .asObject()
                            .get("metrics")
                            .asObject()
                            .getLong("custom.sink.backlog", -1L));

            HttpResult notFound = httpGet("/jobs/metrics/999999999999");
            Assertions.assertEquals(404, notFound.status);

            HttpResult badJobId = httpGet("/jobs/metrics/not-a-number");
            Assertions.assertEquals(400, badJobId.status);

            HttpResult badRole = httpGet("/jobs/metrics/" + jobId + "?role=invalid");
            Assertions.assertEquals(400, badRole.status);
        } finally {
            cancelAndWait(jobId);
            WRITER_ROWS.remove(sink0Key);
            WRITER_ROWS.remove(sink1Key);
        }
    }

    @Test
    void testQuerySingleJobDoesNotEvaluateUnrelatedJobGauges() throws Exception {
        long jobA = System.currentTimeMillis() + 201L;
        long jobB = System.currentTimeMillis() + 202L;
        String keyA = "iso-jobA-" + jobA;
        String keyB = "iso-jobB-" + jobB;
        WRITER_ROWS.put(keyA, new AtomicInteger(0));
        WRITER_ROWS.put(keyB, new AtomicInteger(0));
        GAUGE_CALLS.put(keyA, new AtomicInteger(0));
        GAUGE_CALLS.put(keyB, new AtomicInteger(0));

        submitLogicalDag(
                jobA,
                "iso-jobA",
                buildFanOutDag(
                        jobA,
                        1,
                        new GaugeTrackingSink("ProbeSinkA", keyA, "custom.probe.calls", 0L, true)));
        submitLogicalDag(
                jobB,
                "iso-jobB",
                buildFanOutDag(
                        jobB,
                        1,
                        new GaugeTrackingSink("ProbeSinkB", keyB, "custom.probe.calls", 0L, true)));

        try {
            await().atMost(60, TimeUnit.SECONDS)
                    .untilAsserted(
                            () -> {
                                Assertions.assertTrue(WRITER_ROWS.get(keyA).get() >= 1);
                                Assertions.assertTrue(WRITER_ROWS.get(keyB).get() >= 1);
                            });

            GAUGE_CALLS.get(keyA).set(0);
            GAUGE_CALLS.get(keyB).set(0);

            HttpResult result =
                    httpGet("/jobs/metrics/" + jobA + "?role=sink&prefix=custom.probe.");
            Assertions.assertEquals(200, result.status);
            JsonObject body = Json.parse(result.body).asObject();
            JsonArray sinks = body.get("sinks").asArray();
            Assertions.assertEquals(1, sinks.size());
            long reportedCalls =
                    sinks.get(0)
                            .asObject()
                            .get("subtasks")
                            .asArray()
                            .get(0)
                            .asObject()
                            .get("metrics")
                            .asObject()
                            .getLong("custom.probe.calls", 0L);
            Assertions.assertTrue(reportedCalls >= 1L);
            Assertions.assertTrue(
                    GAUGE_CALLS.get(keyA).get() >= 1,
                    "Target jobA gauge must be evaluated at least once");
            Assertions.assertEquals(
                    0,
                    GAUGE_CALLS.get(keyB).get(),
                    "Querying jobA must not execute unrelated running jobB gauges");
        } finally {
            cancelAndWait(jobA);
            cancelAndWait(jobB);
            WRITER_ROWS.remove(keyA);
            WRITER_ROWS.remove(keyB);
            GAUGE_CALLS.remove(keyA);
            GAUGE_CALLS.remove(keyB);
        }
    }

    private void submitLogicalDag(long jobId, String jobName, LogicalDag logicalDag) {
        JobImmutableInformation jobInfo =
                new JobImmutableInformation(
                        jobId,
                        jobName,
                        false,
                        nodeEngine.getSerializationService(),
                        logicalDag,
                        Collections.emptyList(),
                        Collections.emptyList());
        Data data = nodeEngine.getSerializationService().toData(jobInfo);
        server.getCoordinatorService().submitJob(jobId, data, false).join();
    }

    private void cancelAndWait(long jobId) {
        try {
            server.getCoordinatorService().cancelJob(jobId).join();
            await().atMost(30, TimeUnit.SECONDS)
                    .until(
                            () -> {
                                JobStatus status =
                                        server.getCoordinatorService().getJobStatus(jobId);
                                return status != null && status.isEndState();
                            });
        } catch (Exception ignored) {
            // Best-effort cleanup in finally
        }
    }

    @SafeVarargs
    private static LogicalDag buildFanOutDag(
            long jobId, int rowsToEmit, SeaTunnelSink<SeaTunnelRow, ?, ?, ?>... sinks) {
        JobContext jobContext = new JobContext(jobId);
        jobContext.setJobMode(JobMode.STREAMING);
        JobConfig jobConfig = new JobConfig();
        jobConfig.setName("job-" + jobId);
        jobConfig.setJobContext(jobContext);

        IdGenerator idGenerator = new IdGenerator();
        CatalogTable table = testCatalogTable();

        StaticStreamingSource source = new StaticStreamingSource(rowsToEmit, table);
        source.setJobContext(jobContext);
        Action sourceAction =
                new SourceAction<>(
                        idGenerator.getNextId(),
                        "Source[0]-TestSource",
                        source,
                        Collections.emptySet(),
                        Collections.emptySet());
        sourceAction.setParallelism(1);
        LogicalVertex sourceVertex = new LogicalVertex(sourceAction.getId(), sourceAction, 1);

        LogicalDag dag = new LogicalDag(jobConfig, idGenerator);
        dag.addLogicalVertex(sourceVertex);

        for (int i = 0; i < sinks.length; i++) {
            SeaTunnelSink<SeaTunnelRow, ?, ?, ?> sink = sinks[i];
            sink.setJobContext(jobContext);
            Action sinkAction =
                    new SinkAction<>(
                            idGenerator.getNextId(),
                            "Sink[" + i + "]-" + sink.getPluginName(),
                            sink,
                            Collections.emptySet(),
                            Collections.emptySet());
            sinkAction.setParallelism(1);
            LogicalVertex sinkVertex = new LogicalVertex(sinkAction.getId(), sinkAction, 1);
            dag.addLogicalVertex(sinkVertex);
            dag.addEdge(new LogicalEdge(sourceVertex, sinkVertex));
        }
        return dag;
    }

    private static CatalogTable testCatalogTable() {
        return CatalogTable.of(
                TableIdentifier.of("default", TablePath.DEFAULT),
                TableSchema.builder()
                        .column(PhysicalColumn.of("id", BasicType.INT_TYPE, 4L, false, null, null))
                        .build(),
                Collections.emptyMap(),
                Collections.emptyList(),
                "");
    }

    private static HttpResult httpGet(String path) throws IOException {
        HttpURLConnection conn = null;
        try {
            URL url = new URL("http://localhost:" + HTTP_PORT + path);
            conn = (HttpURLConnection) url.openConnection();
            conn.setRequestMethod("GET");
            conn.setConnectTimeout(5000);
            conn.setReadTimeout(10000);
            int status = conn.getResponseCode();
            InputStream stream = status >= 400 ? conn.getErrorStream() : conn.getInputStream();
            String body = stream == null ? "" : readFully(stream);
            return new HttpResult(status, body);
        } finally {
            if (conn != null) {
                conn.disconnect();
            }
        }
    }

    private static String readFully(InputStream in) throws IOException {
        try (InputStream stream = in;
                ByteArrayOutputStream out = new ByteArrayOutputStream()) {
            byte[] buf = new byte[1024];
            int n;
            while ((n = stream.read(buf)) != -1) {
                out.write(buf, 0, n);
            }
            return new String(out.toByteArray(), StandardCharsets.UTF_8);
        }
    }

    private static final class HttpResult {
        private final int status;
        private final String body;

        private HttpResult(int status, String body) {
            this.status = status;
            this.body = body;
        }
    }

    private static final class SingleSplit implements SourceSplit {
        private static final long serialVersionUID = 1L;

        @Override
        public String splitId() {
            return "split-0";
        }
    }

    @Test
    void testTwoNodeClusterForwardsUnknownJob404AndPreservesGaugeTypesOnBothNodes()
            throws Exception {
        String clusterName = TestUtils.getClusterName("JobMetricsRestTwoNodeCluster");
        int[] ports = allocateDistinctPorts(4);
        int hzPort0 = ports[0];
        int hzPort1 = ports[1];
        int httpPort0 = ports[2];
        int httpPort1 = ports[3];

        HazelcastInstanceImpl node0 = null;
        HazelcastInstanceImpl node1 = null;
        try {
            SeaTunnelConfig cfg0 = buildClusterNodeConfig(clusterName, hzPort0, hzPort1, httpPort0);
            SeaTunnelConfig cfg1 = buildClusterNodeConfig(clusterName, hzPort1, hzPort0, httpPort1);
            node0 = SeaTunnelServerStarter.createHazelcastInstance(cfg0);
            node1 = SeaTunnelServerStarter.createHazelcastInstance(cfg1);

            HazelcastInstanceImpl finalNode0 = node0;
            HazelcastInstanceImpl finalNode1 = node1;
            await().atMost(30, TimeUnit.SECONDS)
                    .untilAsserted(
                            () -> {
                                Assertions.assertEquals(
                                        2, finalNode0.getCluster().getMembers().size());
                                Assertions.assertEquals(
                                        2, finalNode1.getCluster().getMembers().size());
                            });

            SeaTunnelServer server0 =
                    node0.node.nodeEngine.getService(SeaTunnelServer.SERVICE_NAME);
            SeaTunnelServer server1 =
                    node1.node.nodeEngine.getService(SeaTunnelServer.SERVICE_NAME);
            SeaTunnelServer masterServer = server0.isMasterNode() ? server0 : server1;
            int masterHttpPort = server0.isMasterNode() ? httpPort0 : httpPort1;
            int standbyHttpPort = server0.isMasterNode() ? httpPort1 : httpPort0;

            await().atMost(30, TimeUnit.SECONDS)
                    .untilAsserted(
                            () ->
                                    Assertions.assertTrue(
                                            masterServer
                                                    .getCoordinatorService()
                                                    .isCoordinatorActive()));

            // 1. Unknown job returns 404 on BOTH active master and standby node (never 500)
            HttpResult masterMissing = httpGet(masterHttpPort, "/jobs/metrics/77999");
            Assertions.assertEquals(404, masterMissing.status, masterMissing.body);
            HttpResult standbyMissing = httpGet(standbyHttpPort, "/jobs/metrics/77999");
            Assertions.assertEquals(404, standbyMissing.status, standbyMissing.body);

            // 2. Submit a real streaming job registering Long, Double, BigDecimal, and overflow
            //    BigInteger gauges; verify both master and standby return identical JSON.
            long jobId = System.currentTimeMillis() + 303L;
            String sinkKey = "cluster-sink-" + jobId;
            WRITER_ROWS.put(sinkKey, new AtomicInteger(0));
            LogicalDag dag =
                    buildFanOutDag(jobId, 11, new MultiTypeGaugeSink("ClusterProbe", sinkKey));
            JobImmutableInformation jobInfo =
                    new JobImmutableInformation(
                            jobId,
                            "cluster-metrics-test-" + jobId,
                            masterServer.getNodeEngine().getSerializationService(),
                            dag,
                            Collections.emptyList(),
                            Collections.emptyList());
            Data jobData = masterServer.getNodeEngine().getSerializationService().toData(jobInfo);
            masterServer.getCoordinatorService().submitJob(jobId, jobData, false).join();

            try {
                await().atMost(30, TimeUnit.SECONDS)
                        .untilAsserted(
                                () -> Assertions.assertEquals(11, WRITER_ROWS.get(sinkKey).get()));

                for (int port : new int[] {masterHttpPort, standbyHttpPort}) {
                    HttpResult srcResp =
                            httpGet(
                                    port,
                                    "/jobs/metrics/"
                                            + jobId
                                            + "?role=source&prefix=SourceReceivedCount");
                    Assertions.assertEquals(200, srcResp.status, srcResp.body);
                    JsonObject srcJson = Json.parse(srcResp.body).asObject();
                    JsonObject srcMetrics =
                            srcJson.get("sources")
                                    .asArray()
                                    .get(0)
                                    .asObject()
                                    .get("subtasks")
                                    .asArray()
                                    .get(0)
                                    .asObject()
                                    .get("metrics")
                                    .asObject();
                    Assertions.assertEquals(11L, srcMetrics.get("SourceReceivedCount").asLong());

                    HttpResult customResp =
                            httpGet(port, "/jobs/metrics/" + jobId + "?prefix=custom.");
                    Assertions.assertEquals(200, customResp.status, customResp.body);
                    JsonObject customJson = Json.parse(customResp.body).asObject();
                    JsonObject customMetrics =
                            customJson
                                    .get("sinks")
                                    .asArray()
                                    .get(0)
                                    .asObject()
                                    .get("subtasks")
                                    .asArray()
                                    .get(0)
                                    .asObject()
                                    .get("metrics")
                                    .asObject();
                    Assertions.assertEquals(7L, customMetrics.get("custom.rows").asLong());
                    Assertions.assertEquals(
                            0.35d, customMetrics.get("custom.double").asDouble(), 1e-9);
                    Assertions.assertEquals(
                            0.35d, customMetrics.get("custom.decimal").asDouble(), 1e-9);
                    Assertions.assertNull(
                            customMetrics.get("custom.bigint"),
                            "out-of-range BigInteger gauge must be skipped instead of overflowing");
                }
            } finally {
                masterServer.getCoordinatorService().cancelJob(jobId);
                await().atMost(30, TimeUnit.SECONDS)
                        .untilAsserted(
                                () ->
                                        Assertions.assertEquals(
                                                JobStatus.CANCELED,
                                                masterServer
                                                        .getCoordinatorService()
                                                        .getJobStatus(jobId)));
            }
        } finally {
            if (node1 != null) {
                node1.shutdown();
            }
            if (node0 != null) {
                node0.shutdown();
            }
        }
    }

    private static int[] allocateDistinctPorts(int count) throws IOException {
        java.net.ServerSocket[] sockets = new java.net.ServerSocket[count];
        int[] ports = new int[count];
        try {
            for (int i = 0; i < count; i++) {
                sockets[i] = new java.net.ServerSocket(0);
                ports[i] = sockets[i].getLocalPort();
            }
            return ports;
        } finally {
            for (java.net.ServerSocket socket : sockets) {
                if (socket != null) {
                    socket.close();
                }
            }
        }
    }

    private SeaTunnelConfig buildClusterNodeConfig(
            String clusterName, int myPort, int peerPort, int httpPort) {
        Config hzConfig = new Config();
        hzConfig.setClusterName(clusterName);
        hzConfig.getNetworkConfig().setPort(myPort);
        hzConfig.getNetworkConfig().setPortAutoIncrement(false);
        hzConfig.getNetworkConfig().getInterfaces().setEnabled(true).addInterface("127.0.0.1");
        hzConfig.getNetworkConfig().getJoin().getMulticastConfig().setEnabled(false);
        hzConfig.getNetworkConfig().getJoin().getAutoDetectionConfig().setEnabled(false);
        hzConfig.getNetworkConfig()
                .getJoin()
                .getTcpIpConfig()
                .setEnabled(true)
                .addMember("127.0.0.1:" + myPort)
                .addMember("127.0.0.1:" + peerPort);

        SeaTunnelConfig seaTunnelConfig = ConfigProvider.locateAndGetSeaTunnelConfig();
        seaTunnelConfig.setHazelcastConfig(hzConfig);
        seaTunnelConfig.getEngineConfig().setMode(ExecutionMode.CLUSTER);
        seaTunnelConfig.getEngineConfig().setJobMetricsBackupInterval(600);
        HttpConfig httpConfig = new HttpConfig();
        httpConfig.setEnabled(true);
        httpConfig.setPort(httpPort);
        seaTunnelConfig.getEngineConfig().setHttpConfig(httpConfig);
        return seaTunnelConfig;
    }

    private static HttpResult httpGet(int port, String path) throws IOException {
        HttpURLConnection conn = null;
        try {
            URL url = new URL("http://127.0.0.1:" + port + path);
            conn = (HttpURLConnection) url.openConnection();
            conn.setRequestMethod("GET");
            conn.setConnectTimeout(5000);
            conn.setReadTimeout(10000);
            int status = conn.getResponseCode();
            InputStream stream = status >= 400 ? conn.getErrorStream() : conn.getInputStream();
            String body = stream == null ? "" : readFully(stream);
            return new HttpResult(status, body);
        } finally {
            if (conn != null) {
                conn.disconnect();
            }
        }
    }

    private static final class MultiTypeGaugeSink
            implements SeaTunnelSink<SeaTunnelRow, Void, Void, Void> {
        private static final long serialVersionUID = 1L;
        private final String pluginName;
        private final String trackingKey;

        private MultiTypeGaugeSink(String pluginName, String trackingKey) {
            this.pluginName = pluginName;
            this.trackingKey = trackingKey;
        }

        @Override
        public String getPluginName() {
            return pluginName;
        }

        @Override
        public SinkWriter<SeaTunnelRow, Void, Void> createWriter(SinkWriter.Context context) {
            if (context != null && context.getMetricsContext() != null) {
                context.getMetricsContext().gauge("custom.rows", Unit.COUNT, () -> 7L);
                context.getMetricsContext().gauge("custom.double", Unit.PERCENT, () -> 0.35d);
                context.getMetricsContext()
                        .gauge("custom.decimal", Unit.PERCENT, () -> new BigDecimal("0.35"));
                context.getMetricsContext()
                        .gauge(
                                "custom.bigint",
                                Unit.COUNT,
                                () -> new BigInteger("9223372036854775808"));
            }
            return new CountingSinkWriter(trackingKey);
        }
    }

    private static final class StaticStreamingSource
            implements SeaTunnelSource<SeaTunnelRow, SingleSplit, Serializable> {
        private static final long serialVersionUID = 1L;
        private final int rowsToEmit;
        private final CatalogTable catalogTable;

        private StaticStreamingSource(int rowsToEmit, CatalogTable catalogTable) {
            this.rowsToEmit = rowsToEmit;
            this.catalogTable = catalogTable;
        }

        @Override
        public String getPluginName() {
            return "TestSource";
        }

        @Override
        public Boundedness getBoundedness() {
            return Boundedness.UNBOUNDED;
        }

        @Override
        public List<CatalogTable> getProducedCatalogTables() {
            return Collections.singletonList(catalogTable);
        }

        @Override
        public SourceReader<SeaTunnelRow, SingleSplit> createReader(
                SourceReader.Context readerContext) {
            return new SourceReader<SeaTunnelRow, SingleSplit>() {
                private int emitted = 0;
                private volatile boolean closed = false;

                @Override
                public void open() {}

                @Override
                public void close() {
                    closed = true;
                }

                @Override
                public void pollNext(Collector<SeaTunnelRow> output) throws Exception {
                    if (emitted < rowsToEmit) {
                        synchronized (output.getCheckpointLock()) {
                            while (emitted < rowsToEmit && !closed) {
                                output.collect(new SeaTunnelRow(new Object[] {emitted++}));
                            }
                        }
                    } else {
                        Thread.sleep(50L);
                    }
                }

                @Override
                public List<SingleSplit> snapshotState(long checkpointId) {
                    return Collections.emptyList();
                }

                @Override
                public void addSplits(List<SingleSplit> splits) {}

                @Override
                public void handleNoMoreSplits() {}

                @Override
                public void notifyCheckpointComplete(long checkpointId) {}
            };
        }

        @Override
        public SourceSplitEnumerator<SingleSplit, Serializable> createEnumerator(
                SourceSplitEnumerator.Context<SingleSplit> enumeratorContext) {
            return new SourceSplitEnumerator<SingleSplit, Serializable>() {
                @Override
                public void open() {}

                @Override
                public void run() {}

                @Override
                public void close() {}

                @Override
                public void addSplitsBack(List<SingleSplit> splits, int subtaskId) {}

                @Override
                public int currentUnassignedSplitSize() {
                    return 0;
                }

                @Override
                public void handleSplitRequest(int subtaskId) {}

                @Override
                public void registerReader(int subtaskId) {}

                @Override
                public Serializable snapshotState(long checkpointId) {
                    return 0;
                }

                @Override
                public void notifyCheckpointComplete(long checkpointId) {}
            };
        }

        @Override
        public SourceSplitEnumerator<SingleSplit, Serializable> restoreEnumerator(
                SourceSplitEnumerator.Context<SingleSplit> enumeratorContext,
                Serializable checkpointState) {
            return createEnumerator(enumeratorContext);
        }
    }

    private static final class GaugeTrackingSink
            implements SeaTunnelSink<SeaTunnelRow, Void, Void, Void> {
        private static final long serialVersionUID = 1L;
        private final String pluginName;
        private final String trackingKey;
        private final String gaugeName;
        private final long fixedGaugeValue;
        private final boolean countGaugeCalls;

        private GaugeTrackingSink(
                String pluginName,
                String trackingKey,
                String gaugeName,
                long fixedGaugeValue,
                boolean countGaugeCalls) {
            this.pluginName = pluginName;
            this.trackingKey = trackingKey;
            this.gaugeName = gaugeName;
            this.fixedGaugeValue = fixedGaugeValue;
            this.countGaugeCalls = countGaugeCalls;
        }

        @Override
        public String getPluginName() {
            return pluginName;
        }

        @Override
        public SinkWriter<SeaTunnelRow, Void, Void> createWriter(SinkWriter.Context context) {
            if (gaugeName != null && context != null && context.getMetricsContext() != null) {
                context.getMetricsContext()
                        .gauge(
                                gaugeName,
                                Unit.COUNT,
                                () -> {
                                    if (countGaugeCalls) {
                                        AtomicInteger counter = GAUGE_CALLS.get(trackingKey);
                                        return counter != null ? counter.incrementAndGet() : 0L;
                                    }
                                    return fixedGaugeValue;
                                });
            }
            return new CountingSinkWriter(trackingKey);
        }
    }

    private static final class CountingSinkWriter implements SinkWriter<SeaTunnelRow, Void, Void> {
        private final String trackingKey;

        private CountingSinkWriter(String trackingKey) {
            this.trackingKey = trackingKey;
        }

        @Override
        public void write(SeaTunnelRow element) {
            AtomicInteger counter = WRITER_ROWS.get(trackingKey);
            if (counter != null) {
                counter.incrementAndGet();
            }
        }

        @Override
        public Optional<Void> prepareCommit() {
            return Optional.empty();
        }

        @Override
        public void abortPrepare() {}

        @Override
        public void close() {}
    }
}
