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

package org.apache.seatunnel.engine.server.rest;

import org.apache.seatunnel.shade.org.eclipse.jetty.server.Connector;
import org.apache.seatunnel.shade.org.eclipse.jetty.server.ServerConnector;

import org.apache.seatunnel.common.utils.ExceptionUtils;
import org.apache.seatunnel.common.utils.FileUtils;
import org.apache.seatunnel.engine.checkpoint.storage.PipelineState;
import org.apache.seatunnel.engine.checkpoint.storage.constants.StorageConstants;
import org.apache.seatunnel.engine.common.Constant;
import org.apache.seatunnel.engine.common.config.ConfigProvider;
import org.apache.seatunnel.engine.common.config.SeaTunnelConfig;
import org.apache.seatunnel.engine.common.config.server.HttpConfig;
import org.apache.seatunnel.engine.common.job.JobStatus;
import org.apache.seatunnel.engine.common.runtime.ExecutionMode;
import org.apache.seatunnel.engine.core.checkpoint.CheckpointType;
import org.apache.seatunnel.engine.core.job.RestoreMode;
import org.apache.seatunnel.engine.core.parse.JobConfigParser;
import org.apache.seatunnel.engine.serializer.protobuf.ProtoStuffSerializer;
import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.server.SeaTunnelServerStarter;
import org.apache.seatunnel.engine.server.TestUtils;
import org.apache.seatunnel.engine.server.checkpoint.ActionState;
import org.apache.seatunnel.engine.server.checkpoint.ActionStateKey;
import org.apache.seatunnel.engine.server.checkpoint.ActionSubtaskState;
import org.apache.seatunnel.engine.server.checkpoint.CompletedCheckpoint;

import org.awaitility.Awaitility;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;

import com.hazelcast.config.Config;
import com.hazelcast.instance.impl.HazelcastInstanceImpl;
import com.hazelcast.internal.json.Json;
import com.hazelcast.internal.json.JsonArray;
import com.hazelcast.internal.json.JsonObject;
import com.hazelcast.internal.json.JsonValue;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.OutputStream;
import java.lang.reflect.Field;
import java.net.HttpURLConnection;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Collectors;

@TestInstance(TestInstance.Lifecycle.PER_CLASS)
public class RestApiAsyncSubmitTest {

    private static final int HAZELCAST_PORT = TestUtils.getAvailablePort(100);

    private HazelcastInstanceImpl instance;
    private SeaTunnelServer server;
    private Path checkpointDir;
    private int restPort;

    @BeforeAll
    public void setUp() throws Exception {
        String clusterName =
                TestUtils.getClusterName("RestApiAsyncSubmitTest_" + System.nanoTime());
        checkpointDir = Files.createTempDirectory(clusterName + "_checkpoint_");

        Config hazelcastConfig = Config.loadFromString(getHazelcastConfig());
        hazelcastConfig.setClusterName(clusterName);

        SeaTunnelConfig seaTunnelConfig = ConfigProvider.locateAndGetSeaTunnelConfig();
        seaTunnelConfig.setHazelcastConfig(hazelcastConfig);
        seaTunnelConfig.getEngineConfig().setMode(ExecutionMode.LOCAL);

        HttpConfig httpConfig = seaTunnelConfig.getEngineConfig().getHttpConfig();
        httpConfig.setEnabled(true);
        httpConfig.setEnableHttps(false);
        httpConfig.setAsyncSubmitEnabled(true);
        httpConfig.setAsyncSubmitThreadPoolSize(4);
        httpConfig.setAsyncSubmitQueueSize(64);
        httpConfig.setPort(28000);
        httpConfig.setEnableDynamicPort(true);
        httpConfig.setPortRange(2000);

        seaTunnelConfig
                .getEngineConfig()
                .getCheckpointConfig()
                .getStorage()
                .setStorage("localfile");
        seaTunnelConfig
                .getEngineConfig()
                .getCheckpointConfig()
                .getStorage()
                .getStoragePluginConfig()
                .put(StorageConstants.STORAGE_NAME_SPACE, checkpointDir.toString());

        instance = SeaTunnelServerStarter.createHazelcastInstance(seaTunnelConfig);
        server = instance.node.nodeEngine.getService(SeaTunnelServer.SERVICE_NAME);

        restPort = getHttpPort(server);
        awaitRestReady(restPort);
    }

    @AfterAll
    public void tearDown() {
        try {
            if (server != null) {
                server.shutdown(true);
            }
            if (instance != null) {
                instance.shutdown();
            }
            if (checkpointDir != null) {
                FileUtils.deleteFile(checkpointDir.toString());
            }
            FileUtils.deleteFile(Paths.get("logs").toString());
        } catch (Exception e) {
            System.err.println(ExceptionUtils.getMessage(e));
        }
    }

    @Test
    public void testAsyncSubmitReturns200AndFinishesJob() throws Exception {
        long jobId = System.currentTimeMillis() * 100 + 1;
        HttpResponse resp =
                postJson(
                        "http://localhost:"
                                + restPort
                                + "/submit-job?format=json&jobName=async_ok&jobId="
                                + jobId,
                        validBatchJobJson());
        Assertions.assertEquals(200, resp.code, () -> resp.body);
        JsonObject submitJson = Json.parse(resp.body).asObject();
        Assertions.assertEquals(String.valueOf(jobId), submitJson.getString("jobId", null));
        Assertions.assertEquals("async_ok", submitJson.getString("jobName", null));

        Awaitility.await()
                .atMost(30, TimeUnit.SECONDS)
                .untilAsserted(
                        () -> {
                            HttpResponse infoResp =
                                    get("http://localhost:" + restPort + "/job-info/" + jobId);
                            Assertions.assertEquals(200, infoResp.code);
                            JsonObject info = Json.parse(infoResp.body).asObject();
                            Assertions.assertEquals("FINISHED", info.getString("jobStatus", null));
                        });
        Assertions.assertNull(server.getCoordinatorService().getInitializingJob(jobId));
    }

    @Test
    public void testAsyncSubmitMissingCheckpointFailsSynchronouslyWith400() throws Exception {
        long missingSourceJobId = System.currentTimeMillis() * 100 + 2;
        long targetJobId = missingSourceJobId + 1;
        HttpResponse resp =
                postJson(
                        "http://localhost:"
                                + restPort
                                + "/submit-job?format=json&jobName=async_no_cp&jobId="
                                + targetJobId
                                + "&restoreMode=CHECKPOINT&restoreSourceJobId="
                                + missingSourceJobId,
                        validBatchJobJson());
        Assertions.assertEquals(400, resp.code, () -> resp.body);
        Assertions.assertTrue(resp.body.contains("No checkpoint found"), resp.body);
        Assertions.assertNull(server.getCoordinatorService().getInitializingJob(targetJobId));
    }

    @Test
    public void testAsyncSubmitBuildFailureRecordsFailedHistoryWithErrorMsg() throws Exception {
        long jobId = System.currentTimeMillis() * 100 + 4;
        String invalidSinkJson =
                "{\n"
                        + "  \"env\": {\"job.mode\": \"BATCH\"},\n"
                        + "  \"source\": [{\"plugin_name\": \"FakeSource\", \"row.num\": 1, \"schema\": {\"fields\": {\"name\": \"string\"}}}],\n"
                        + "  \"transform\": [],\n"
                        + "  \"sink\": [{\"plugin_name\": \"NonExistentSinkPluginForAsyncTest\"}]\n"
                        + "}";

        HttpResponse resp =
                postJson(
                        "http://localhost:"
                                + restPort
                                + "/submit-job?format=json&jobName=async_bad_sink&jobId="
                                + jobId,
                        invalidSinkJson);
        Assertions.assertEquals(200, resp.code, () -> resp.body);

        Awaitility.await()
                .atMost(30, TimeUnit.SECONDS)
                .untilAsserted(
                        () -> {
                            HttpResponse infoResp =
                                    get("http://localhost:" + restPort + "/job-info/" + jobId);
                            Assertions.assertEquals(200, infoResp.code);
                            JsonObject info = Json.parse(infoResp.body).asObject();
                            Assertions.assertEquals("FAILED", info.getString("jobStatus", null));
                            String errMsg = info.getString("errorMsg", "");
                            Assertions.assertTrue(
                                    errMsg.contains("NonExistentSinkPluginForAsyncTest"),
                                    () -> "Expected errorMsg with plugin name, got: " + errMsg);
                        });

        Assertions.assertNull(server.getCoordinatorService().getInitializingJob(jobId));
        Assertions.assertNull(
                instance.getMap(Constant.IMAP_RUNNING_JOB_STATE).get(jobId),
                "Failed async init must not leave stale state in runningJobStateIMap");
    }

    @Test
    public void testInitializingJobVisibleAcrossRestEndpointsAndSupportsCooperativeCancel()
            throws Exception {
        long jobId = System.currentTimeMillis() * 100 + 5;
        CountDownLatch buildEntered = new CountDownLatch(1);
        CountDownLatch releaseBuild = new CountDownLatch(1);
        AtomicBoolean builderWasInterrupted = new AtomicBoolean(false);

        server.getCoordinatorService()
                .submitRestJobAsync(
                        jobId,
                        "1215258_async_init_test",
                        RestoreMode.NONE,
                        null,
                        null,
                        () -> {
                            buildEntered.countDown();
                            try {
                                releaseBuild.await(30, TimeUnit.SECONDS);
                            } catch (InterruptedException e) {
                                builderWasInterrupted.set(true);
                                Thread.currentThread().interrupt();
                            }
                            throw new IllegalStateException("should not reach submit after cancel");
                        });

        Assertions.assertTrue(buildEntered.await(10, TimeUnit.SECONDS));

        // 1. /job-info/{jobId} must report INITIALIZING
        HttpResponse infoResp = get("http://localhost:" + restPort + "/job-info/" + jobId);
        Assertions.assertEquals(200, infoResp.code);
        JsonObject infoJson = Json.parse(infoResp.body).asObject();
        Assertions.assertEquals("INITIALIZING", infoJson.getString("jobStatus", null));
        Assertions.assertEquals("1215258_async_init_test", infoJson.getString("jobName", null));

        // 2. /running-jobs/summary must expose the initializing job for duplicate-submit guards
        HttpResponse summaryResp = get("http://localhost:" + restPort + "/running-jobs/summary");
        Assertions.assertEquals(200, summaryResp.code);
        JsonArray summaryArr = Json.parse(summaryResp.body).asArray();
        boolean foundInSummary = false;
        for (JsonValue item : summaryArr) {
            JsonObject obj = item.asObject();
            if (String.valueOf(jobId).equals(obj.getString("jobId", null))) {
                Assertions.assertEquals("INITIALIZING", obj.getString("jobStatus", null));
                Assertions.assertEquals("1215258_async_init_test", obj.getString("jobName", null));
                foundInSummary = true;
            }
        }
        Assertions.assertTrue(foundInSummary, () -> "summary=" + summaryResp.body);

        // 3. CoordinatorService.getJobStatus must report INITIALIZING
        Assertions.assertEquals(
                JobStatus.INITIALIZING, server.getCoordinatorService().getJobStatus(jobId));

        // 4. Cooperative cancel must NOT interrupt the running build thread
        server.getCoordinatorService().cancelJob(jobId).join();
        releaseBuild.countDown();

        Awaitility.await()
                .atMost(15, TimeUnit.SECONDS)
                .untilAsserted(
                        () -> {
                            Assertions.assertNull(
                                    server.getCoordinatorService().getInitializingJob(jobId));
                            HttpResponse afterCancel =
                                    get("http://localhost:" + restPort + "/job-info/" + jobId);
                            JsonObject afterJson = Json.parse(afterCancel.body).asObject();
                            Assertions.assertEquals(
                                    "CANCELED", afterJson.getString("jobStatus", null));
                        });
        Assertions.assertFalse(
                builderWasInterrupted.get(),
                "Cooperative cancel must not interrupt a thread actively executing DAG build");
    }

    @Test
    public void testAsyncSubmitCheckpointRestoreSucceedsWithPreloadedState() throws Exception {
        long sourceJobId = System.currentTimeMillis() * 100 + 6;
        long targetJobId = sourceJobId + 1;
        storeFakeSourceCheckpoint(sourceJobId, 7L, CheckpointType.CHECKPOINT_TYPE);

        HttpResponse resp =
                postJson(
                        "http://localhost:"
                                + restPort
                                + "/submit-job?format=json&jobName=async_cp_restore&jobId="
                                + targetJobId
                                + "&restoreMode=CHECKPOINT&restoreSourceJobId="
                                + sourceJobId,
                        validBatchJobJson());
        Assertions.assertEquals(200, resp.code, () -> resp.body);

        Awaitility.await()
                .atMost(30, TimeUnit.SECONDS)
                .untilAsserted(
                        () -> {
                            HttpResponse infoResp =
                                    get(
                                            "http://localhost:"
                                                    + restPort
                                                    + "/job-info/"
                                                    + targetJobId);
                            Assertions.assertEquals(200, infoResp.code);
                            JsonObject info = Json.parse(infoResp.body).asObject();
                            Assertions.assertEquals("FINISHED", info.getString("jobStatus", null));
                        });
    }

    private void storeFakeSourceCheckpoint(
            long jobId, long checkpointId, CheckpointType checkpointType) throws Exception {
        String sourceActionName = JobConfigParser.createSourceActionName(0, "FakeSource");
        ActionStateKey actionStateKey = new ActionStateKey("ActionStateKey - " + sourceActionName);
        ActionState actionState = new ActionState(actionStateKey, 1);
        actionState.reportState(
                -1,
                new ActionSubtaskState(
                        actionStateKey,
                        -1,
                        Collections.singletonList("coordinator".getBytes(StandardCharsets.UTF_8))));
        actionState.reportState(
                0, new ActionSubtaskState(actionStateKey, 0, Collections.emptyList()));
        Map<ActionStateKey, ActionState> taskStates = new HashMap<>();
        taskStates.put(actionStateKey, actionState);

        long now = System.currentTimeMillis();
        CompletedCheckpoint completedCheckpoint =
                new CompletedCheckpoint(
                        jobId,
                        1,
                        checkpointId,
                        now,
                        checkpointType,
                        now,
                        taskStates,
                        Collections.emptyMap());
        byte[] bytes = new ProtoStuffSerializer().serialize(completedCheckpoint);
        PipelineState pipelineState =
                PipelineState.builder()
                        .jobId(String.valueOf(jobId))
                        .pipelineId(1)
                        .checkpointId(checkpointId)
                        .states(bytes)
                        .build();
        server.getCheckpointService().getCheckpointStorage().storeCheckPoint(pipelineState);
    }

    private static String validBatchJobJson() {
        return "{\n"
                + "  \"env\": {\n"
                + "    \"job.mode\": \"BATCH\",\n"
                + "    \"job.name\": \"async_rest_test\"\n"
                + "  },\n"
                + "  \"source\": [\n"
                + "    {\n"
                + "      \"plugin_name\": \"FakeSource\",\n"
                + "      \"plugin_output\": \"fake\",\n"
                + "      \"row.num\": 1,\n"
                + "      \"schema\": {\n"
                + "        \"fields\": {\n"
                + "          \"name\": \"string\"\n"
                + "        }\n"
                + "      }\n"
                + "    }\n"
                + "  ],\n"
                + "  \"transform\": [],\n"
                + "  \"sink\": [\n"
                + "    {\n"
                + "      \"plugin_name\": \"Console\",\n"
                + "      \"plugin_input\": [\"fake\"]\n"
                + "    }\n"
                + "  ]\n"
                + "}\n";
    }

    private int getHttpPort(SeaTunnelServer seaTunnelServer) throws Exception {
        Field jettyServiceField = SeaTunnelServer.class.getDeclaredField("jettyService");
        jettyServiceField.setAccessible(true);
        Awaitility.await()
                .atMost(30, TimeUnit.SECONDS)
                .until(() -> jettyServiceField.get(seaTunnelServer) != null);
        Object jettyService = jettyServiceField.get(seaTunnelServer);

        Field serverField = jettyService.getClass().getDeclaredField("server");
        serverField.setAccessible(true);
        org.apache.seatunnel.shade.org.eclipse.jetty.server.Server jetty =
                (org.apache.seatunnel.shade.org.eclipse.jetty.server.Server)
                        serverField.get(jettyService);

        return Awaitility.await()
                .atMost(30, TimeUnit.SECONDS)
                .until(
                        () -> {
                            for (Connector connector : jetty.getConnectors()) {
                                if (connector instanceof ServerConnector) {
                                    int port = ((ServerConnector) connector).getLocalPort();
                                    if (port > 0) {
                                        return port;
                                    }
                                }
                            }
                            return -1;
                        },
                        port -> port > 0);
    }

    private void awaitRestReady(int port) {
        Awaitility.await()
                .atMost(30, TimeUnit.SECONDS)
                .pollInterval(200, TimeUnit.MILLISECONDS)
                .until(
                        () -> {
                            try {
                                return get("http://localhost:" + port + "/overview").code == 200;
                            } catch (Exception e) {
                                return false;
                            }
                        });
    }

    private HttpResponse get(String requestUrl) throws IOException {
        HttpURLConnection conn = (HttpURLConnection) new URL(requestUrl).openConnection();
        conn.setRequestMethod("GET");
        conn.setConnectTimeout(5000);
        conn.setReadTimeout(30000);
        return readResponse(conn);
    }

    private HttpResponse postJson(String requestUrl, String body) throws IOException {
        HttpURLConnection conn = (HttpURLConnection) new URL(requestUrl).openConnection();
        conn.setRequestMethod("POST");
        conn.setRequestProperty("Content-Type", "application/json; charset=UTF-8");
        conn.setConnectTimeout(5000);
        conn.setReadTimeout(30000);
        conn.setDoOutput(true);
        try (OutputStream os = conn.getOutputStream()) {
            os.write(body.getBytes(StandardCharsets.UTF_8));
        }
        return readResponse(conn);
    }

    private HttpResponse readResponse(HttpURLConnection conn) throws IOException {
        int code = conn.getResponseCode();
        try (BufferedReader in =
                new BufferedReader(
                        new InputStreamReader(
                                code >= 200 && code < 300
                                        ? conn.getInputStream()
                                        : conn.getErrorStream(),
                                StandardCharsets.UTF_8))) {
            String responseBody = in.lines().collect(Collectors.joining());
            return new HttpResponse(code, responseBody);
        } finally {
            conn.disconnect();
        }
    }

    private static String getHazelcastConfig() {
        return "hazelcast:\n"
                + "  cluster-name: seatunnel\n"
                + "  network:\n"
                + "    join:\n"
                + "      multicast:\n"
                + "        enabled: false\n"
                + "      tcp-ip:\n"
                + "        enabled: false\n"
                + "    port:\n"
                + "      auto-increment: true\n"
                + "      port-count: 100\n"
                + "      port: "
                + HAZELCAST_PORT
                + "\n";
    }

    private static final class HttpResponse {
        private final int code;
        private final String body;

        private HttpResponse(int code, String body) {
            this.code = code;
            this.body = body;
        }
    }
}
