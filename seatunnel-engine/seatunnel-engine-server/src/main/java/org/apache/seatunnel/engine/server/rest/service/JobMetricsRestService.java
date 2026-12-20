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

import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.JsonNode;
import org.apache.seatunnel.shade.com.fasterxml.jackson.databind.ObjectMapper;

import org.apache.seatunnel.api.common.metrics.JobMetrics;
import org.apache.seatunnel.api.common.metrics.Measurement;
import org.apache.seatunnel.api.common.metrics.MetricTags;
import org.apache.seatunnel.common.constants.PluginType;
import org.apache.seatunnel.engine.common.exception.JobNotFoundException;
import org.apache.seatunnel.engine.core.job.JobDAGInfo;
import org.apache.seatunnel.engine.core.job.VertexInfo;
import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.server.execution.TaskLocation;
import org.apache.seatunnel.engine.server.operation.GetJobInfoOperation;
import org.apache.seatunnel.engine.server.operation.GetJobMetricsOperation;
import org.apache.seatunnel.engine.server.utils.NodeEngineUtil;

import com.hazelcast.core.HazelcastInstanceNotActiveException;
import com.hazelcast.core.MemberLeftException;
import com.hazelcast.internal.json.JsonArray;
import com.hazelcast.internal.json.JsonObject;
import com.hazelcast.internal.serialization.Data;
import com.hazelcast.spi.exception.CallerNotMemberException;
import com.hazelcast.spi.exception.RetryableHazelcastException;
import com.hazelcast.spi.exception.TargetDisconnectedException;
import com.hazelcast.spi.exception.TargetNotMemberException;
import com.hazelcast.spi.impl.NodeEngineImpl;
import com.hazelcast.spi.impl.operationservice.Operation;
import com.hazelcast.spi.impl.operationservice.impl.InvocationFuture;
import lombok.extern.slf4j.Slf4j;

import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

@Slf4j
public class JobMetricsRestService extends BaseService {

    static final long DEFAULT_FORWARD_TIMEOUT_MS = 5_000L;

    private static final String ROLE_SOURCE = "source";
    private static final String ROLE_SINK = "sink";
    private static final String SUBTASK_ENUMERATOR = "enumerator";
    private static final String SUBTASK_COMMITTER = "committer";
    private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper();
    private static final Comparator<String> SUBTASK_COMPARATOR =
            JobMetricsRestService::compareSubtasks;

    private final long forwardTimeoutMs;

    public JobMetricsRestService(NodeEngineImpl nodeEngine) {
        this(nodeEngine, DEFAULT_FORWARD_TIMEOUT_MS);
    }

    JobMetricsRestService(NodeEngineImpl nodeEngine, long forwardTimeoutMs) {
        super(nodeEngine);
        this.forwardTimeoutMs = forwardTimeoutMs;
    }

    public JsonObject getJobMetrics(long jobId, String roleFilter, String prefixFilter) {
        String normalizedRole = normalizeRole(roleFilter);
        String normalizedPrefix = normalizePrefix(prefixFilter);

        SeaTunnelServer masterServer = getSeaTunnelServer(true);
        if (masterServer != null) {
            JobDAGInfo jobDAGInfo = masterServer.getCoordinatorService().getJobInfo(jobId);
            JobMetrics jobMetrics = masterServer.getCoordinatorService().getJobMetrics(jobId);
            return buildResponseFromJobMetrics(
                    jobId, jobMetrics, jobDAGInfo, normalizedRole, normalizedPrefix);
        }

        JobDAGInfo jobDAGInfo = forwardGetJobDAGInfo(jobId);
        String jobMetricsJson = forwardGetJobMetricsJson(jobId);
        return buildResponseFromJson(
                jobId, jobMetricsJson, jobDAGInfo, normalizedRole, normalizedPrefix);
    }

    protected InvocationFuture<Object> sendToMaster(Operation operation) {
        if (nodeEngine.getMasterAddress() == null) {
            throw new MasterUnavailableException(
                    "Master node is temporarily unavailable, please retry.");
        }
        return NodeEngineUtil.sendOperationToMasterNode(nodeEngine, operation);
    }

    private Object invokeMasterWithTimeout(Operation operation, long jobId, String actionName) {
        InvocationFuture<Object> future = sendToMaster(operation);
        try {
            return future.get(forwardTimeoutMs, TimeUnit.MILLISECONDS);
        } catch (TimeoutException e) {
            future.cancel(false);
            log.warn(
                    "Timed out after {}ms forwarding {} for job {} to master.",
                    forwardTimeoutMs,
                    actionName,
                    jobId);
            throw new MasterUnavailableException(
                    "Timed out forwarding job metrics request to master, please retry.", e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new MasterUnavailableException(
                    "Interrupted while forwarding job metrics request to master, please retry.", e);
        } catch (ExecutionException | RuntimeException e) {
            throw translateForwardFailure(e, jobId, actionName);
        }
    }

    private RuntimeException translateForwardFailure(Throwable error, long jobId, String action) {
        JobNotFoundException notFound = findJobNotFoundException(error);
        if (notFound != null) {
            return notFound;
        }
        Throwable cause = unwrapCause(error);
        if (isTransientMasterFailure(cause)) {
            log.warn(
                    "Transient master failure forwarding {} for job {}: {}",
                    action,
                    jobId,
                    cause.getMessage());
            return new MasterUnavailableException(
                    "Master node is temporarily unavailable during failover, please retry.", cause);
        }
        if (cause instanceof Error) {
            throw (Error) cause;
        }
        return cause instanceof RuntimeException
                ? (RuntimeException) cause
                : new RuntimeException(cause);
    }

    private String forwardGetJobMetricsJson(long jobId) {
        Object response =
                invokeMasterWithTimeout(new GetJobMetricsOperation(jobId), jobId, "getJobMetrics");
        return response instanceof String ? (String) response : null;
    }

    private JobDAGInfo forwardGetJobDAGInfo(long jobId) {
        Object response =
                invokeMasterWithTimeout(new GetJobInfoOperation(jobId), jobId, "getJobInfo");
        if (response instanceof JobDAGInfo) {
            return (JobDAGInfo) response;
        }
        return response instanceof Data
                ? nodeEngine.getSerializationService().toObject(response)
                : null;
    }

    JsonObject buildResponseFromJobMetrics(
            long jobId,
            JobMetrics jobMetrics,
            JobDAGInfo jobDAGInfo,
            String roleFilter,
            String prefixFilter) {
        if (jobMetrics == null || jobMetrics.getMetrics() == null) {
            return new MetricsAggregator(roleFilter, prefixFilter).toJson(jobId);
        }
        List<ParsedMeasurement> measurements = new ArrayList<>();
        jobMetrics
                .getMetrics()
                .forEach(
                        (metricName, list) -> {
                            if (list == null) {
                                return;
                            }
                            for (Measurement m : list) {
                                Object value = m == null ? null : normalizeNumericValue(m.value());
                                if (value != null) {
                                    measurements.add(
                                            new ParsedMeasurement(
                                                    metricName, value, m.timestamp(), m.getTags()));
                                }
                            }
                        });
        return buildResponse(jobId, measurements, jobDAGInfo, roleFilter, prefixFilter);
    }

    JsonObject buildResponseFromJson(
            long jobId,
            String jobMetricsJson,
            JobDAGInfo jobDAGInfo,
            String roleFilter,
            String prefixFilter) {
        List<ParsedMeasurement> measurements = parseMetricsJson(jobId, jobMetricsJson);
        return buildResponse(jobId, measurements, jobDAGInfo, roleFilter, prefixFilter);
    }

    private List<ParsedMeasurement> parseMetricsJson(long jobId, String jobMetricsJson) {
        if (jobMetricsJson == null || jobMetricsJson.trim().isEmpty()) {
            return Collections.emptyList();
        }
        JsonNode root;
        try {
            root = OBJECT_MAPPER.readTree(jobMetricsJson);
        } catch (Exception e) {
            log.warn("Failed to parse metrics JSON for job {}: {}", jobId, e.getMessage());
            return Collections.emptyList();
        }
        if (root == null || !root.isObject()) {
            return Collections.emptyList();
        }
        List<ParsedMeasurement> measurements = new ArrayList<>();
        Iterator<Map.Entry<String, JsonNode>> fields = root.fields();
        while (fields.hasNext()) {
            Map.Entry<String, JsonNode> entry = fields.next();
            JsonNode items = entry.getValue();
            if (items == null || !items.isArray()) {
                continue;
            }
            for (JsonNode item : items) {
                Object value = extractNumericValue(item.get("value"));
                if (value != null) {
                    long ts = item.has("timestamp") ? item.get("timestamp").asLong(0L) : 0L;
                    measurements.add(
                            new ParsedMeasurement(
                                    entry.getKey(), value, ts, extractTags(item.get("tags"))));
                }
            }
        }
        return measurements;
    }

    private JsonObject buildResponse(
            long jobId,
            List<ParsedMeasurement> allMeasurements,
            JobDAGInfo jobDAGInfo,
            String roleFilter,
            String prefixFilter) {
        MetricsAggregator aggregator = new MetricsAggregator(roleFilter, prefixFilter);
        Map<String, String> taskToConnector = new HashMap<>();
        List<ParsedMeasurement> legacyUntagged = new ArrayList<>();

        for (ParsedMeasurement m : allMeasurements) {
            if (m.hasConnectorScope()) {
                recordTaskMapping(taskToConnector, m);
                aggregator.record(
                        m.tag(MetricTags.CONNECTOR_ROLE),
                        m.tag(MetricTags.CONNECTOR_NAME),
                        resolveSubtask(m),
                        m);
            } else {
                legacyUntagged.add(m);
            }
        }

        if (!legacyUntagged.isEmpty()) {
            LegacyConnectorResolver resolver =
                    new LegacyConnectorResolver(jobDAGInfo, taskToConnector);
            for (ParsedMeasurement m : legacyUntagged) {
                String role = inferBuiltinRole(m.metricName);
                if (role != null) {
                    aggregator.record(role, resolver.resolve(m, role), resolveSubtask(m), m);
                }
            }
        }

        return aggregator.toJson(jobId);
    }

    private static void recordTaskMapping(
            Map<String, String> taskToConnector, ParsedMeasurement m) {
        String taskId = m.tag(MetricTags.TASK_ID);
        if (taskId == null) {
            return;
        }
        String key = m.tag(MetricTags.CONNECTOR_ROLE) + "|" + taskId;
        String connectorName = m.tag(MetricTags.CONNECTOR_NAME);
        String existing = taskToConnector.putIfAbsent(key, connectorName);
        if (existing != null && !existing.equals(connectorName)) {
            // Multiple connectors of the same role share this task; do not guess.
            taskToConnector.put(key, "");
        }
    }

    private static String resolveSubtask(ParsedMeasurement m) {
        String subtaskIndex = m.tag(MetricTags.SUBTASK_INDEX);
        if (subtaskIndex != null && !subtaskIndex.isEmpty()) {
            return subtaskIndex;
        }
        String taskName = m.tag(MetricTags.TASK_NAME);
        if ("SourceSplitEnumeratorTask".equals(taskName)) {
            return SUBTASK_ENUMERATOR;
        }
        if ("SinkAggregatedCommitterTask".equals(taskName)) {
            return SUBTASK_COMMITTER;
        }
        Long taskId = tryParseLong(m.tag(MetricTags.TASK_ID));
        return taskId != null ? String.valueOf(TaskLocation.extractTaskIndex(taskId)) : "0";
    }

    private static String inferBuiltinRole(String metricName) {
        if (metricName.startsWith("Source")
                || metricName.startsWith("TableSource")
                || metricName.startsWith("FlushSignalTotal")
                || metricName.startsWith("FlushSignalQPS")
                || metricName.startsWith("FlushSignalQueue")) {
            return ROLE_SOURCE;
        }
        if (metricName.startsWith("Sink")
                || metricName.startsWith("TableSink")
                || metricName.startsWith("FlushSignalSink")) {
            return ROLE_SINK;
        }
        return null;
    }

    private static String normalizeRole(String roleFilter) {
        if (roleFilter == null || roleFilter.trim().isEmpty()) {
            return null;
        }
        String normalized = roleFilter.trim().toLowerCase(Locale.ROOT);
        if (!ROLE_SOURCE.equals(normalized) && !ROLE_SINK.equals(normalized)) {
            throw new IllegalArgumentException(
                    "Invalid role parameter '" + roleFilter + "', expected 'source' or 'sink'.");
        }
        return normalized;
    }

    private static String normalizePrefix(String prefixFilter) {
        return prefixFilter == null || prefixFilter.trim().isEmpty() ? null : prefixFilter.trim();
    }

    private static int compareSubtasks(String a, String b) {
        if (a.equals(b)) {
            return 0;
        }
        if (SUBTASK_ENUMERATOR.equals(a) || SUBTASK_COMMITTER.equals(b)) {
            return -1;
        }
        if (SUBTASK_ENUMERATOR.equals(b) || SUBTASK_COMMITTER.equals(a)) {
            return 1;
        }
        Integer numA = tryParseInt(a);
        Integer numB = tryParseInt(b);
        return (numA != null && numB != null) ? Integer.compare(numA, numB) : a.compareTo(b);
    }

    private static JobNotFoundException findJobNotFoundException(Throwable t) {
        Throwable curr = t;
        for (int depth = 0; curr != null && depth < 32; depth++, curr = curr.getCause()) {
            if (curr instanceof JobNotFoundException) {
                return (JobNotFoundException) curr;
            }
        }
        return null;
    }

    private static Throwable unwrapCause(Throwable t) {
        Throwable curr = t;
        while (curr != null
                && (curr instanceof ExecutionException || curr instanceof CompletionException)
                && curr.getCause() != null) {
            curr = curr.getCause();
        }
        return curr;
    }

    private static boolean isTransientMasterFailure(Throwable cause) {
        for (Throwable curr = cause; curr != null; curr = curr.getCause()) {
            if (curr instanceof TargetNotMemberException
                    || curr instanceof TargetDisconnectedException
                    || curr instanceof MemberLeftException
                    || curr instanceof CallerNotMemberException
                    || curr instanceof HazelcastInstanceNotActiveException
                    || curr instanceof RetryableHazelcastException) {
                return true;
            }
        }
        return false;
    }

    private static Object normalizeNumericValue(Object raw) {
        if (!(raw instanceof Number)) {
            return null;
        }
        if (raw instanceof Long
                || raw instanceof Integer
                || raw instanceof Short
                || raw instanceof Byte) {
            return ((Number) raw).longValue();
        }
        double d = ((Number) raw).doubleValue();
        return Double.isFinite(d) ? d : null;
    }

    private static Object extractNumericValue(JsonNode node) {
        if (node == null || node.isNull()) {
            return null;
        }
        if (node.isIntegralNumber()) {
            return node.longValue();
        }
        if (node.isFloatingPointNumber()) {
            double d = node.doubleValue();
            return Double.isFinite(d) ? d : null;
        }
        return null;
    }

    private static Map<String, String> extractTags(JsonNode tagsNode) {
        if (tagsNode == null || !tagsNode.isObject()) {
            return null;
        }
        Map<String, String> tags = new HashMap<>();
        Iterator<Map.Entry<String, JsonNode>> fields = tagsNode.fields();
        while (fields.hasNext()) {
            Map.Entry<String, JsonNode> entry = fields.next();
            JsonNode val = entry.getValue();
            if (val != null && !val.isNull()) {
                tags.put(entry.getKey(), val.asText());
            }
        }
        return tags;
    }

    private static Integer tryParseInt(String s) {
        try {
            return Integer.valueOf(s);
        } catch (NumberFormatException e) {
            return null;
        }
    }

    private static Long tryParseLong(String s) {
        if (s == null) {
            return null;
        }
        try {
            return Long.valueOf(s);
        } catch (NumberFormatException e) {
            return null;
        }
    }

    public static final class MasterUnavailableException extends RuntimeException {
        public MasterUnavailableException(String message) {
            super(message);
        }

        public MasterUnavailableException(String message, Throwable cause) {
            super(message, cause);
        }
    }

    /** Encapsulates per-connector / per-subtask metric aggregation and JSON rendering. */
    private static final class MetricsAggregator {
        private final String roleFilter;
        private final String prefixFilter;
        private final Map<String, ConnectorMetrics> sources = new TreeMap<>();
        private final Map<String, ConnectorMetrics> sinks = new TreeMap<>();

        private MetricsAggregator(String roleFilter, String prefixFilter) {
            this.roleFilter = roleFilter;
            this.prefixFilter = prefixFilter;
        }

        private void record(
                String role, String connectorName, String subtask, ParsedMeasurement m) {
            if (!matchesFilters(role, m.metricName)) {
                return;
            }
            Map<String, ConnectorMetrics> roleBucket = ROLE_SOURCE.equals(role) ? sources : sinks;
            roleBucket
                    .computeIfAbsent(connectorName, k -> new ConnectorMetrics())
                    .record(subtask, m.metricName, m.value, m.timestamp);
        }

        private boolean matchesFilters(String role, String metricName) {
            if (roleFilter != null && !roleFilter.equals(role)) {
                return false;
            }
            return prefixFilter == null || metricName.startsWith(prefixFilter);
        }

        private JsonObject toJson(long jobId) {
            JsonObject result = new JsonObject().add("jobId", String.valueOf(jobId));
            if (roleFilter == null || ROLE_SOURCE.equals(roleFilter)) {
                result.add("sources", toJsonArray(sources));
            }
            if (roleFilter == null || ROLE_SINK.equals(roleFilter)) {
                result.add("sinks", toJsonArray(sinks));
            }
            return result;
        }

        private static JsonArray toJsonArray(Map<String, ConnectorMetrics> connectors) {
            JsonArray array = new JsonArray();
            connectors.forEach((name, metrics) -> array.add(metrics.toJson(name)));
            return array;
        }
    }

    private static final class ConnectorMetrics {
        private final Map<String, SubtaskMetrics> subtasks = new LinkedHashMap<>();

        private void record(String subtask, String metricName, Object value, long timestamp) {
            subtasks.computeIfAbsent(subtask, k -> new SubtaskMetrics())
                    .record(metricName, value, timestamp);
        }

        private JsonObject toJson(String connectorName) {
            JsonArray subtasksArray = new JsonArray();
            List<String> sortedSubtasks = new ArrayList<>(subtasks.keySet());
            sortedSubtasks.sort(SUBTASK_COMPARATOR);
            for (String subtask : sortedSubtasks) {
                subtasksArray.add(subtasks.get(subtask).toJson(subtask));
            }
            return new JsonObject().add("name", connectorName).add("subtasks", subtasksArray);
        }
    }

    private static final class SubtaskMetrics {
        private final Map<String, MetricSample> samples = new TreeMap<>();

        private void record(String metricName, Object value, long timestamp) {
            MetricSample existing = samples.get(metricName);
            if (existing == null || timestamp >= existing.timestamp) {
                samples.put(metricName, new MetricSample(value, timestamp));
            }
        }

        private JsonObject toJson(String subtask) {
            JsonObject metricsObj = new JsonObject();
            samples.forEach((name, sample) -> addNumericValue(metricsObj, name, sample.value));
            return new JsonObject().add("subtask", subtask).add("metrics", metricsObj);
        }

        private static void addNumericValue(JsonObject target, String name, Object value) {
            if (value instanceof Long) {
                target.add(name, (Long) value);
            } else if (value instanceof Double) {
                target.add(name, (Double) value);
            } else if (value instanceof Number) {
                target.add(name, ((Number) value).doubleValue());
            }
        }
    }

    private static final class MetricSample {
        private final Object value;
        private final long timestamp;

        private MetricSample(Object value, long timestamp) {
            this.value = value;
            this.timestamp = timestamp;
        }
    }

    /**
     * Best-effort connector name fallback strictly for legacy untagged measurements (historical
     * snapshots captured before scoped connector metric tags were introduced).
     */
    private static final class LegacyConnectorResolver {
        private final Map<Long, VertexInfo> vertexById = new HashMap<>();
        private final Map<String, List<String>> verticesByRole = new HashMap<>();
        private final Map<String, String> taskToConnector;

        private LegacyConnectorResolver(
                JobDAGInfo jobDAGInfo, Map<String, String> taskToConnector) {
            this.taskToConnector = taskToConnector;
            if (jobDAGInfo == null || jobDAGInfo.getVertexInfoMap() == null) {
                return;
            }
            for (VertexInfo v : jobDAGInfo.getVertexInfoMap().values()) {
                vertexById.put(v.getVertexId(), v);
                if (v.getType() == PluginType.SOURCE) {
                    verticesByRole
                            .computeIfAbsent(ROLE_SOURCE, k -> new ArrayList<>())
                            .add(v.getConnectorType());
                } else if (v.getType() == PluginType.SINK) {
                    verticesByRole
                            .computeIfAbsent(ROLE_SINK, k -> new ArrayList<>())
                            .add(v.getConnectorType());
                }
            }
        }

        private String resolve(ParsedMeasurement m, String role) {
            String byVertex = resolveByMetricVertexSuffix(m.metricName);
            if (byVertex != null) {
                return byVertex;
            }
            String taskId = m.tag(MetricTags.TASK_ID);
            if (taskId != null) {
                String known = taskToConnector.get(role + "|" + taskId);
                if (known != null && !known.isEmpty()) {
                    return known;
                }
            }
            String pipelineId = m.tag(MetricTags.PIPELINE_ID);
            String singleInPipeline = findUniquePipelineVertex(role, pipelineId);
            if (singleInPipeline != null) {
                return singleInPipeline;
            }
            List<String> roleVertices = verticesByRole.get(role);
            if (roleVertices != null && roleVertices.size() == 1) {
                return roleVertices.get(0);
            }
            return fallbackSyntheticName(role, pipelineId, taskId);
        }

        private String resolveByMetricVertexSuffix(String metricName) {
            int hashIdx = metricName.indexOf('#');
            if (hashIdx <= 0 || hashIdx >= metricName.length() - 1) {
                return null;
            }
            Long vertexId = tryParseLong(metricName.substring(hashIdx + 1));
            VertexInfo vertex = vertexId == null ? null : vertexById.get(vertexId);
            return vertex == null ? null : vertex.getConnectorType();
        }

        private String findUniquePipelineVertex(String role, String pipelineId) {
            List<String> dagVertices = verticesByRole.get(role);
            if (pipelineId == null || dagVertices == null) {
                return null;
            }
            String prefix = "pipeline-" + pipelineId + " ";
            String match = null;
            for (String name : dagVertices) {
                if (name != null && name.startsWith(prefix)) {
                    if (match != null) {
                        return null;
                    }
                    match = name;
                }
            }
            return match;
        }

        private static String fallbackSyntheticName(String role, String pipelineId, String taskId) {
            String base = pipelineId == null ? role : "pipeline-" + pipelineId + "-" + role;
            return taskId == null ? base : base + "-task-" + taskId;
        }
    }

    private static final class ParsedMeasurement {
        private final String metricName;
        private final Object value;
        private final long timestamp;
        private final Map<String, String> tags;

        private ParsedMeasurement(
                String metricName, Object value, long timestamp, Map<String, String> tags) {
            this.metricName = metricName;
            this.value = value;
            this.timestamp = timestamp;
            this.tags = tags;
        }

        private boolean hasConnectorScope() {
            String role = tag(MetricTags.CONNECTOR_ROLE);
            String name = tag(MetricTags.CONNECTOR_NAME);
            return (ROLE_SOURCE.equals(role) || ROLE_SINK.equals(role))
                    && name != null
                    && !name.isEmpty();
        }

        private String tag(String name) {
            return tags == null ? null : tags.get(name);
        }
    }
}
