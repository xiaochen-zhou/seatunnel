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
import org.apache.seatunnel.api.common.metrics.MetricTags;
import org.apache.seatunnel.common.constants.PluginType;
import org.apache.seatunnel.engine.core.job.JobDAGInfo;
import org.apache.seatunnel.engine.core.job.VertexInfo;
import org.apache.seatunnel.engine.server.SeaTunnelServer;
import org.apache.seatunnel.engine.server.operation.GetJobInfoOperation;
import org.apache.seatunnel.engine.server.operation.GetJobMetricsOperation;
import org.apache.seatunnel.engine.server.utils.NodeEngineUtil;

import com.hazelcast.internal.json.JsonArray;
import com.hazelcast.internal.json.JsonObject;
import com.hazelcast.internal.serialization.Data;
import com.hazelcast.spi.impl.NodeEngineImpl;
import lombok.extern.slf4j.Slf4j;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;

@Slf4j
public class JobMetricsRestService extends BaseService {

    private static final String ROLE_SOURCE = "source";
    private static final String ROLE_SINK = "sink";
    private static final String SUBTASK_ENUMERATOR = "enumerator";
    private static final String SUBTASK_COMMITTER = "committer";
    private static final long TASK_GROUP_FACTOR = 10000L;
    private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper();

    private static final Comparator<String> SUBTASK_COMPARATOR =
            (a, b) -> {
                if (a.equals(b)) {
                    return 0;
                }
                if (SUBTASK_ENUMERATOR.equals(a)) {
                    return -1;
                }
                if (SUBTASK_ENUMERATOR.equals(b)) {
                    return 1;
                }
                if (SUBTASK_COMMITTER.equals(a)) {
                    return 1;
                }
                if (SUBTASK_COMMITTER.equals(b)) {
                    return -1;
                }
                Integer numA = tryParseInt(a);
                Integer numB = tryParseInt(b);
                if (numA != null && numB != null) {
                    return Integer.compare(numA, numB);
                }
                return a.compareTo(b);
            };

    public JobMetricsRestService(NodeEngineImpl nodeEngine) {
        super(nodeEngine);
    }

    public JsonObject getJobMetrics(long jobId, String roleFilter, String prefixFilter) {
        String normalizedRole = normalizeRole(roleFilter);
        String normalizedPrefix =
                prefixFilter == null || prefixFilter.trim().isEmpty() ? null : prefixFilter.trim();

        String jobMetricsJson = fetchJobMetricsJson(jobId);
        JobDAGInfo jobDAGInfo = fetchJobDAGInfo(jobId);
        return buildResponse(jobId, jobMetricsJson, jobDAGInfo, normalizedRole, normalizedPrefix);
    }

    protected String fetchJobMetricsJson(long jobId) {
        SeaTunnelServer masterServer = getSeaTunnelServer(true);
        if (masterServer != null) {
            JobMetrics jobMetrics = masterServer.getCoordinatorService().getJobMetrics(jobId);
            return jobMetrics == null ? null : jobMetrics.toJsonString();
        }
        if (nodeEngine.getMasterAddress() == null) {
            return null;
        }
        Object response =
                NodeEngineUtil.sendOperationToMasterNode(
                                nodeEngine, new GetJobMetricsOperation(jobId))
                        .join();
        return response instanceof String ? (String) response : null;
    }

    protected JobDAGInfo fetchJobDAGInfo(long jobId) {
        try {
            SeaTunnelServer masterServer = getSeaTunnelServer(true);
            if (masterServer != null) {
                return masterServer.getCoordinatorService().getJobInfo(jobId);
            }
            if (nodeEngine.getMasterAddress() == null) {
                return null;
            }
            Object response =
                    NodeEngineUtil.sendOperationToMasterNode(
                                    nodeEngine, new GetJobInfoOperation(jobId))
                            .join();
            if (response instanceof JobDAGInfo) {
                return (JobDAGInfo) response;
            }
            if (response instanceof Data) {
                return nodeEngine.getSerializationService().toObject(response);
            }
        } catch (Throwable t) {
            log.debug("Failed to fetch JobDAGInfo for job {}: {}", jobId, t.getMessage());
        }
        return null;
    }

    JsonObject buildResponse(
            long jobId,
            String jobMetricsJson,
            JobDAGInfo jobDAGInfo,
            String roleFilter,
            String prefixFilter) {
        JsonObject result = new JsonObject().add("jobId", String.valueOf(jobId));
        Map<String, Map<String, Map<String, Object>>> sources = new TreeMap<>();
        Map<String, Map<String, Map<String, Object>>> sinks = new TreeMap<>();

        if (jobMetricsJson == null || jobMetricsJson.trim().isEmpty()) {
            appendConnectors(result, roleFilter, sources, sinks);
            return result;
        }

        JsonNode root;
        try {
            root = OBJECT_MAPPER.readTree(jobMetricsJson);
        } catch (Exception e) {
            log.warn("Failed to parse metrics JSON for job {}: {}", jobId, e.getMessage());
            appendConnectors(result, roleFilter, sources, sinks);
            return result;
        }
        if (root == null || !root.isObject()) {
            appendConnectors(result, roleFilter, sources, sinks);
            return result;
        }

        List<ParsedMeasurement> scopedMeasurements = new ArrayList<>();
        List<ParsedMeasurement> builtinMeasurements = new ArrayList<>();

        Iterator<Map.Entry<String, JsonNode>> fields = root.fields();
        while (fields.hasNext()) {
            Map.Entry<String, JsonNode> entry = fields.next();
            String metricName = entry.getKey();
            JsonNode items = entry.getValue();
            if (items == null || !items.isArray()) {
                continue;
            }
            for (JsonNode item : items) {
                JsonNode tags = item.get("tags");
                Object value = extractNumericValue(item.get("value"));
                if (value == null) {
                    continue;
                }
                long timestamp = item.has("timestamp") ? item.get("timestamp").asLong(0L) : 0L;
                ParsedMeasurement measurement =
                        new ParsedMeasurement(metricName, value, timestamp, tags);
                String taggedRole = measurement.tag(MetricTags.CONNECTOR_ROLE);
                String taggedName = measurement.tag(MetricTags.CONNECTOR_NAME);
                if ((ROLE_SOURCE.equals(taggedRole) || ROLE_SINK.equals(taggedRole))
                        && taggedName != null
                        && !taggedName.isEmpty()) {
                    scopedMeasurements.add(measurement);
                } else {
                    builtinMeasurements.add(measurement);
                }
            }
        }

        // Track taskID -> connectorName and pipeline -> connectorNames from scoped connector
        // metrics
        Map<String, String> taskToConnectorName = new HashMap<>();
        Map<String, Set<String>> pipelineRoleConnectors = new HashMap<>();
        Map<String, Long> latestTimestamps = new HashMap<>();

        for (ParsedMeasurement m : scopedMeasurements) {
            String role = m.tag(MetricTags.CONNECTOR_ROLE);
            String connectorName = m.tag(MetricTags.CONNECTOR_NAME);
            String subtask = resolveSubtask(m);
            String pipelineId = m.tag(MetricTags.PIPELINE_ID);
            String taskId = m.tag(MetricTags.TASK_ID);
            if (taskId != null) {
                taskToConnectorName.put(role + "|" + taskId, connectorName);
            }
            if (pipelineId != null) {
                pipelineRoleConnectors
                        .computeIfAbsent(role + "|" + pipelineId, k -> new LinkedHashSet<>())
                        .add(connectorName);
            }
            if (matchesFilters(role, m.metricName, roleFilter, prefixFilter)) {
                recordMetric(
                        ROLE_SOURCE.equals(role) ? sources : sinks,
                        connectorName,
                        subtask,
                        m.metricName,
                        m.value,
                        m.timestamp,
                        latestTimestamps,
                        role);
            }
        }

        Map<Long, VertexInfo> vertexById = new HashMap<>();
        Map<String, List<String>> dagVerticesByRole = new HashMap<>();
        if (jobDAGInfo != null && jobDAGInfo.getVertexInfoMap() != null) {
            for (VertexInfo vertexInfo : jobDAGInfo.getVertexInfoMap().values()) {
                vertexById.put(vertexInfo.getVertexId(), vertexInfo);
                if (vertexInfo.getType() == PluginType.SOURCE) {
                    dagVerticesByRole
                            .computeIfAbsent(ROLE_SOURCE, k -> new ArrayList<>())
                            .add(vertexInfo.getConnectorType());
                } else if (vertexInfo.getType() == PluginType.SINK) {
                    dagVerticesByRole
                            .computeIfAbsent(ROLE_SINK, k -> new ArrayList<>())
                            .add(vertexInfo.getConnectorType());
                }
            }
        }

        for (ParsedMeasurement m : builtinMeasurements) {
            String role = inferBuiltinRole(m.metricName);
            if (role == null || !matchesFilters(role, m.metricName, roleFilter, prefixFilter)) {
                continue;
            }
            String connectorName =
                    resolveBuiltinConnectorName(
                            m,
                            role,
                            taskToConnectorName,
                            pipelineRoleConnectors,
                            vertexById,
                            dagVerticesByRole);
            String subtask = resolveSubtask(m);
            recordMetric(
                    ROLE_SOURCE.equals(role) ? sources : sinks,
                    connectorName,
                    subtask,
                    m.metricName,
                    m.value,
                    m.timestamp,
                    latestTimestamps,
                    role);
        }

        appendConnectors(result, roleFilter, sources, sinks);
        return result;
    }

    private void appendConnectors(
            JsonObject result,
            String roleFilter,
            Map<String, Map<String, Map<String, Object>>> sources,
            Map<String, Map<String, Map<String, Object>>> sinks) {
        if (roleFilter == null || ROLE_SOURCE.equals(roleFilter)) {
            result.add("sources", connectorsToJson(sources));
        }
        if (roleFilter == null || ROLE_SINK.equals(roleFilter)) {
            result.add("sinks", connectorsToJson(sinks));
        }
    }

    private JsonArray connectorsToJson(Map<String, Map<String, Map<String, Object>>> connectors) {
        JsonArray array = new JsonArray();
        for (Map.Entry<String, Map<String, Map<String, Object>>> entry : connectors.entrySet()) {
            JsonObject connectorObj = new JsonObject().add("name", entry.getKey());
            JsonArray subtasksArray = new JsonArray();
            List<String> sortedSubtasks = new ArrayList<>(entry.getValue().keySet());
            sortedSubtasks.sort(SUBTASK_COMPARATOR);
            for (String subtask : sortedSubtasks) {
                JsonObject subtaskObj = new JsonObject().add("subtask", subtask);
                JsonObject metricsObj = new JsonObject();
                for (Map.Entry<String, Object> metricEntry :
                        entry.getValue().get(subtask).entrySet()) {
                    addNumericValue(metricsObj, metricEntry.getKey(), metricEntry.getValue());
                }
                subtaskObj.add("metrics", metricsObj);
                subtasksArray.add(subtaskObj);
            }
            connectorObj.add("subtasks", subtasksArray);
            array.add(connectorObj);
        }
        return array;
    }

    private static void recordMetric(
            Map<String, Map<String, Map<String, Object>>> target,
            String connectorName,
            String subtask,
            String metricName,
            Object value,
            long timestamp,
            Map<String, Long> latestTimestamps,
            String role) {
        String key = role + "|" + connectorName + "|" + subtask + "|" + metricName;
        Long prevTs = latestTimestamps.get(key);
        if (prevTs != null && timestamp < prevTs) {
            return;
        }
        latestTimestamps.put(key, timestamp);
        target.computeIfAbsent(connectorName, k -> new LinkedHashMap<>())
                .computeIfAbsent(subtask, k -> new TreeMap<>())
                .put(metricName, value);
    }

    private static String resolveBuiltinConnectorName(
            ParsedMeasurement m,
            String role,
            Map<String, String> taskToConnectorName,
            Map<String, Set<String>> pipelineRoleConnectors,
            Map<Long, VertexInfo> vertexById,
            Map<String, List<String>> dagVerticesByRole) {
        int hashIdx = m.metricName.indexOf('#');
        if (hashIdx > 0 && hashIdx < m.metricName.length() - 1) {
            Long vertexId = tryParseLong(m.metricName.substring(hashIdx + 1));
            if (vertexId != null && vertexById.containsKey(vertexId)) {
                return vertexById.get(vertexId).getConnectorType();
            }
        }
        String taskId = m.tag(MetricTags.TASK_ID);
        if (taskId != null) {
            String known = taskToConnectorName.get(role + "|" + taskId);
            if (known != null) {
                return known;
            }
        }
        String pipelineId = m.tag(MetricTags.PIPELINE_ID);
        if (pipelineId != null) {
            Set<String> candidates = pipelineRoleConnectors.get(role + "|" + pipelineId);
            if (candidates != null && candidates.size() == 1) {
                return candidates.iterator().next();
            }
            List<String> dagVertices = dagVerticesByRole.get(role);
            if (dagVertices != null) {
                String pipelinePrefix = "pipeline-" + pipelineId + " ";
                List<String> matched = new ArrayList<>();
                for (String name : dagVertices) {
                    if (name != null && name.startsWith(pipelinePrefix)) {
                        matched.add(name);
                    }
                }
                if (matched.size() == 1) {
                    return matched.get(0);
                }
            }
        }
        List<String> allRoleVertices = dagVerticesByRole.get(role);
        if (allRoleVertices != null && allRoleVertices.size() == 1) {
            return allRoleVertices.get(0);
        }
        return pipelineId == null ? role : "pipeline-" + pipelineId + "-" + role;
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
        String taskIdStr = m.tag(MetricTags.TASK_ID);
        Long taskId = tryParseLong(taskIdStr);
        if (taskId != null) {
            return String.valueOf(Math.floorMod(taskId, TASK_GROUP_FACTOR));
        }
        return "0";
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

    private static boolean matchesFilters(
            String role, String metricName, String roleFilter, String prefixFilter) {
        if (roleFilter != null && !roleFilter.equals(role)) {
            return false;
        }
        return prefixFilter == null || metricName.startsWith(prefixFilter);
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

    private static Object extractNumericValue(JsonNode valueNode) {
        if (valueNode == null || valueNode.isNull()) {
            return null;
        }
        if (valueNode.isIntegralNumber()) {
            return valueNode.longValue();
        }
        if (valueNode.isFloatingPointNumber()) {
            return valueNode.doubleValue();
        }
        return null;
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

    private static final class ParsedMeasurement {
        private final String metricName;
        private final Object value;
        private final long timestamp;
        private final JsonNode tags;

        private ParsedMeasurement(String metricName, Object value, long timestamp, JsonNode tags) {
            this.metricName = metricName;
            this.value = value;
            this.timestamp = timestamp;
            this.tags = tags;
        }

        private String tag(String name) {
            if (tags == null || !tags.has(name)) {
                return null;
            }
            JsonNode node = tags.get(name);
            return node == null || node.isNull() ? null : node.asText();
        }
    }
}
