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

package org.apache.seatunnel.connectors.seatunnel.cdc.mysql.config;

import org.apache.seatunnel.shade.org.apache.commons.lang3.StringUtils;

import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.configuration.util.ConfigValidator;
import org.apache.seatunnel.api.configuration.util.OptionRule;
import org.apache.seatunnel.api.configuration.util.OptionValidationException;
import org.apache.seatunnel.api.options.ConnectorCommonOptions;
import org.apache.seatunnel.connectors.cdc.base.option.SourceOptions;

import lombok.Getter;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Resolves and validates multi-instance MySQL CDC configurations ({@code instances = [...]}).
 *
 * <p>Each entry in {@code instances} inherits shared top-level defaults (such as {@code username},
 * {@code password}, {@code table-pattern}, {@code startup.mode}, {@code debezium}) and may override
 * any single-instance MySQL CDC option independently.
 */
public final class MySqlMultiInstanceConfig {

    public static final String INSTANCE_ID_KEY = "id";
    private static final String BASE_URL_KEY = "base-url";
    private static final String DATABASE_SERVER_NAME_KEY = "database.server.name";
    private static final String SERVER_NAME_PREFIX = "mysql_binlog_source_";

    private static final List<String> TOP_LEVEL_SPECIFIC_OFFSET_KEYS =
            Arrays.asList(
                    SourceOptions.STARTUP_SPECIFIC_OFFSET_FILE.key(),
                    SourceOptions.STARTUP_SPECIFIC_OFFSET_POS.key(),
                    MySqlIncrementalSourceOptions.STARTUP_SPECIFIC_OFFSET_GTID_SET.key(),
                    MySqlIncrementalSourceOptions.STARTUP_SPECIFIC_OFFSET_SKIP_EVENTS.key(),
                    MySqlIncrementalSourceOptions.STARTUP_SPECIFIC_OFFSET_SKIP_ROWS.key(),
                    SourceOptions.STOP_SPECIFIC_OFFSET_FILE.key(),
                    SourceOptions.STOP_SPECIFIC_OFFSET_POS.key());

    private MySqlMultiInstanceConfig() {}

    public static boolean isMultiInstance(ReadonlyConfig config) {
        return config.getOptional(MySqlIncrementalSourceOptions.INSTANCES).isPresent();
    }

    /**
     * Resolves every entry in {@code instances} into an isolated single-instance {@link
     * ReadonlyConfig} and validates it against the single-instance {@link OptionRule}.
     */
    public static List<InstanceSpec> resolveAndValidate(
            ReadonlyConfig rootConfig, OptionRule singleInstanceRule, String connectorName) {
        List<InstanceSpec> specs = resolve(rootConfig);
        for (InstanceSpec spec : specs) {
            try {
                ConfigValidator.of(spec.getConfig()).validate(singleInstanceRule);
                ConfigValidator.validateUnknownKeys(
                        spec.getConfig(), singleInstanceRule, connectorName);
            } catch (OptionValidationException e) {
                throw new OptionValidationException(
                        "Invalid configuration for MySQL-CDC instance '%s': %s",
                        spec.getInstanceId(), e.getMessage());
            }
        }
        return specs;
    }

    /**
     * Resolves every entry in {@code instances} into an {@link InstanceSpec} with merged defaults
     * and unique Debezium {@code database.server.name}.
     */
    public static List<InstanceSpec> resolve(ReadonlyConfig rootConfig) {
        List<Map<String, Object>> rawInstances =
                rootConfig.get(MySqlIncrementalSourceOptions.INSTANCES);
        if (rawInstances == null || rawInstances.isEmpty()) {
            throw new OptionValidationException(
                    "'%s' must contain at least one MySQL instance configuration.",
                    MySqlIncrementalSourceOptions.INSTANCES.key());
        }

        rejectSchemaChangesEnabled(rootConfig, null);
        rejectTopLevelSpecificOffsets(rootConfig);

        Map<String, Object> rootMap = rootConfig.getSourceMap();
        List<InstanceSpec> specs = new ArrayList<>(rawInstances.size());
        Set<String> seenIds = new HashSet<>();

        for (int index = 0; index < rawInstances.size(); index++) {
            Map<String, Object> rawInstance = rawInstances.get(index);
            if (rawInstance == null || rawInstance.isEmpty()) {
                throw new OptionValidationException(
                        "Entry at index %d of '%s' must not be empty.",
                        index, MySqlIncrementalSourceOptions.INSTANCES.key());
            }

            String instanceId = resolveInstanceId(rawInstance, index);
            if (!seenIds.add(instanceId)) {
                throw new OptionValidationException(
                        "Duplicate instance id '%s' in '%s'. Each instance id must be unique.",
                        instanceId, MySqlIncrementalSourceOptions.INSTANCES.key());
            }

            ReadonlyConfig instanceConfig =
                    mergeInstanceConfig(rootMap, rawInstance, instanceId, index);
            rejectSchemaChangesEnabled(instanceConfig, instanceId);
            specs.add(new InstanceSpec(instanceId, instanceConfig));
        }

        return specs;
    }

    private static String resolveInstanceId(Map<String, Object> rawInstance, int index) {
        if (!rawInstance.containsKey(INSTANCE_ID_KEY)) {
            return "instance-" + index;
        }
        Object idObj = rawInstance.get(INSTANCE_ID_KEY);
        if (idObj == null) {
            throw new OptionValidationException(
                    "Instance '%s' at index %d must not be null.", INSTANCE_ID_KEY, index);
        }
        String id = String.valueOf(idObj).trim();
        if (StringUtils.isBlank(id)) {
            throw new OptionValidationException(
                    "Instance '%s' at index %d must not be blank.", INSTANCE_ID_KEY, index);
        }
        return id;
    }

    @SuppressWarnings("unchecked")
    private static ReadonlyConfig mergeInstanceConfig(
            Map<String, Object> rootMap,
            Map<String, Object> rawInstance,
            String instanceId,
            int index) {
        Map<String, Object> merged = new LinkedHashMap<>(rootMap);
        merged.remove(MySqlIncrementalSourceOptions.INSTANCES.key());
        merged.remove(SourceOptions.URL.key());
        merged.remove(BASE_URL_KEY);

        boolean instanceOverridesTableNames =
                rawInstance.containsKey(ConnectorCommonOptions.TABLE_NAMES.key());
        boolean instanceOverridesTablePattern =
                rawInstance.containsKey(ConnectorCommonOptions.TABLE_PATTERN.key());
        if (instanceOverridesTableNames && !instanceOverridesTablePattern) {
            merged.remove(ConnectorCommonOptions.TABLE_PATTERN.key());
        } else if (instanceOverridesTablePattern && !instanceOverridesTableNames) {
            merged.remove(ConnectorCommonOptions.TABLE_NAMES.key());
        }

        Map<String, Object> mergedDebezium = new LinkedHashMap<>();
        Object rootDbz = rootMap.get(SourceOptions.DEBEZIUM_PROPERTIES.key());
        if (rootDbz instanceof Map) {
            mergedDebezium.putAll((Map<String, Object>) rootDbz);
        }

        for (Map.Entry<String, Object> entry : rawInstance.entrySet()) {
            String key = entry.getKey();
            if (INSTANCE_ID_KEY.equals(key)) {
                continue;
            }
            if (SourceOptions.DEBEZIUM_PROPERTIES.key().equals(key)
                    && entry.getValue() instanceof Map) {
                mergedDebezium.putAll((Map<String, Object>) entry.getValue());
            } else {
                merged.put(key, entry.getValue());
            }
        }

        // Ensure every physical instance gets a distinct Debezium logical server name inside the
        // same JVM so JMX metrics and logs never collide across instances.
        if (!mergedDebezium.containsKey(DATABASE_SERVER_NAME_KEY)) {
            mergedDebezium.put(DATABASE_SERVER_NAME_KEY, buildDefaultServerName(instanceId, index));
        }
        merged.put(SourceOptions.DEBEZIUM_PROPERTIES.key(), mergedDebezium);

        return ReadonlyConfig.fromMap(merged);
    }

    private static void rejectTopLevelSpecificOffsets(ReadonlyConfig rootConfig) {
        Map<String, Object> rootMap = rootConfig.getSourceMap();
        for (String key : TOP_LEVEL_SPECIFIC_OFFSET_KEYS) {
            if (rootMap.containsKey(key)) {
                throw new OptionValidationException(
                        "Top-level '%s' cannot be shared across multiple physical MySQL instances. "
                                + "Configure it inside each entry of '%s' instead.",
                        key, MySqlIncrementalSourceOptions.INSTANCES.key());
            }
        }
    }

    private static void rejectSchemaChangesEnabled(ReadonlyConfig config, String instanceId) {
        boolean enabled =
                config.getOptional(SourceOptions.SCHEMA_CHANGES_ENABLED)
                        .orElseGet(
                                () ->
                                        config.getOptional(SourceOptions.DEBEZIUM_PROPERTIES)
                                                .map(
                                                        props ->
                                                                props.get(
                                                                        MySqlSourceConfigFactory
                                                                                .SCHEMA_CHANGE_KEY))
                                                .map(Boolean::parseBoolean)
                                                .orElse(false));
        if (enabled) {
            String scope =
                    instanceId == null
                            ? "top-level configuration"
                            : "instance '" + instanceId + "'";
            throw new OptionValidationException(
                    "Multi-instance MySQL-CDC does not support 'schema-changes.enabled = true' "
                            + "(found in %s), because DDL statements execute asynchronously across "
                            + "physical MySQL instances.",
                    scope);
        }
    }

    public static String buildDefaultServerName(String instanceId, int index) {
        String sanitized = instanceId.replaceAll("[^A-Za-z0-9_]", "_");
        return SERVER_NAME_PREFIX + index + "_" + sanitized;
    }

    @Getter
    public static final class InstanceSpec {
        private final String instanceId;
        private final ReadonlyConfig config;

        public InstanceSpec(String instanceId, ReadonlyConfig config) {
            this.instanceId = instanceId;
            this.config = config;
        }
    }
}
