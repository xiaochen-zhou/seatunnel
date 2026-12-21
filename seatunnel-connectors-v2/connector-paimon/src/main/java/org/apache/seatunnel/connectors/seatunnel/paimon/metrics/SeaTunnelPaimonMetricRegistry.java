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

package org.apache.seatunnel.connectors.seatunnel.paimon.metrics;

import org.apache.seatunnel.api.common.metrics.MetricsContext;

import org.apache.paimon.metrics.Counter;
import org.apache.paimon.metrics.DescriptiveStatisticsHistogram;
import org.apache.paimon.metrics.Gauge;
import org.apache.paimon.metrics.Histogram;
import org.apache.paimon.metrics.Metric;
import org.apache.paimon.metrics.MetricGroup;
import org.apache.paimon.metrics.MetricGroupImpl;
import org.apache.paimon.metrics.MetricRegistry;

import lombok.extern.slf4j.Slf4j;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Bridges Paimon's {@link MetricRegistry} into SeaTunnel's {@link MetricsContext} so all Paimon
 * runtime metrics (such as compaction, writer buffer, commit, and scan metrics) are exposed through
 * SeaTunnel without hardcoding a metric allowlist.
 */
@Slf4j
public class SeaTunnelPaimonMetricRegistry extends MetricRegistry {

    private static final String PREFIX = "paimon.";
    private static final String TABLE_VARIABLE = "table";

    private final MetricsContext metricsContext;
    private final String tableScope;
    private final boolean unregisterOnGroupClose;
    private final Set<String> registeredMetricNames = ConcurrentHashMap.newKeySet();

    public SeaTunnelPaimonMetricRegistry(
            MetricsContext metricsContext, String tableScope, boolean unregisterOnGroupClose) {
        this.metricsContext = metricsContext;
        this.tableScope = tableScope;
        this.unregisterOnGroupClose = unregisterOnGroupClose;
    }

    @Override
    protected MetricGroup createMetricGroup(String groupName, Map<String, String> variables) {
        if (metricsContext == null) {
            return new MetricGroupImpl(groupName, variables);
        }
        String resolvedTable =
                tableScope != null && !tableScope.isEmpty()
                        ? tableScope
                        : (variables == null ? null : variables.get(TABLE_VARIABLE));
        return new SeaTunnelPaimonMetricGroup(groupName, variables, resolvedTable);
    }

    public void close() {
        if (metricsContext == null) {
            return;
        }
        for (String metricName : registeredMetricNames) {
            metricsContext.unregister(metricName);
        }
        registeredMetricNames.clear();
    }

    private String formatMetricName(String groupName, String metricName, String resolvedTable) {
        String base =
                (groupName == null || groupName.isEmpty())
                        ? PREFIX + metricName
                        : PREFIX + groupName + "." + metricName;
        if (resolvedTable == null || resolvedTable.isEmpty()) {
            return base;
        }
        return base + "#" + resolvedTable;
    }

    private final class SeaTunnelPaimonMetricGroup implements MetricGroup {

        private final String groupName;
        private final Map<String, String> variables;
        private final String resolvedTable;
        private final Map<String, Metric> paimonMetrics = new ConcurrentHashMap<>();
        private final Set<String> groupRegisteredNames = ConcurrentHashMap.newKeySet();

        private SeaTunnelPaimonMetricGroup(
                String groupName, Map<String, String> variables, String resolvedTable) {
            this.groupName = groupName;
            this.variables =
                    variables == null
                            ? Collections.emptyMap()
                            : Collections.unmodifiableMap(new LinkedHashMap<>(variables));
            this.resolvedTable = resolvedTable;
        }

        @Override
        public Counter counter(String name) {
            String fullName = formatMetricName(groupName, name, resolvedTable);
            org.apache.seatunnel.api.common.metrics.Counter stCounter =
                    metricsContext.counter(fullName);
            track(fullName);
            Counter bridge =
                    new Counter() {
                        @Override
                        public void inc() {
                            stCounter.inc();
                        }

                        @Override
                        public void inc(long n) {
                            stCounter.inc(n);
                        }

                        @Override
                        public void dec() {
                            stCounter.dec();
                        }

                        @Override
                        public void dec(long n) {
                            stCounter.dec(n);
                        }

                        @Override
                        public long getCount() {
                            return stCounter.getCount();
                        }
                    };
            paimonMetrics.put(name, bridge);
            return bridge;
        }

        @Override
        public <T> Gauge<T> gauge(String name, Gauge<T> gauge) {
            if (gauge == null) {
                return null;
            }
            String fullName = formatMetricName(groupName, name, resolvedTable);
            AtomicBoolean loggedNonNumeric = new AtomicBoolean(false);
            metricsContext.gauge(
                    fullName,
                    () -> {
                        T value = gauge.getValue();
                        if (value == null) {
                            return null;
                        }
                        if (value instanceof Number) {
                            return (Number) value;
                        }
                        if (loggedNonNumeric.compareAndSet(false, true)) {
                            log.debug(
                                    "Skipping non-numeric Paimon gauge '{}' of type {}",
                                    fullName,
                                    value.getClass().getName());
                        }
                        return null;
                    });
            track(fullName);
            paimonMetrics.put(name, gauge);
            return gauge;
        }

        @Override
        public Histogram histogram(String name, int windowSize) {
            Histogram histogram = new DescriptiveStatisticsHistogram(windowSize);
            String countName = formatMetricName(groupName, name + ".count", resolvedTable);
            String meanName = formatMetricName(groupName, name + ".mean", resolvedTable);
            String maxName = formatMetricName(groupName, name + ".max", resolvedTable);
            String p99Name = formatMetricName(groupName, name + ".p99", resolvedTable);
            metricsContext.gauge(countName, histogram::getCount);
            metricsContext.gauge(meanName, () -> histogram.getStatistics().getMean());
            metricsContext.gauge(maxName, () -> histogram.getStatistics().getMax());
            metricsContext.gauge(p99Name, () -> histogram.getStatistics().getQuantile(0.99));
            track(countName);
            track(meanName);
            track(maxName);
            track(p99Name);
            paimonMetrics.put(name, histogram);
            return histogram;
        }

        @Override
        public Map<String, String> getAllVariables() {
            return variables;
        }

        @Override
        public String getGroupName() {
            return groupName;
        }

        @Override
        public Map<String, Metric> getMetrics() {
            return Collections.unmodifiableMap(paimonMetrics);
        }

        @Override
        public void close() {
            if (!unregisterOnGroupClose) {
                return;
            }
            for (String fullName : groupRegisteredNames) {
                metricsContext.unregister(fullName);
                registeredMetricNames.remove(fullName);
            }
            groupRegisteredNames.clear();
        }

        private void track(String fullName) {
            groupRegisteredNames.add(fullName);
            registeredMetricNames.add(fullName);
        }
    }
}
