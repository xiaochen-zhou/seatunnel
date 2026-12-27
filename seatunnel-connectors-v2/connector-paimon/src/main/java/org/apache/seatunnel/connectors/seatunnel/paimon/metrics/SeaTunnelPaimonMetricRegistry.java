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
import org.apache.paimon.metrics.Gauge;
import org.apache.paimon.metrics.Histogram;
import org.apache.paimon.metrics.HistogramStatistics;
import org.apache.paimon.metrics.Metric;
import org.apache.paimon.metrics.MetricGroup;
import org.apache.paimon.metrics.MetricGroupImpl;
import org.apache.paimon.metrics.MetricRegistry;

import java.util.Collections;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/** Thin SPI adapter bridging Paimon's {@link MetricRegistry} into {@link MetricsContext.Scope}. */
public class SeaTunnelPaimonMetricRegistry extends MetricRegistry {

    private static final String PREFIX = "paimon";
    private static final String TABLE_VARIABLE = "table";

    private final MetricsContext metricsContext;
    private final String tableScope;
    private final Set<MetricsContext.Scope> openScopes = ConcurrentHashMap.newKeySet();

    public SeaTunnelPaimonMetricRegistry(MetricsContext metricsContext, String tableScope) {
        this.metricsContext = metricsContext;
        this.tableScope = tableScope;
    }

    @Override
    protected MetricGroup createMetricGroup(String groupName, Map<String, String> variables) {
        if (metricsContext == null) {
            return new MetricGroupImpl(groupName, variables);
        }
        String prefix =
                (groupName == null || groupName.isEmpty()) ? PREFIX : PREFIX + "." + groupName;
        String scope =
                (tableScope != null && !tableScope.isEmpty())
                        ? tableScope
                        : (variables == null ? null : variables.get(TABLE_VARIABLE));
        MetricsContext.Scope metricScope = metricsContext.scope(prefix, scope);
        openScopes.add(metricScope);
        return new SeaTunnelPaimonMetricGroup(groupName, variables, metricScope);
    }

    public void close() {
        openScopes.forEach(MetricsContext.Scope::close);
        openScopes.clear();
    }

    private final class SeaTunnelPaimonMetricGroup implements MetricGroup {
        private final String groupName;
        private final Map<String, String> variables;
        private final MetricsContext.Scope scope;

        private SeaTunnelPaimonMetricGroup(
                String groupName, Map<String, String> variables, MetricsContext.Scope scope) {
            this.groupName = groupName;
            this.variables = variables == null ? Collections.emptyMap() : variables;
            this.scope = scope;
        }

        @Override
        public Counter counter(String name) {
            return new CounterAdapter(scope.counter(name));
        }

        @Override
        public <T> Gauge<T> gauge(String name, Gauge<T> gauge) {
            if (gauge == null) {
                return null;
            }
            scope.gauge(
                    name,
                    () -> {
                        T value = gauge.getValue();
                        return value instanceof Number ? (Number) value : null;
                    });
            return gauge;
        }

        @Override
        public Histogram histogram(String name, int windowSize) {
            return new HistogramAdapter(scope.histogram(name, windowSize));
        }

        @Override
        public void close() {
            openScopes.remove(scope);
            scope.close();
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
            return Collections.emptyMap();
        }
    }

    private static final class CounterAdapter implements Counter {
        private final org.apache.seatunnel.api.common.metrics.Counter delegate;

        private CounterAdapter(org.apache.seatunnel.api.common.metrics.Counter delegate) {
            this.delegate = delegate;
        }

        @Override
        public void inc() {
            delegate.inc();
        }

        @Override
        public void inc(long n) {
            delegate.inc(n);
        }

        @Override
        public void dec() {
            delegate.dec();
        }

        @Override
        public void dec(long n) {
            delegate.dec(n);
        }

        @Override
        public long getCount() {
            return delegate.getCount();
        }
    }

    private static final class HistogramAdapter implements Histogram {
        private final org.apache.seatunnel.api.common.metrics.Histogram delegate;

        private HistogramAdapter(org.apache.seatunnel.api.common.metrics.Histogram delegate) {
            this.delegate = delegate;
        }

        @Override
        public void update(long value) {
            delegate.update(value);
        }

        @Override
        public long getCount() {
            return delegate.getCount();
        }

        @Override
        public HistogramStatistics getStatistics() {
            throw new UnsupportedOperationException();
        }
    }
}
