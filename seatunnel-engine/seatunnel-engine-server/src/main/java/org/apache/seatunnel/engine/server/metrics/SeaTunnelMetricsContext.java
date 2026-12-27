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

package org.apache.seatunnel.engine.server.metrics;

import org.apache.seatunnel.api.common.metrics.AbstractMetricsContext;
import org.apache.seatunnel.api.common.metrics.Counter;
import org.apache.seatunnel.api.common.metrics.Meter;
import org.apache.seatunnel.api.common.metrics.MetricTags;
import org.apache.seatunnel.api.common.metrics.Unit;
import org.apache.seatunnel.common.utils.SeaTunnelException;

import com.hazelcast.internal.metrics.DynamicMetricsProvider;
import com.hazelcast.internal.metrics.MetricDescriptor;
import com.hazelcast.internal.metrics.MetricsCollectionContext;
import com.hazelcast.internal.metrics.ProbeLevel;
import com.hazelcast.internal.metrics.ProbeUnit;
import lombok.AllArgsConstructor;
import lombok.EqualsAndHashCode;
import lombok.extern.slf4j.Slf4j;

import java.io.IOException;
import java.io.ObjectInputStream;
import java.io.Serializable;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAccumulator;
import java.util.concurrent.atomic.LongAdder;

@Slf4j
public class SeaTunnelMetricsContext extends AbstractMetricsContext
        implements DynamicMetricsProvider {

    private static final long serialVersionUID = -480930666083249041L;
    private static final long GAUGE_WARN_INTERVAL_MS = 60_000L;
    private static final BigInteger MIN_LONG_BIG_INT = BigInteger.valueOf(Long.MIN_VALUE);
    private static final BigInteger MAX_LONG_BIG_INT = BigInteger.valueOf(Long.MAX_VALUE);
    private static final BigDecimal MIN_LONG_BIG_DEC = BigDecimal.valueOf(Long.MIN_VALUE);
    private static final BigDecimal MAX_LONG_BIG_DEC = BigDecimal.valueOf(Long.MAX_VALUE);

    /**
     * Connector-scoped child metric contexts persisted alongside the parent task's {@link
     * SeaTunnelMetricsContext} so connector counters and meters survive pipeline failover/restore
     * while carrying stable connector tags during scrape.
     */
    private Map<ConnectorMetricScope, SeaTunnelMetricsContext> scopedContexts =
            new ConcurrentHashMap<>();

    private transient AtomicLong lastWarnMs = new AtomicLong(0L);

    public SeaTunnelMetricsContext scoped(
            String connectorRole, String connectorName, String subtaskIndex) {
        Objects.requireNonNull(connectorRole, "connectorRole");
        Objects.requireNonNull(connectorName, "connectorName");
        Objects.requireNonNull(subtaskIndex, "subtaskIndex");
        return scopedContexts.computeIfAbsent(
                new ConnectorMetricScope(connectorRole, connectorName, subtaskIndex),
                k -> new SeaTunnelMetricsContext());
    }

    @Override
    public void provideDynamicMetrics(MetricDescriptor tagger, MetricsCollectionContext context) {
        collectStaticMetrics(tagger, context);
        collectGauges(tagger, context);
        collectScopedContexts(tagger, context);
    }

    private void collectStaticMetrics(MetricDescriptor tagger, MetricsCollectionContext context) {
        metrics.forEach(
                (name, metric) -> {
                    ProbeUnit unit = toProbeUnit(metric.unit());
                    if (metric instanceof Counter) {
                        context.collect(
                                tagger.copy(),
                                name,
                                ProbeLevel.INFO,
                                unit,
                                ((Counter) metric).getCount());
                    } else if (metric instanceof Meter) {
                        context.collect(
                                tagger.copy(),
                                name,
                                ProbeLevel.INFO,
                                unit,
                                ((Meter) metric).getRate());
                    } else {
                        throw new SeaTunnelException(
                                "The value of Metric does not support "
                                        + metric.getClass().getSimpleName()
                                        + " data type");
                    }
                });
    }

    private void collectGauges(MetricDescriptor tagger, MetricsCollectionContext context) {
        getGauges()
                .forEach(
                        (name, gauge) -> {
                            Number value = evaluateGauge(name, gauge);
                            if (value != null) {
                                collectGaugeSample(
                                        tagger, name, toProbeUnit(gauge.unit()), value, context);
                            }
                        });
    }

    private void collectScopedContexts(MetricDescriptor tagger, MetricsCollectionContext context) {
        scopedContexts.forEach(
                (scope, child) -> {
                    MetricDescriptor scopedTagger =
                            tagger.copy()
                                    .withTag(MetricTags.CONNECTOR_ROLE, scope.role)
                                    .withTag(MetricTags.CONNECTOR_NAME, scope.name)
                                    .withTag(MetricTags.SUBTASK_INDEX, scope.subtaskIndex);
                    child.provideDynamicMetrics(scopedTagger, context);
                });
    }

    private Number evaluateGauge(
            String name, org.apache.seatunnel.api.common.metrics.Gauge<?> gauge) {
        try {
            return gauge.getValue();
        } catch (Throwable t) {
            if (shouldWarn()) {
                log.warn("Failed to evaluate gauge metric '{}', skipping sample.", name, t);
            } else {
                log.debug("Failed to evaluate gauge metric '{}', skipping sample.", name, t);
            }
            return null;
        }
    }

    private void collectGaugeSample(
            MetricDescriptor tagger,
            String name,
            ProbeUnit unit,
            Number value,
            MetricsCollectionContext context) {
        if (isExactLongType(value)) {
            context.collect(tagger.copy(), name, ProbeLevel.INFO, unit, value.longValue());
            return;
        }
        if (value instanceof BigInteger) {
            collectBigInteger(tagger, name, unit, (BigInteger) value, context);
            return;
        }
        if (value instanceof BigDecimal) {
            collectBigDecimal(tagger, name, unit, (BigDecimal) value, context);
            return;
        }
        collectFiniteDouble(tagger, name, unit, value.doubleValue(), context);
    }

    private void collectBigInteger(
            MetricDescriptor tagger,
            String name,
            ProbeUnit unit,
            BigInteger value,
            MetricsCollectionContext context) {
        if (value.compareTo(MIN_LONG_BIG_INT) < 0 || value.compareTo(MAX_LONG_BIG_INT) > 0) {
            warnOutOfRange(name, value, "exceeds signed 64-bit integer range");
            return;
        }
        context.collect(tagger.copy(), name, ProbeLevel.INFO, unit, value.longValueExact());
    }

    private void collectBigDecimal(
            MetricDescriptor tagger,
            String name,
            ProbeUnit unit,
            BigDecimal value,
            MetricsCollectionContext context) {
        if (value.stripTrailingZeros().scale() <= 0
                && value.compareTo(MIN_LONG_BIG_DEC) >= 0
                && value.compareTo(MAX_LONG_BIG_DEC) <= 0) {
            context.collect(tagger.copy(), name, ProbeLevel.INFO, unit, value.longValueExact());
            return;
        }
        double asDouble = value.doubleValue();
        if (!Double.isFinite(asDouble)) {
            warnOutOfRange(name, value, "is non-finite when converted to double");
            return;
        }
        context.collect(tagger.copy(), name, ProbeLevel.INFO, unit, asDouble);
    }

    private void collectFiniteDouble(
            MetricDescriptor tagger,
            String name,
            ProbeUnit unit,
            double value,
            MetricsCollectionContext context) {
        if (!Double.isFinite(value)) {
            log.debug("Skipping non-finite gauge metric '{}' value: {}", name, value);
            return;
        }
        context.collect(tagger.copy(), name, ProbeLevel.INFO, unit, value);
    }

    private static boolean isExactLongType(Number value) {
        return value instanceof Long
                || value instanceof Integer
                || value instanceof Short
                || value instanceof Byte
                || value instanceof AtomicLong
                || value instanceof AtomicInteger
                || value instanceof LongAdder
                || value instanceof LongAccumulator;
    }

    private void warnOutOfRange(String name, Number value, String reason) {
        if (shouldWarn()) {
            log.warn(
                    "Skipping gauge metric '{}' because value '{}' ({}) {}.",
                    name,
                    value,
                    value.getClass().getSimpleName(),
                    reason);
        } else {
            log.debug(
                    "Skipping gauge metric '{}' because value '{}' ({}) {}.",
                    name,
                    value,
                    value.getClass().getSimpleName(),
                    reason);
        }
    }

    private boolean shouldWarn() {
        long now = System.currentTimeMillis();
        long prev = lastWarnMs.get();
        return (prev == 0L || now - prev >= GAUGE_WARN_INTERVAL_MS)
                && lastWarnMs.compareAndSet(prev, now);
    }

    private void readObject(ObjectInputStream in) throws IOException, ClassNotFoundException {
        in.defaultReadObject();
        if (this.scopedContexts == null) {
            this.scopedContexts = new ConcurrentHashMap<>();
        }
        this.lastWarnMs = new AtomicLong(0L);
    }

    private static ProbeUnit toProbeUnit(Unit unit) {
        return ProbeUnit.valueOf(unit.name());
    }

    @AllArgsConstructor
    @EqualsAndHashCode
    private static final class ConnectorMetricScope implements Serializable {
        private static final long serialVersionUID = 1L;
        private final String role;
        private final String name;
        private final String subtaskIndex;
    }
}
