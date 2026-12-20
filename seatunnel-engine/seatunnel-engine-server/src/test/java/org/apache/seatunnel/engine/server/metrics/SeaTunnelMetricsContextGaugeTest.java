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

import org.apache.seatunnel.api.common.metrics.MetricTags;
import org.apache.seatunnel.api.common.metrics.Unit;
import org.apache.seatunnel.api.sink.multitablesink.MultiTableSinkAggregatedCommitter;
import org.apache.seatunnel.engine.server.execution.TaskLocation;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import com.hazelcast.internal.metrics.MetricDescriptor;
import com.hazelcast.internal.metrics.MetricsCollectionContext;
import com.hazelcast.internal.metrics.ProbeLevel;
import com.hazelcast.internal.metrics.ProbeUnit;
import com.hazelcast.internal.metrics.impl.DefaultMetricDescriptorSupplier;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.io.ObjectStreamClass;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.util.HashMap;
import java.util.Map;

class SeaTunnelMetricsContextGaugeTest {

    @Test
    void testProvideDynamicMetricsCollectsValidGaugesAndSkipsInvalidOnes() {
        SeaTunnelMetricsContext metricsContext = new SeaTunnelMetricsContext();
        metricsContext.counter("SinkWriteCount").inc(42L);
        metricsContext.gauge("paimon.compaction.maxLevel0FileCount", Unit.COUNT, () -> 8L);
        metricsContext.gauge("paimon.compaction.compactionThreadBusy", Unit.PERCENT, () -> 0.45d);
        metricsContext.gauge("paimon.nullMetric", () -> null);
        metricsContext.gauge("paimon.nanMetric", () -> Double.NaN);
        metricsContext.gauge("paimon.infMetric", () -> Double.POSITIVE_INFINITY);
        metricsContext.gauge(
                "paimon.brokenMetric",
                () -> {
                    throw new IllegalStateException("probe failure");
                });

        CapturingCollector collector = new CapturingCollector();
        MetricDescriptor tagger = DefaultMetricDescriptorSupplier.DEFAULT_DESCRIPTOR_SUPPLIER.get();
        metricsContext.provideDynamicMetrics(tagger, collector);

        Assertions.assertEquals(42L, collector.longs.get("SinkWriteCount"));
        Assertions.assertEquals(8L, collector.longs.get("paimon.compaction.maxLevel0FileCount"));
        Assertions.assertEquals(
                0.45d, collector.doubles.get("paimon.compaction.compactionThreadBusy"), 1e-9);
        Assertions.assertFalse(collector.longs.containsKey("paimon.nullMetric"));
        Assertions.assertFalse(collector.doubles.containsKey("paimon.nanMetric"));
        Assertions.assertFalse(collector.doubles.containsKey("paimon.infMetric"));
        Assertions.assertFalse(collector.longs.containsKey("paimon.brokenMetric"));
    }

    @Test
    void testSeaTunnelMetricsContextRemainsSerializableWithNonSerializableGauge() throws Exception {
        SeaTunnelMetricsContext metricsContext = new SeaTunnelMetricsContext();
        Object nonSerializableConnector = new Object();
        metricsContext.counter("SinkWriteCount").inc(7L);
        metricsContext.gauge(
                "paimon.writerBuffer.usedWriteBufferSizeByte",
                Unit.BYTES,
                () -> nonSerializableConnector.hashCode() > 0 ? 1024L : 1024L);

        ByteArrayOutputStream bos = new ByteArrayOutputStream();
        try (ObjectOutputStream oos = new ObjectOutputStream(bos)) {
            oos.writeObject(metricsContext);
        }
        SeaTunnelMetricsContext restored;
        try (ObjectInputStream ois =
                new ObjectInputStream(new ByteArrayInputStream(bos.toByteArray()))) {
            restored = (SeaTunnelMetricsContext) ois.readObject();
        }
        Assertions.assertEquals(7L, restored.counter("SinkWriteCount").getCount());
    }

    @Test
    void testScopedContextsPersistCountersAcrossSerializationAndEmitConnectorTags()
            throws Exception {
        SeaTunnelMetricsContext root = new SeaTunnelMetricsContext();
        SeaTunnelMetricsContext sinkA = root.scoped("sink", "pipeline-1 [Sink[0]-Paimon]", "0");
        SeaTunnelMetricsContext sinkB = root.scoped("sink", "pipeline-1 [Sink[1]-Console]", "0");
        // Idempotent lookup returns the exact same child context
        Assertions.assertSame(sinkA, root.scoped("sink", "pipeline-1 [Sink[0]-Paimon]", "0"));

        sinkA.counter("SinkWriteCount").inc(11L);
        sinkA.gauge("paimon.compaction.maxLevel0FileCount", () -> 5L);
        sinkB.counter("SinkWriteCount").inc(22L);

        CapturingCollector collector = new CapturingCollector();
        MetricDescriptor tagger = DefaultMetricDescriptorSupplier.DEFAULT_DESCRIPTOR_SUPPLIER.get();
        root.provideDynamicMetrics(tagger, collector);

        Assertions.assertEquals(
                11L,
                collector.scopedLongs.get("sink|pipeline-1 [Sink[0]-Paimon]|0|SinkWriteCount"));
        Assertions.assertEquals(
                5L,
                collector.scopedLongs.get(
                        "sink|pipeline-1 [Sink[0]-Paimon]|0|paimon.compaction.maxLevel0FileCount"));
        Assertions.assertEquals(
                22L,
                collector.scopedLongs.get("sink|pipeline-1 [Sink[1]-Console]|0|SinkWriteCount"));

        // Java serialization (used by ReportMetricsOperation / metricsSnapshotStore) preserves
        // scoped counters across failover while skipping transient gauges.
        ByteArrayOutputStream bos = new ByteArrayOutputStream();
        try (ObjectOutputStream oos = new ObjectOutputStream(bos)) {
            oos.writeObject(root);
        }
        SeaTunnelMetricsContext restored;
        try (ObjectInputStream ois =
                new ObjectInputStream(new ByteArrayInputStream(bos.toByteArray()))) {
            restored = (SeaTunnelMetricsContext) ois.readObject();
        }
        Assertions.assertEquals(
                11L,
                restored.scoped("sink", "pipeline-1 [Sink[0]-Paimon]", "0")
                        .counter("SinkWriteCount")
                        .getCount());
        Assertions.assertEquals(
                22L,
                restored.scoped("sink", "pipeline-1 [Sink[1]-Console]", "0")
                        .counter("SinkWriteCount")
                        .getCount());
    }

    @Test
    void testLegacySerialVersionUidsPreservedForCrossVersionWireCompatibility() {
        Assertions.assertEquals(
                6110992751648086856L,
                ObjectStreamClass.lookup(TaskLocation.class).getSerialVersionUID());
        Assertions.assertEquals(
                -480930666083249041L,
                ObjectStreamClass.lookup(SeaTunnelMetricsContext.class).getSerialVersionUID());
        Assertions.assertEquals(
                -4291401057992253261L,
                ObjectStreamClass.lookup(MultiTableSinkAggregatedCommitter.class)
                        .getSerialVersionUID());
    }

    @Test
    void testGaugeNumericConversionPreservesDecimalsAndSkipsIntegerOverflow() {
        SeaTunnelMetricsContext metricsContext = new SeaTunnelMetricsContext();
        metricsContext.gauge("custom.long", () -> 7L);
        metricsContext.gauge("custom.double", () -> 0.35d);
        metricsContext.gauge("custom.decimal", () -> new BigDecimal("0.35"));
        metricsContext.gauge("custom.exactDecimal", () -> new BigDecimal("9223372036854775807.00"));
        metricsContext.gauge("custom.infDecimal", () -> new BigDecimal("1E+400"));
        metricsContext.gauge("custom.maxBigInt", () -> BigInteger.valueOf(Long.MAX_VALUE));
        metricsContext.gauge("custom.minBigInt", () -> BigInteger.valueOf(Long.MIN_VALUE));
        metricsContext.gauge("custom.overflowBigInt", () -> new BigInteger("9223372036854775808"));
        metricsContext.gauge(
                "custom.underflowBigInt", () -> new BigInteger("-9223372036854775809"));

        CapturingCollector collector = new CapturingCollector();
        MetricDescriptor tagger = DefaultMetricDescriptorSupplier.DEFAULT_DESCRIPTOR_SUPPLIER.get();
        metricsContext.provideDynamicMetrics(tagger, collector);

        Assertions.assertEquals(7L, collector.longs.get("custom.long"));
        Assertions.assertEquals(0.35d, collector.doubles.get("custom.double"), 1e-9);
        Assertions.assertEquals(0.35d, collector.doubles.get("custom.decimal"), 1e-9);
        Assertions.assertFalse(collector.longs.containsKey("custom.decimal"));
        Assertions.assertEquals(Long.MAX_VALUE, collector.longs.get("custom.exactDecimal"));
        Assertions.assertFalse(collector.doubles.containsKey("custom.infDecimal"));
        Assertions.assertFalse(collector.longs.containsKey("custom.infDecimal"));
        Assertions.assertEquals(Long.MAX_VALUE, collector.longs.get("custom.maxBigInt"));
        Assertions.assertEquals(Long.MIN_VALUE, collector.longs.get("custom.minBigInt"));
        Assertions.assertFalse(collector.longs.containsKey("custom.overflowBigInt"));
        Assertions.assertFalse(collector.doubles.containsKey("custom.overflowBigInt"));
        Assertions.assertFalse(collector.longs.containsKey("custom.underflowBigInt"));
        Assertions.assertFalse(collector.doubles.containsKey("custom.underflowBigInt"));
    }

    private static final class CapturingCollector implements MetricsCollectionContext {
        final Map<String, Long> longs = new HashMap<>();
        final Map<String, Double> doubles = new HashMap<>();
        final Map<String, Long> scopedLongs = new HashMap<>();

        @Override
        public void collect(MetricDescriptor descriptor, Object source) {}

        @Override
        public void collect(
                MetricDescriptor descriptor,
                String name,
                ProbeLevel level,
                ProbeUnit unit,
                long value) {
            longs.put(name, value);
            String role = descriptor.tagValue(MetricTags.CONNECTOR_ROLE);
            if (role != null) {
                scopedLongs.put(
                        role
                                + "|"
                                + descriptor.tagValue(MetricTags.CONNECTOR_NAME)
                                + "|"
                                + descriptor.tagValue(MetricTags.SUBTASK_INDEX)
                                + "|"
                                + name,
                        value);
            }
        }

        @Override
        public void collect(
                MetricDescriptor descriptor,
                String name,
                ProbeLevel level,
                ProbeUnit unit,
                double value) {
            doubles.put(name, value);
        }

        @Override
        public void collect(MetricDescriptor descriptor, long value) {}

        @Override
        public void collect(MetricDescriptor descriptor, double value) {}
    }
}
