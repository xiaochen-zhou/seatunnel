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

import org.apache.seatunnel.api.common.metrics.Unit;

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

        Map<String, Long> longs = new HashMap<>();
        Map<String, Double> doubles = new HashMap<>();
        MetricsCollectionContext collector =
                new MetricsCollectionContext() {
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
                };

        MetricDescriptor tagger = DefaultMetricDescriptorSupplier.DEFAULT_DESCRIPTOR_SUPPLIER.get();
        metricsContext.provideDynamicMetrics(tagger, collector);

        Assertions.assertEquals(42L, longs.get("SinkWriteCount"));
        Assertions.assertEquals(8L, longs.get("paimon.compaction.maxLevel0FileCount"));
        Assertions.assertEquals(0.45d, doubles.get("paimon.compaction.compactionThreadBusy"), 1e-9);
        Assertions.assertFalse(longs.containsKey("paimon.nullMetric"));
        Assertions.assertFalse(doubles.containsKey("paimon.nanMetric"));
        Assertions.assertFalse(doubles.containsKey("paimon.infMetric"));
        Assertions.assertFalse(longs.containsKey("paimon.brokenMetric"));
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
}
