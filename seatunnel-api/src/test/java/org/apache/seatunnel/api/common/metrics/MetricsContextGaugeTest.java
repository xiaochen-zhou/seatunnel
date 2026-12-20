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

package org.apache.seatunnel.api.common.metrics;

import org.apache.seatunnel.api.sink.SinkAggregatedCommitter;
import org.apache.seatunnel.api.sink.SinkWriter;
import org.apache.seatunnel.api.sink.multitablesink.MultiTableSinkAggregatedCommitter;
import org.apache.seatunnel.api.sink.multitablesink.SinkContextProxy;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

class MetricsContextGaugeTest {

    private static final class TestMetricsContext extends AbstractMetricsContext {
        Map<String, Gauge<?>> exposedGauges() {
            return getGauges();
        }
    }

    @Test
    void testGaugeRegisterReplaceUnregisterAndJavaSerialization() throws Exception {
        TestMetricsContext context = new TestMetricsContext();
        Object nonSerializableState = new Object();
        AtomicLong level0Count = new AtomicLong(5L);

        context.counter("written").inc(10L);
        context.gauge(
                "paimon.compaction.maxLevel0FileCount",
                () -> nonSerializableState.hashCode() == 0 ? 0L : level0Count.get());
        Assertions.assertEquals(
                5L,
                context.exposedGauges()
                        .get("paimon.compaction.maxLevel0FileCount")
                        .getValue()
                        .longValue());

        // Replace live gauge under the same name
        context.gauge("paimon.compaction.maxLevel0FileCount", () -> 12L);
        Assertions.assertEquals(
                12L,
                context.exposedGauges()
                        .get("paimon.compaction.maxLevel0FileCount")
                        .getValue()
                        .longValue());

        // Colliding with an existing counter must not overwrite the counter or register a gauge
        context.gauge("written", () -> 99L);
        Assertions.assertFalse(context.exposedGauges().containsKey("written"));
        Assertions.assertEquals(10L, context.counter("written").getCount());

        // Serialization succeeds even with non-serializable gauge state, and deserialized gauges
        // map is initialized empty
        ByteArrayOutputStream bos = new ByteArrayOutputStream();
        try (ObjectOutputStream oos = new ObjectOutputStream(bos)) {
            oos.writeObject(context);
        }
        TestMetricsContext restored;
        try (ObjectInputStream ois =
                new ObjectInputStream(new ByteArrayInputStream(bos.toByteArray()))) {
            restored = (TestMetricsContext) ois.readObject();
        }
        Assertions.assertEquals(10L, restored.counter("written").getCount());
        Assertions.assertNotNull(restored.exposedGauges());
        Assertions.assertTrue(restored.exposedGauges().isEmpty());

        // Unregister removes from both gauges and metrics
        context.unregister("paimon.compaction.maxLevel0FileCount");
        Assertions.assertFalse(
                context.exposedGauges().containsKey("paimon.compaction.maxLevel0FileCount"));
    }

    @Test
    void testReverseCollisionNullGuardsAndIdentitySafeUnregister() {
        TestMetricsContext context = new TestMetricsContext();

        // Null name or supplier is ignored without throwing NPE
        Assertions.assertNull(context.gauge(null, () -> 1L));
        Assertions.assertNull(context.gauge("nullSupplier", Unit.COUNT, null));
        Assertions.assertNull(context.gauge("nullGauge", (Gauge<Long>) null));
        Assertions.assertTrue(context.exposedGauges().isEmpty());

        // Gauge registered first must block counter/meter with the same name
        Gauge<Long> firstGauge = context.gauge("sharedName", () -> 10L);
        context.counter("sharedName", new ThreadSafeCounter("sharedName")).inc(5L);
        Assertions.assertFalse(context.metrics.containsKey("sharedName"));
        Assertions.assertSame(firstGauge, context.exposedGauges().get("sharedName"));

        // Identity-safe unregister must not remove a newer replacement gauge
        Gauge<Long> replacementGauge = context.gauge("sharedName", () -> 20L);
        context.unregister("sharedName", firstGauge);
        Assertions.assertSame(replacementGauge, context.exposedGauges().get("sharedName"));
        context.unregister("sharedName", replacementGauge);
        Assertions.assertFalse(context.exposedGauges().containsKey("sharedName"));
    }

    @Test
    void testSinkContextProxyExposesReplicaMetadata() {
        SinkWriter.Context parent = Mockito.mock(SinkWriter.Context.class);
        Mockito.when(parent.getNumberOfParallelSubtasks()).thenReturn(2);

        SinkContextProxy singleReplica = new SinkContextProxy(1, 1, parent);
        Assertions.assertEquals(1, singleReplica.getReplicaNum());
        Assertions.assertEquals(0, singleReplica.getReplicaIndex());

        SinkContextProxy replica0 = new SinkContextProxy(2, 2, parent);
        SinkContextProxy replica1 = new SinkContextProxy(3, 2, parent);
        Assertions.assertEquals(2, replica0.getReplicaNum());
        Assertions.assertEquals(0, replica0.getReplicaIndex());
        Assertions.assertEquals(1, replica1.getReplicaIndex());
        Assertions.assertEquals("db.orders", singleReplica.resolveMetricScope("db.orders"));
        Assertions.assertEquals("db.orders.replica0", replica0.resolveMetricScope("db.orders"));
        Assertions.assertEquals("db.orders.replica1", replica1.resolveMetricScope("db.orders"));
    }

    @Test
    void testMultiTableSinkAggregatedCommitterForwardsContext() {
        AtomicReference<MetricsContext> received = new AtomicReference<>();
        SinkAggregatedCommitter<String, String> child =
                new SinkAggregatedCommitter<String, String>() {
                    @Override
                    public void init(Context context) {
                        received.set(context.getMetricsContext());
                    }

                    @Override
                    public List<String> commit(List<String> aggregatedCommitInfo) {
                        return Collections.emptyList();
                    }

                    @Override
                    public String combine(List<String> commitInfos) {
                        return "";
                    }

                    @Override
                    public void abort(List<String> aggregatedCommitInfo) {}

                    @Override
                    public void close() {}
                };

        TestMetricsContext metricsContext = new TestMetricsContext();
        MultiTableSinkAggregatedCommitter multiCommitter =
                new MultiTableSinkAggregatedCommitter(Collections.singletonMap("db.t1", child));
        multiCommitter.init(() -> metricsContext);

        Assertions.assertSame(metricsContext, received.get());
    }

    @Test
    void testHistogramRegistersStatsHandlesTableSuffixAndUnregistersCleanly() throws Exception {
        TestMetricsContext context = new TestMetricsContext();

        Histogram flushHist = context.histogram("starrocks.flush.duration", 4);
        flushHist.update(10L);
        flushHist.update(30L);
        Assertions.assertEquals(
                2L, context.exposedGauges().get("starrocks.flush.duration.count").getValue());
        Assertions.assertEquals(
                20.0d,
                context.exposedGauges()
                        .get("starrocks.flush.duration.mean")
                        .getValue()
                        .doubleValue(),
                1e-9);
        Assertions.assertEquals(
                30L, context.exposedGauges().get("starrocks.flush.duration.max").getValue());
        Assertions.assertEquals(
                30.0d,
                context.exposedGauges()
                        .get("starrocks.flush.duration.p99")
                        .getValue()
                        .doubleValue(),
                1e-9);

        // Table-scoped names place .count/.mean/.max/.p99 before '#<table>'
        Histogram commitHist = context.histogram("paimon.commit.commitDuration#db.orders", 100);
        commitHist.update(900L);
        Assertions.assertSame(
                commitHist, context.histogram("paimon.commit.commitDuration#db.orders", 100));
        commitHist.update(100L);

        Assertions.assertEquals(
                2L,
                context.exposedGauges()
                        .get("paimon.commit.commitDuration.count#db.orders")
                        .getValue());
        Assertions.assertEquals(
                500.0d,
                context.exposedGauges()
                        .get("paimon.commit.commitDuration.mean#db.orders")
                        .getValue()
                        .doubleValue(),
                1e-9);
        Assertions.assertEquals(
                900L,
                context.exposedGauges()
                        .get("paimon.commit.commitDuration.max#db.orders")
                        .getValue());
        Assertions.assertEquals(
                900.0d,
                context.exposedGauges()
                        .get("paimon.commit.commitDuration.p99#db.orders")
                        .getValue()
                        .doubleValue(),
                1e-9);

        // Serialization succeeds and restores empty transient histogram map
        ByteArrayOutputStream bos = new ByteArrayOutputStream();
        try (ObjectOutputStream oos = new ObjectOutputStream(bos)) {
            oos.writeObject(context);
        }
        try (ObjectInputStream ois =
                new ObjectInputStream(new ByteArrayInputStream(bos.toByteArray()))) {
            TestMetricsContext restored = (TestMetricsContext) ois.readObject();
            Assertions.assertNotNull(restored.histogram("post.restore", 10));
        }

        // Unregister removes all 4 stat gauges for the histogram
        context.unregister("paimon.commit.commitDuration#db.orders");
        Assertions.assertFalse(
                context.exposedGauges()
                        .containsKey("paimon.commit.commitDuration.count#db.orders"));
        Assertions.assertFalse(
                context.exposedGauges().containsKey("paimon.commit.commitDuration.p99#db.orders"));
        Assertions.assertTrue(
                context.exposedGauges().containsKey("starrocks.flush.duration.count"));
    }

    @Test
    void testScopedMetricsContextAppliesPrefixSuffixAndUnregistersOnClose() {
        TestMetricsContext context = new TestMetricsContext();
        MetricsContext.Scope scope0 = context.scope("starrocks.sink", "db.orders.replica0");
        MetricsContext.Scope scope1 = context.scope("starrocks.sink", "db.orders.replica1");

        scope0.counter("flushSuccessCount").inc(3L);
        scope0.gauge("bufferedRows", () -> 12L);
        scope0.histogram("flushDurationMs", 10).update(50L);

        scope1.gauge("bufferedRows", () -> 99L);

        Assertions.assertEquals(
                3L,
                context.counter("starrocks.sink.flushSuccessCount#db.orders.replica0").getCount());
        Assertions.assertEquals(
                12L,
                context.exposedGauges()
                        .get("starrocks.sink.bufferedRows#db.orders.replica0")
                        .getValue());
        Assertions.assertEquals(
                50.0d,
                context.exposedGauges()
                        .get("starrocks.sink.flushDurationMs.p99#db.orders.replica0")
                        .getValue()
                        .doubleValue(),
                1e-9);
        Assertions.assertEquals(
                99L,
                context.exposedGauges()
                        .get("starrocks.sink.bufferedRows#db.orders.replica1")
                        .getValue());

        // Closing scope0 unregisters only replica0's metrics and leaves replica1 untouched
        scope0.close();
        Assertions.assertFalse(
                context.exposedGauges()
                        .containsKey("starrocks.sink.bufferedRows#db.orders.replica0"));
        Assertions.assertFalse(
                context.exposedGauges()
                        .containsKey("starrocks.sink.flushDurationMs.p99#db.orders.replica0"));
        Assertions.assertFalse(
                context.metrics.containsKey("starrocks.sink.flushSuccessCount#db.orders.replica0"));
        Assertions.assertEquals(
                99L,
                context.exposedGauges()
                        .get("starrocks.sink.bufferedRows#db.orders.replica1")
                        .getValue());

        scope1.close();
        Assertions.assertTrue(context.exposedGauges().isEmpty());

        // Null-object MetricsContext.NOOP safely handles all metric operations without NPE
        MetricsContext.Scope noop = MetricsContext.orNoop((MetricsContext) null).scope("a", "b");
        Assertions.assertSame(MetricsContext.NOOP, noop);
        noop.counter("c").inc();
        noop.meter("m").markEvent();
        noop.gauge("g", () -> 1L);
        noop.histogram("h").update(42L);
        noop.close();
    }
}
