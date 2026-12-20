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
import org.apache.seatunnel.api.sink.multitablesink.MultiTableSinkAggregatedCommitter;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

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
}
