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

import org.apache.seatunnel.api.common.metrics.AbstractMetricsContext;
import org.apache.seatunnel.api.common.metrics.Gauge;

import org.apache.paimon.metrics.Counter;
import org.apache.paimon.metrics.Histogram;
import org.apache.paimon.metrics.MetricGroup;
import org.apache.paimon.operation.metrics.CommitMetrics;
import org.apache.paimon.operation.metrics.CompactionMetrics;
import org.apache.paimon.operation.metrics.ScanMetrics;
import org.apache.paimon.operation.metrics.WriterBufferMetric;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.Map;

class SeaTunnelPaimonMetricRegistryTest {

    private static final class CapturingMetricsContext extends AbstractMetricsContext {
        Map<String, Gauge<?>> gauges() {
            return getGauges();
        }
    }

    @Test
    void testBridgesCompactionWriterBufferCommitScanAndArbitraryDynamicMetrics() {
        CapturingMetricsContext metricsContext = new CapturingMetricsContext();
        SeaTunnelPaimonMetricRegistry registry =
                new SeaTunnelPaimonMetricRegistry(metricsContext, "db.orders", true);

        CompactionMetrics compactionMetrics = new CompactionMetrics(registry, "orders");
        WriterBufferMetric writerBufferMetric =
                new WriterBufferMetric(() -> null, registry, "orders");
        CommitMetrics commitMetrics = new CommitMetrics(registry, "orders");
        ScanMetrics scanMetrics = new ScanMetrics(registry, "orders");

        Assertions.assertTrue(
                metricsContext
                        .gauges()
                        .containsKey("paimon.compaction.maxLevel0FileCount#db.orders"));
        Assertions.assertTrue(
                metricsContext
                        .gauges()
                        .containsKey("paimon.compaction.compactionThreadBusy#db.orders"));
        Assertions.assertTrue(
                metricsContext
                        .gauges()
                        .containsKey("paimon.writerBuffer.usedWriteBufferSizeByte#db.orders"));
        Assertions.assertTrue(
                metricsContext.gauges().containsKey("paimon.commit.lastCommitDuration#db.orders"));
        Assertions.assertTrue(
                metricsContext.gauges().containsKey("paimon.commit.commitDuration.p99#db.orders"));
        Assertions.assertTrue(
                metricsContext.gauges().containsKey("paimon.scan.lastScanDuration#db.orders"));

        // Any future Paimon metric group/metric passes through dynamically without allowlist edits
        MetricGroup futureGroup = registry.tableMetricGroup("futureGroup", "orders");
        Counter counter = futureGroup.counter("futureCounter");
        counter.inc(7L);
        futureGroup.gauge("futureGauge", () -> 42L);
        futureGroup.gauge("nonNumericGauge", () -> "ignored-text");
        Histogram hist = futureGroup.histogram("futureLatency", 10);
        hist.update(100L);
        hist.update(200L);

        Assertions.assertEquals(
                7L,
                metricsContext.counter("paimon.futureGroup.futureCounter#db.orders").getCount());
        Assertions.assertEquals(
                42L,
                metricsContext
                        .gauges()
                        .get("paimon.futureGroup.futureGauge#db.orders")
                        .getValue()
                        .longValue());
        Assertions.assertNull(
                metricsContext
                        .gauges()
                        .get("paimon.futureGroup.nonNumericGauge#db.orders")
                        .getValue());
        Assertions.assertEquals(
                2L,
                metricsContext
                        .gauges()
                        .get("paimon.futureGroup.futureLatency.count#db.orders")
                        .getValue()
                        .longValue());
        Assertions.assertEquals(
                200L,
                metricsContext
                        .gauges()
                        .get("paimon.futureGroup.futureLatency.max#db.orders")
                        .getValue()
                        .longValue());

        // Closing group unregisters when unregisterOnGroupClose=true
        futureGroup.close();
        Assertions.assertFalse(
                metricsContext.gauges().containsKey("paimon.futureGroup.futureGauge#db.orders"));

        compactionMetrics.close();
        writerBufferMetric.close();
        commitMetrics.getMetricGroup().close();
        scanMetrics.getCacheMetrics();
        registry.close();
        Assertions.assertTrue(metricsContext.gauges().isEmpty());
    }

    @Test
    void testRetainsCommitMetricsAcrossSingleCommitCloseUntilRegistryClose() {
        CapturingMetricsContext metricsContext = new CapturingMetricsContext();
        SeaTunnelPaimonMetricRegistry committerRegistry =
                new SeaTunnelPaimonMetricRegistry(metricsContext, "db.orders", false);

        MetricGroup commitGroup = committerRegistry.tableMetricGroup("commit", "orders");
        commitGroup.gauge("lastCommitDuration", () -> 250L);
        // Simulate TableCommitImpl.close() at end of one commit cycle
        commitGroup.close();

        Assertions.assertEquals(
                250L,
                metricsContext
                        .gauges()
                        .get("paimon.commit.lastCommitDuration#db.orders")
                        .getValue()
                        .longValue());

        // Registry close on Committer shutdown unregisters all metrics
        committerRegistry.close();
        Assertions.assertFalse(
                metricsContext.gauges().containsKey("paimon.commit.lastCommitDuration#db.orders"));
    }
}
