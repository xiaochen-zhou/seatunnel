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

import org.apache.seatunnel.api.common.JobContext;
import org.apache.seatunnel.api.common.metrics.AbstractMetricsContext;
import org.apache.seatunnel.api.common.metrics.Gauge;
import org.apache.seatunnel.api.common.metrics.MetricsContext;
import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.event.EventListener;
import org.apache.seatunnel.api.sink.SinkWriter;
import org.apache.seatunnel.api.sink.multitablesink.SinkContextProxy;
import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.catalog.PhysicalColumn;
import org.apache.seatunnel.api.table.catalog.PrimaryKey;
import org.apache.seatunnel.api.table.catalog.TableIdentifier;
import org.apache.seatunnel.api.table.catalog.TablePath;
import org.apache.seatunnel.api.table.catalog.TableSchema;
import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.common.constants.JobMode;
import org.apache.seatunnel.connectors.seatunnel.paimon.catalog.PaimonCatalog;
import org.apache.seatunnel.connectors.seatunnel.paimon.config.PaimonHadoopConfiguration;
import org.apache.seatunnel.connectors.seatunnel.paimon.config.PaimonSinkConfig;
import org.apache.seatunnel.connectors.seatunnel.paimon.sink.PaimonSinkWriter;
import org.apache.seatunnel.connectors.seatunnel.paimon.sink.bucket.PaimonBucketAssignerFactory;
import org.apache.seatunnel.connectors.seatunnel.paimon.sink.commit.PaimonAggregatedCommitInfo;
import org.apache.seatunnel.connectors.seatunnel.paimon.sink.commit.PaimonAggregatedCommitter;
import org.apache.seatunnel.connectors.seatunnel.paimon.sink.commit.PaimonCommitInfo;

import org.apache.paimon.metrics.Counter;
import org.apache.paimon.metrics.Histogram;
import org.apache.paimon.metrics.MetricGroup;
import org.apache.paimon.operation.metrics.CommitMetrics;
import org.apache.paimon.operation.metrics.CompactionMetrics;
import org.apache.paimon.operation.metrics.ScanMetrics;
import org.apache.paimon.operation.metrics.WriterBufferMetric;
import org.apache.paimon.table.Table;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicLong;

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
                new SeaTunnelPaimonMetricRegistry(metricsContext, "db.orders");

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
                150.0d,
                metricsContext
                        .gauges()
                        .get("paimon.futureGroup.futureLatency.mean#db.orders")
                        .getValue()
                        .doubleValue(),
                1e-9);
        Assertions.assertEquals(
                200L,
                metricsContext
                        .gauges()
                        .get("paimon.futureGroup.futureLatency.max#db.orders")
                        .getValue()
                        .longValue());
        Assertions.assertEquals(
                200.0d,
                metricsContext
                        .gauges()
                        .get("paimon.futureGroup.futureLatency.p99#db.orders")
                        .getValue()
                        .doubleValue(),
                1e-9);

        // Closing group unregisters its metrics cleanly
        futureGroup.close();
        Assertions.assertFalse(
                metricsContext.gauges().containsKey("paimon.futureGroup.futureGauge#db.orders"));
        Assertions.assertFalse(
                metricsContext
                        .gauges()
                        .containsKey("paimon.futureGroup.futureLatency.p99#db.orders"));

        compactionMetrics.close();
        writerBufferMetric.close();
        commitMetrics.getMetricGroup().close();
        scanMetrics.getCacheMetrics();
        registry.close();
        Assertions.assertTrue(metricsContext.gauges().isEmpty());
    }

    @Test
    void testRealPaimonTableMultiReplicaWritersAndReusedCommitterMetrics(@TempDir Path tempDir)
            throws Exception {
        Map<String, Object> configMap = new HashMap<>();
        configMap.put("warehouse", tempDir.toUri().toString());
        configMap.put("database", "test_db");
        configMap.put("table", "orders");
        ReadonlyConfig readonlyConfig = ReadonlyConfig.fromMap(configMap);

        TablePath tablePath = TablePath.of("test_db", "orders");
        Map<String, String> tableOptions = Collections.singletonMap("bucket", "1");
        CatalogTable catalogTable =
                CatalogTable.of(
                        TableIdentifier.of("paimon", tablePath),
                        TableSchema.builder()
                                .column(
                                        PhysicalColumn.of(
                                                "id", BasicType.INT_TYPE, 4L, false, null, null))
                                .column(
                                        PhysicalColumn.of(
                                                "name",
                                                BasicType.STRING_TYPE,
                                                64L,
                                                true,
                                                null,
                                                null))
                                .primaryKey(PrimaryKey.of("pk", Collections.singletonList("id")))
                                .build(),
                        tableOptions,
                        Collections.emptyList(),
                        "");

        PaimonSinkConfig sinkConfig = new PaimonSinkConfig(readonlyConfig);
        PaimonHadoopConfiguration hadoopConfig = new PaimonHadoopConfiguration();
        JobContext jobContext = new JobContext();
        jobContext.setJobMode(JobMode.STREAMING);
        try (PaimonCatalog catalog = new PaimonCatalog("paimon", readonlyConfig)) {
            catalog.open();
            catalog.createDatabase(tablePath, true);
            catalog.createTable(tablePath, catalogTable, true);
            Table paimonTable = catalog.getPaimonTable(tablePath);

            // 1. Multi-replica writers (multi_table_sink_replica = 2) share one MetricsContext
            //    and must keep independent metrics without overwriting or deleting each other.
            CapturingMetricsContext writerMetrics = new CapturingMetricsContext();
            SinkWriter.Context parentCtx =
                    new SinkWriter.Context() {
                        @Override
                        public int getIndexOfSubtask() {
                            return 0;
                        }

                        @Override
                        public int getNumberOfParallelSubtasks() {
                            return 1;
                        }

                        @Override
                        public MetricsContext getMetricsContext() {
                            return writerMetrics;
                        }

                        @Override
                        public EventListener getEventListener() {
                            return null;
                        }
                    };

            SinkContextProxy replica0Ctx = new SinkContextProxy(0, 2, parentCtx);
            SinkContextProxy replica1Ctx = new SinkContextProxy(1, 2, parentCtx);

            PaimonSinkWriter writer0 =
                    new PaimonSinkWriter(
                            replica0Ctx,
                            readonlyConfig,
                            catalogTable,
                            paimonTable,
                            "job-multi-replica",
                            jobContext,
                            sinkConfig,
                            hadoopConfig,
                            new PaimonBucketAssignerFactory());
            PaimonSinkWriter writer1 =
                    new PaimonSinkWriter(
                            replica1Ctx,
                            readonlyConfig,
                            catalogTable,
                            paimonTable,
                            "job-multi-replica",
                            jobContext,
                            sinkConfig,
                            hadoopConfig,
                            new PaimonBucketAssignerFactory());

            Assertions.assertTrue(
                    writerMetrics
                            .gauges()
                            .containsKey(
                                    "paimon.compaction.maxLevel0FileCount#test_db.orders.replica0"));
            Assertions.assertTrue(
                    writerMetrics
                            .gauges()
                            .containsKey(
                                    "paimon.compaction.maxLevel0FileCount#test_db.orders.replica1"));
            Assertions.assertTrue(
                    writerMetrics
                            .gauges()
                            .containsKey(
                                    "paimon.writerBuffer.usedWriteBufferSizeByte#test_db.orders.replica0"));
            Assertions.assertTrue(
                    writerMetrics
                            .gauges()
                            .containsKey(
                                    "paimon.writerBuffer.usedWriteBufferSizeByte#test_db.orders.replica1"));

            // 2. Commit 3 consecutive checkpoints through the reused TableCommitImpl and verify
            //    commitDuration histogram accumulates count == 3 and deduplicated replay keeps
            //    previous last* gauges intact instead of zeroing them.
            CapturingMetricsContext committerMetrics = new CapturingMetricsContext();
            PaimonAggregatedCommitter committer =
                    new PaimonAggregatedCommitter(paimonTable, hadoopConfig);
            committer.init(() -> committerMetrics);

            PaimonAggregatedCommitInfo lastAgg = null;
            for (int cp = 1; cp <= 3; cp++) {
                writer0.write(new SeaTunnelRow(new Object[] {cp, "r0-" + cp}));
                Optional<PaimonCommitInfo> commitInfo = writer0.prepareCommit(cp);
                Assertions.assertTrue(commitInfo.isPresent());
                lastAgg = committer.combine(Collections.singletonList(commitInfo.get()));
                committer.commit(Collections.singletonList(lastAgg));
            }

            Assertions.assertEquals(
                    3L,
                    committerMetrics
                            .gauges()
                            .get("paimon.commit.commitDuration.count#test_db.orders")
                            .getValue()
                            .longValue());
            Assertions.assertEquals(
                    1L,
                    committerMetrics
                            .gauges()
                            .get("paimon.commit.lastCommitAttempts#test_db.orders")
                            .getValue()
                            .longValue());
            Assertions.assertNotNull(
                    committerMetrics
                            .gauges()
                            .get("paimon.commit.commitDuration.p99#test_db.orders")
                            .getValue());

            // Replaying an already-committed checkpoint is filtered out by Paimon without
            // resetting lastCommitAttempts or commitDuration.count.
            committer.commit(Collections.singletonList(lastAgg));
            Assertions.assertEquals(
                    3L,
                    committerMetrics
                            .gauges()
                            .get("paimon.commit.commitDuration.count#test_db.orders")
                            .getValue()
                            .longValue());
            Assertions.assertEquals(
                    1L,
                    committerMetrics
                            .gauges()
                            .get("paimon.commit.lastCommitAttempts#test_db.orders")
                            .getValue()
                            .longValue());

            // Closing replica 0 must unregister only replica 0 and keep replica 1 intact.
            writer0.close();
            Assertions.assertFalse(
                    writerMetrics
                            .gauges()
                            .containsKey(
                                    "paimon.compaction.maxLevel0FileCount#test_db.orders.replica0"));
            Assertions.assertTrue(
                    writerMetrics
                            .gauges()
                            .containsKey(
                                    "paimon.compaction.maxLevel0FileCount#test_db.orders.replica1"));
            Assertions.assertNotNull(
                    writerMetrics
                            .gauges()
                            .get("paimon.compaction.maxLevel0FileCount#test_db.orders.replica1")
                            .getValue());

            writer1.close();
            committer.close();
            Assertions.assertTrue(writerMetrics.gauges().isEmpty());
            Assertions.assertTrue(committerMetrics.gauges().isEmpty());
        }
    }

    @Test
    void testIdentitySafeUnregisterDoesNotDeleteReplacementGauge() {
        CapturingMetricsContext metricsContext = new CapturingMetricsContext();
        SeaTunnelPaimonMetricRegistry oldRegistry =
                new SeaTunnelPaimonMetricRegistry(metricsContext, "db.orders");
        SeaTunnelPaimonMetricRegistry newRegistry =
                new SeaTunnelPaimonMetricRegistry(metricsContext, "db.orders");

        AtomicLong value = new AtomicLong(10L);
        MetricGroup oldGroup = oldRegistry.tableMetricGroup("compaction", "orders");
        oldGroup.gauge("maxLevel0FileCount", () -> 1L);

        MetricGroup newGroup = newRegistry.tableMetricGroup("compaction", "orders");
        newGroup.gauge("maxLevel0FileCount", value::get);

        // Closing old group after new group replaced the gauge must leave new group's gauge active
        oldGroup.close();
        Assertions.assertEquals(
                10L,
                metricsContext
                        .gauges()
                        .get("paimon.compaction.maxLevel0FileCount#db.orders")
                        .getValue()
                        .longValue());

        newRegistry.close();
        Assertions.assertTrue(metricsContext.gauges().isEmpty());
    }
}
