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

package org.apache.seatunnel.engine.server.common.statestore.metrics.hazelcast;

import org.apache.seatunnel.common.utils.HashUtils;
import org.apache.seatunnel.engine.common.exception.SeaTunnelEngineException;
import org.apache.seatunnel.engine.server.common.statestore.metrics.MetricsSnapshotStateStore;
import org.apache.seatunnel.engine.server.dag.physical.PipelineLocation;
import org.apache.seatunnel.engine.server.execution.TaskLocation;
import org.apache.seatunnel.engine.server.metrics.SeaTunnelMetricsContext;

import com.hazelcast.core.EntryEvent;
import com.hazelcast.map.IMap;
import com.hazelcast.map.listener.EntryAddedListener;
import com.hazelcast.map.listener.EntryRemovedListener;
import com.hazelcast.map.listener.EntryUpdatedListener;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.UnaryOperator;

/** Implementation backed by a partitioned Hazelcast metrics {@link IMap}. */
public class HazelcastMetricsSnapshotStateStore
        implements MetricsSnapshotStateStore, AutoCloseable {

    // Metrics contention must not keep task completion or pipeline cleanup retrying indefinitely.
    private static final int MAX_UPDATE_ATTEMPTS = 10;

    private final IMap<Long, Map<TaskLocation, SeaTunnelMetricsContext>> metricsImap;
    private final int partitionCount;
    private final boolean statsTrackingEnabled;
    private final AtomicLong activePartitionKeyCount = new AtomicLong();
    private final AtomicLong taskSnapshotCount = new AtomicLong();
    private final Object metricsStatsLock = new Object();
    private final Set<Long> dirtyPartitionKeys = ConcurrentHashMap.newKeySet();
    private final Map<Long, RunningJobMetricsStats> statsByPartitionKey = new HashMap<>();
    private final AtomicBoolean statsInitializing = new AtomicBoolean(false);
    private volatile UUID metricsListenerId;

    /**
     * Bounded executor used to merge partitions in parallel when {@code partitionCount > 1}.
     *
     * <p>The merge of a partition performs a blocking distributed {@code IMap.compute}; running
     * that on the common ForkJoinPool makes the pool spawn compensation threads until the JVM
     * thread limit is hit and Hazelcast operation threads (heartbeats etc.) are starved. A
     * fixed-size pool keeps the number of threads that can block bounded, no matter how many
     * partitions a snapshot contains.
     */
    private final ExecutorService mergeExecutor;

    public HazelcastMetricsSnapshotStateStore(
            IMap<Long, Map<TaskLocation, SeaTunnelMetricsContext>> metricsImap,
            int partitionCount) {
        this(metricsImap, partitionCount, true);
    }

    public HazelcastMetricsSnapshotStateStore(
            IMap<Long, Map<TaskLocation, SeaTunnelMetricsContext>> metricsImap,
            int partitionCount,
            boolean enableMasterFeatures) {
        this.metricsImap = Objects.requireNonNull(metricsImap, "metricsImap");
        this.partitionCount = partitionCount;
        this.statsTrackingEnabled = enableMasterFeatures;
        this.mergeExecutor = enableMasterFeatures ? createMergeExecutor(partitionCount) : null;
        if (enableMasterFeatures) {
            initStats();
        }
    }

    @Override
    public void merge(Map<TaskLocation, SeaTunnelMetricsContext> snapshot) {
        if (snapshot == null || snapshot.isEmpty()) {
            return;
        }

        Map<Long, Map<TaskLocation, SeaTunnelMetricsContext>> partitioned = new HashMap<>();
        snapshot.forEach(
                (key, value) -> {
                    long partition = partition(key);
                    partitioned.computeIfAbsent(partition, k -> new HashMap<>()).put(key, value);
                });

        if (mergeExecutor != null && partitioned.size() > 1) {
            mergeInParallel(partitioned);
            return;
        }

        // Merge on the calling operation thread. updatePartition() blocks on a distributed
        // IMap compute; running it from parallelStream() makes the common ForkJoinPool spawn
        // compensation threads until the JVM thread limit is hit ("Thread limit exceeded
        // replacing blocked worker"), starving Hazelcast operation threads such as heartbeats.
        for (Map.Entry<Long, Map<TaskLocation, SeaTunnelMetricsContext>> entry :
                partitioned.entrySet()) {
            updatePartition(
                    entry.getKey(),
                    current -> {
                        if (current == null) current = new HashMap<>();
                        current.putAll(entry.getValue());
                        return current;
                    });
        }
    }

    /** Maximum number of threads used for one parallel merge, regardless of partition count. */
    private static final int MAX_MERGE_PARALLELISM = 32;

    /** A single partition must not block the reporting operation thread forever. */
    private static final long MERGE_TIMEOUT_SECONDS = 30L;

    private void mergeInParallel(
            Map<Long, Map<TaskLocation, SeaTunnelMetricsContext>> partitioned) {
        List<Future<?>> futures = new ArrayList<>(partitioned.size());
        for (Map.Entry<Long, Map<TaskLocation, SeaTunnelMetricsContext>> entry :
                partitioned.entrySet()) {
            futures.add(
                    mergeExecutor.submit(
                            () ->
                                    updatePartition(
                                            entry.getKey(),
                                            current -> {
                                                if (current == null) current = new HashMap<>();
                                                current.putAll(entry.getValue());
                                                return current;
                                            })));
        }
        try {
            for (Future<?> future : futures) {
                future.get(MERGE_TIMEOUT_SECONDS, TimeUnit.SECONDS);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            cancelAll(futures);
            throw new SeaTunnelEngineException("Interrupted while merging metrics snapshot", e);
        } catch (ExecutionException e) {
            cancelAll(futures);
            throw new SeaTunnelEngineException("Failed to merge metrics snapshot", e.getCause());
        } catch (TimeoutException e) {
            cancelAll(futures);
            throw new SeaTunnelEngineException(
                    "Timed out after " + MERGE_TIMEOUT_SECONDS + "s while merging metrics snapshot",
                    e);
        }
    }

    private static void cancelAll(List<Future<?>> futures) {
        for (Future<?> future : futures) {
            future.cancel(true);
        }
    }

    private static ExecutorService createMergeExecutor(int partitionCount) {
        int parallelism = Math.min(Math.max(partitionCount, 1), MAX_MERGE_PARALLELISM);
        if (parallelism <= 1) {
            return null;
        }
        AtomicInteger threadIndex = new AtomicInteger();
        return Executors.newFixedThreadPool(
                parallelism,
                runnable -> {
                    Thread thread =
                            new Thread(
                                    runnable,
                                    "seatunnel-metrics-merge-" + threadIndex.incrementAndGet());
                    thread.setDaemon(true);
                    return thread;
                });
    }

    @Override
    public SeaTunnelMetricsContext get(TaskLocation taskLocation) {
        Map<TaskLocation, SeaTunnelMetricsContext> partitionMap =
                metricsImap.get(partition(taskLocation));
        if (partitionMap == null) {
            return null;
        }
        return partitionMap.get(taskLocation);
    }

    @Override
    public void remove(final TaskLocation taskLocation) {
        updatePartition(
                partition(taskLocation),
                current -> {
                    if (current == null || !current.containsKey(taskLocation)) {
                        throw NoOpUpdateException.INSTANCE;
                    }
                    Map<TaskLocation, SeaTunnelMetricsContext> updated = new HashMap<>(current);
                    updated.remove(taskLocation);
                    return updated.isEmpty() ? null : updated;
                });
    }

    @Override
    public void removePipeline(final PipelineLocation pipelineLocation) {
        for (long partition = 0; partition < partitionCount; partition++) {
            updatePartition(
                    partition,
                    current -> {
                        if (current == null || current.isEmpty()) {
                            throw NoOpUpdateException.INSTANCE;
                        }
                        boolean hasMatchingEntry = false;
                        for (TaskLocation taskLocation : current.keySet()) {
                            if (pipelineLocation.equals(
                                    taskLocation.getTaskGroupLocation().getPipelineLocation())) {
                                hasMatchingEntry = true;
                                break;
                            }
                        }
                        if (!hasMatchingEntry) {
                            throw NoOpUpdateException.INSTANCE;
                        }
                        Map<TaskLocation, SeaTunnelMetricsContext> updated = new HashMap<>(current);
                        updated.entrySet()
                                .removeIf(
                                        entry ->
                                                pipelineLocation.equals(
                                                        entry.getKey()
                                                                .getTaskGroupLocation()
                                                                .getPipelineLocation()));
                        return updated.isEmpty() ? null : updated;
                    });
        }
    }

    @Override
    public boolean containsPipeline(PipelineLocation pipelineLocation) {
        for (Map<TaskLocation, SeaTunnelMetricsContext> partitionMap : metricsImap.values()) {
            boolean found =
                    partitionMap.keySet().stream()
                            .anyMatch(
                                    taskLocation ->
                                            pipelineLocation.equals(
                                                    taskLocation
                                                            .getTaskGroupLocation()
                                                            .getPipelineLocation()));
            if (found) {
                return true;
            }
        }
        return false;
    }

    @Override
    public int size() {
        if (statsTrackingEnabled) {
            return Math.toIntExact(taskSnapshotCount.get());
        }
        long total = 0L;
        for (Map<TaskLocation, SeaTunnelMetricsContext> partitionMap : metricsImap.values()) {
            if (partitionMap != null) {
                total += partitionMap.size();
            }
        }
        return Math.toIntExact(total);
    }

    @Override
    public boolean isEmpty() {
        if (statsTrackingEnabled) {
            return taskSnapshotCount.get() == 0L;
        }
        return metricsImap.isEmpty();
    }

    @Override
    public int activePartitionKeyCount() {
        if (statsTrackingEnabled) {
            return Math.toIntExact(activePartitionKeyCount.get());
        }
        return metricsImap.size();
    }

    /**
     * Bounds Hazelcast 5.1's local compute retry loop so contention cannot indefinitely hold up a
     * final worker metrics report or pending pipeline cleanup. Each retry invokes this lambda again
     * with the latest bucket; exhaustion propagates to the existing report or cleanup failure path.
     *
     * <p>Keep the non-serializable lambda local: no new execution class needs to exist on an older
     * partition owner. Delegating the compare-and-set to Hazelcast also preserves its original
     * serialized expected value instead of reserializing a deserialized metrics map. Individual
     * Hazelcast invocations still use their configured timeouts.
     */
    private void updatePartition(
            long partition, UnaryOperator<Map<TaskLocation, SeaTunnelMetricsContext>> mutation) {
        AtomicInteger attempts = new AtomicInteger();
        try {
            metricsImap.compute(
                    partition,
                    (ignored, current) -> {
                        if (Thread.currentThread().isInterrupted()) {
                            throw new SeaTunnelEngineException(
                                    "Interrupted while updating metrics partition " + partition);
                        }
                        if (attempts.getAndIncrement() >= MAX_UPDATE_ATTEMPTS) {
                            throw new SeaTunnelEngineException(
                                    "Failed to update metrics partition "
                                            + partition
                                            + " after "
                                            + MAX_UPDATE_ATTEMPTS
                                            + " concurrent modifications");
                        }
                        return mutation.apply(current);
                    });
        } catch (NoOpUpdateException ignored) {
            // Partition had no matching entries; aborting before replace avoids a pointless CAS
            // write, backup replication, and EntryEvent broadcast.
        }
    }

    private static final class NoOpUpdateException extends RuntimeException {
        private static final NoOpUpdateException INSTANCE = new NoOpUpdateException();

        private NoOpUpdateException() {
            super(null, null, false, false);
        }
    }

    private long partition(TaskLocation taskLocation) {
        return HashUtils.bucketIndex(taskLocation.hashCode(), partitionCount);
    }

    @Override
    public void close() {
        removeMetricsListener();
        if (mergeExecutor != null) {
            mergeExecutor.shutdownNow();
            try {
                mergeExecutor.awaitTermination(MERGE_TIMEOUT_SECONDS, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
    }

    private void initStats() {
        removeMetricsListener();
        metricsListenerId = metricsImap.addEntryListener(new MetricsEntryListener(), true);
        statsInitializing.set(true);
        dirtyPartitionKeys.clear();

        Map<Long, RunningJobMetricsStats> snapshotStats = new HashMap<>();
        metricsImap.forEach(
                (partitionKey, metrics) ->
                        snapshotStats.put(partitionKey, toRunningJobMetricsStats(metrics)));

        Set<Long> dirtyKeysDuringSnapshot = new HashSet<>(dirtyPartitionKeys);
        for (Long partitionKey : dirtyKeysDuringSnapshot) {
            snapshotStats.put(
                    partitionKey, toRunningJobMetricsStats(metricsImap.get(partitionKey)));
        }

        synchronized (metricsStatsLock) {
            statsByPartitionKey.clear();
            activePartitionKeyCount.set(0L);
            taskSnapshotCount.set(0L);
            snapshotStats.forEach(this::replaceRunningJobMetricsStatsLocked);
            statsInitializing.set(false);

            Set<Long> postSnapshotDirtyKeys = new HashSet<>(dirtyPartitionKeys);
            dirtyPartitionKeys.clear();
            for (Long partitionKey : postSnapshotDirtyKeys) {
                replaceRunningJobMetricsStatsLocked(
                        partitionKey, toRunningJobMetricsStats(metricsImap.get(partitionKey)));
            }
        }
    }

    private RunningJobMetricsStats toRunningJobMetricsStats(
            Map<TaskLocation, SeaTunnelMetricsContext> metrics) {
        if (metrics == null || metrics.isEmpty()) {
            return RunningJobMetricsStats.EMPTY;
        }
        return new RunningJobMetricsStats(1L, metrics.size());
    }

    private void replaceRunningJobMetricsStatsLocked(
            Long partitionKey, RunningJobMetricsStats stats) {
        RunningJobMetricsStats currentStats = statsByPartitionKey.get(partitionKey);
        if (currentStats != null) {
            activePartitionKeyCount.addAndGet(-currentStats.partitionKeyCount);
            taskSnapshotCount.addAndGet(-currentStats.taskSnapshotCount);
        }

        if (stats.isEmpty()) {
            statsByPartitionKey.remove(partitionKey);
            return;
        }

        statsByPartitionKey.put(partitionKey, stats);
        activePartitionKeyCount.addAndGet(stats.partitionKeyCount);
        taskSnapshotCount.addAndGet(stats.taskSnapshotCount);
    }

    private void replaceRunningJobMetricsStats(
            Long partitionKey, Map<TaskLocation, SeaTunnelMetricsContext> metrics) {
        if (statsInitializing.get()) {
            dirtyPartitionKeys.add(partitionKey);
            return;
        }
        synchronized (metricsStatsLock) {
            if (statsInitializing.get()) {
                dirtyPartitionKeys.add(partitionKey);
                return;
            }
            replaceRunningJobMetricsStatsLocked(partitionKey, toRunningJobMetricsStats(metrics));
        }
    }

    private void removeMetricsListener() {
        if (metricsListenerId != null) {
            metricsImap.removeEntryListener(metricsListenerId);
            metricsListenerId = null;
        }
        statsInitializing.set(false);
        dirtyPartitionKeys.clear();
        synchronized (metricsStatsLock) {
            statsByPartitionKey.clear();
        }
        activePartitionKeyCount.set(0L);
        taskSnapshotCount.set(0L);
    }

    private final class MetricsEntryListener
            implements EntryAddedListener<Long, Map<TaskLocation, SeaTunnelMetricsContext>>,
                    EntryUpdatedListener<Long, Map<TaskLocation, SeaTunnelMetricsContext>>,
                    EntryRemovedListener<Long, Map<TaskLocation, SeaTunnelMetricsContext>> {

        @Override
        public void entryAdded(EntryEvent<Long, Map<TaskLocation, SeaTunnelMetricsContext>> event) {
            replaceRunningJobMetricsStats(event.getKey(), event.getValue());
        }

        @Override
        public void entryUpdated(
                EntryEvent<Long, Map<TaskLocation, SeaTunnelMetricsContext>> event) {
            replaceRunningJobMetricsStats(event.getKey(), event.getValue());
        }

        @Override
        public void entryRemoved(
                EntryEvent<Long, Map<TaskLocation, SeaTunnelMetricsContext>> event) {
            replaceRunningJobMetricsStats(event.getKey(), null);
        }
    }

    private static final class RunningJobMetricsStats {
        private static final RunningJobMetricsStats EMPTY = new RunningJobMetricsStats(0L, 0L);

        private final long partitionKeyCount;
        private final long taskSnapshotCount;

        private RunningJobMetricsStats(long partitionKeyCount, long taskSnapshotCount) {
            this.partitionKeyCount = partitionKeyCount;
            this.taskSnapshotCount = taskSnapshotCount;
        }

        private boolean isEmpty() {
            return partitionKeyCount == 0L && taskSnapshotCount == 0L;
        }
    }
}
