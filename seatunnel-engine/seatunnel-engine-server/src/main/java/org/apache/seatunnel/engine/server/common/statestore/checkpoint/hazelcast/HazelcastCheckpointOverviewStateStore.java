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

package org.apache.seatunnel.engine.server.common.statestore.checkpoint.hazelcast;

import org.apache.seatunnel.engine.core.checkpoint.CheckpointOverview;
import org.apache.seatunnel.engine.core.checkpoint.PipelineCheckpointOverview;
import org.apache.seatunnel.engine.server.common.statestore.checkpoint.CheckpointOverviewStateStore;

import com.hazelcast.core.EntryEvent;
import com.hazelcast.map.EntryProcessor;
import com.hazelcast.map.ExtendedMapEntry;
import com.hazelcast.map.IMap;
import com.hazelcast.map.listener.EntryAddedListener;
import com.hazelcast.map.listener.EntryExpiredListener;
import com.hazelcast.map.listener.EntryRemovedListener;
import com.hazelcast.map.listener.EntryUpdatedListener;

import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;

/** Hazelcast-backed implementation of {@link CheckpointOverviewStateStore}. */
public class HazelcastCheckpointOverviewStateStore
        implements CheckpointOverviewStateStore, AutoCloseable {

    private final IMap<Long, CheckpointOverview> overviewMap;
    private final AtomicLong overviewJobCount = new AtomicLong();
    private final AtomicLong inProgressCheckpointCount = new AtomicLong();
    private final AtomicLong retainedHistoryCount = new AtomicLong();
    private final Object overviewStatsLock = new Object();
    private final Set<Long> dirtyJobIds = ConcurrentHashMap.newKeySet();
    private final Map<Long, CheckpointOverviewStats> statsByJobId = new HashMap<>();
    private final AtomicBoolean statsInitializing = new AtomicBoolean(false);
    private volatile UUID overviewListenerId;

    public HazelcastCheckpointOverviewStateStore(IMap<Long, CheckpointOverview> overviewMap) {
        this.overviewMap = Objects.requireNonNull(overviewMap, "overviewMap");
        initStats();
    }

    @Override
    public CheckpointOverview get(Long jobId) {
        return overviewMap.get(jobId);
    }

    @Override
    public void put(Long jobId, CheckpointOverview overview) {
        overviewMap.put(jobId, overview);
    }

    @Override
    public CheckpointOverview putIfAbsent(Long jobId, CheckpointOverview overview) {
        return overviewMap.putIfAbsent(jobId, overview);
    }

    @Override
    public void remove(Long jobId) {
        overviewMap.remove(jobId);
    }

    @Override
    public void remove(Long jobId, long executionRound) {
        Objects.requireNonNull(jobId, "jobId");
        overviewMap.executeOnKey(
                jobId, new TerminalCleanupEntryProcessor(executionRound, true, 0L, false));
    }

    @Override
    public void expire(Long jobId, long ttl, TimeUnit timeUnit) {
        Objects.requireNonNull(jobId, "jobId");
        if (ttl <= 0L) {
            overviewMap.remove(jobId);
            return;
        }
        Objects.requireNonNull(timeUnit, "timeUnit");
        expire(jobId, 0L, ttl, timeUnit, false);
    }

    @Override
    public void expire(
            Long jobId,
            long executionRound,
            long ttl,
            TimeUnit timeUnit,
            boolean preserveEarlierDeadline) {
        Objects.requireNonNull(jobId, "jobId");
        if (ttl <= 0L) {
            remove(jobId, executionRound);
            return;
        }
        Objects.requireNonNull(timeUnit, "timeUnit");
        long ttlMillis = timeUnit.toMillis(ttl);
        if (ttlMillis <= 0L) {
            remove(jobId, executionRound);
            return;
        }
        overviewMap.executeOnKey(
                jobId,
                new TerminalCleanupEntryProcessor(
                        executionRound, false, ttlMillis, preserveEarlierDeadline));
    }

    @Override
    public void startRound(Long jobId, long executionRound) {
        Objects.requireNonNull(jobId, "jobId");
        overviewMap.executeOnKey(jobId, new StartRoundEntryProcessor(executionRound));
    }

    private static boolean clearResidualInProgress(CheckpointOverview overview) {
        boolean modified = false;
        for (PipelineCheckpointOverview pipeline : overview.getPipelines().values()) {
            if (pipeline != null
                    && (pipeline.getCounts().getInProgress() > 0L
                            || !pipeline.getInProgress().isEmpty())) {
                pipeline.getCounts().setInProgress(0L);
                pipeline.getInProgress().clear();
                modified = true;
            }
        }
        return modified;
    }

    @Override
    public boolean containsKey(Long jobId) {
        return overviewMap.containsKey(jobId);
    }

    @Override
    public boolean isEmpty() {
        return overviewJobCount.get() == 0L;
    }

    @Override
    public int size() {
        return Math.toIntExact(overviewJobCount.get());
    }

    @Override
    public void updateOverview(
            long jobId, int pipelineId, Consumer<PipelineCheckpointOverview> updater) {
        overviewMap.compute(
                jobId,
                (id, overview) -> {
                    CheckpointOverview snapshot =
                            overview == null ? new CheckpointOverview(jobId) : overview;
                    snapshot.setExpireAtMillis(0L);
                    PipelineCheckpointOverview pipeline = snapshot.getOrCreatePipeline(pipelineId);
                    updater.accept(pipeline);
                    snapshot.setUpdatedAt(System.currentTimeMillis());
                    return snapshot;
                });
    }

    @Override
    public void updateOverview(
            long jobId,
            int pipelineId,
            long executionRound,
            boolean createIfAbsent,
            boolean allowTerminalUpdate,
            SerializablePipelineUpdater updater) {
        overviewMap.executeOnKey(
                jobId,
                new UpdateOverviewEntryProcessor(
                        jobId,
                        pipelineId,
                        executionRound,
                        createIfAbsent,
                        allowTerminalUpdate,
                        updater));
    }

    private static void setEntryValueWithTtl(
            Map.Entry<Long, CheckpointOverview> entry, CheckpointOverview value, long ttlMillis) {
        if (entry instanceof ExtendedMapEntry) {
            ((ExtendedMapEntry<Long, CheckpointOverview>) entry)
                    .setValue(value, ttlMillis, TimeUnit.MILLISECONDS);
        } else {
            entry.setValue(value);
        }
    }

    private static final class UpdateOverviewEntryProcessor
            implements EntryProcessor<Long, CheckpointOverview, Void> {

        private static final long serialVersionUID = 1L;

        private final long jobId;
        private final int pipelineId;
        private final long executionRound;
        private final boolean createIfAbsent;
        private final boolean allowTerminalUpdate;
        private final SerializablePipelineUpdater updater;

        private UpdateOverviewEntryProcessor(
                long jobId,
                int pipelineId,
                long executionRound,
                boolean createIfAbsent,
                boolean allowTerminalUpdate,
                SerializablePipelineUpdater updater) {
            this.jobId = jobId;
            this.pipelineId = pipelineId;
            this.executionRound = executionRound;
            this.createIfAbsent = createIfAbsent;
            this.allowTerminalUpdate = allowTerminalUpdate;
            this.updater = updater;
        }

        @Override
        public Void process(Map.Entry<Long, CheckpointOverview> entry) {
            CheckpointOverview overview = entry.getValue();
            long now = System.currentTimeMillis();
            if (overview == null) {
                if (!createIfAbsent) {
                    return null;
                }
                overview = new CheckpointOverview(jobId);
                overview.setOwnerInitializationTimestamp(executionRound);
                overview.setExpireAtMillis(0L);
                updater.accept(overview.getOrCreatePipeline(pipelineId));
                overview.setUpdatedAt(now);
                setEntryValueWithTtl(entry, overview, 0L);
                return null;
            }

            long currentRound = overview.getOwnerInitializationTimestamp();
            if (executionRound > 0L && currentRound > executionRound) {
                return null;
            }

            if (executionRound > 0L && executionRound > currentRound) {
                overview.setOwnerInitializationTimestamp(executionRound);
                overview.setExpireAtMillis(0L);
            } else if (overview.getExpireAtMillis() > 0L) {
                if (!allowTerminalUpdate) {
                    return null;
                }
                long remainingMillis = overview.getExpireAtMillis() - now;
                if (remainingMillis <= 0L) {
                    entry.setValue(null);
                    return null;
                }
                updater.accept(overview.getOrCreatePipeline(pipelineId));
                overview.setUpdatedAt(now);
                setEntryValueWithTtl(entry, overview, remainingMillis);
                return null;
            }

            if (executionRound > 0L && currentRound == 0L) {
                overview.setOwnerInitializationTimestamp(executionRound);
            }
            updater.accept(overview.getOrCreatePipeline(pipelineId));
            overview.setUpdatedAt(now);
            setEntryValueWithTtl(entry, overview, 0L);
            return null;
        }
    }

    private static final class StartRoundEntryProcessor
            implements EntryProcessor<Long, CheckpointOverview, Void> {

        private static final long serialVersionUID = 1L;

        private final long executionRound;

        private StartRoundEntryProcessor(long executionRound) {
            this.executionRound = executionRound;
        }

        @Override
        public Void process(Map.Entry<Long, CheckpointOverview> entry) {
            CheckpointOverview overview = entry.getValue();
            if (overview == null) {
                return null;
            }
            if (executionRound > 0L
                    && overview.getOwnerInitializationTimestamp() > executionRound) {
                return null;
            }
            if (executionRound > 0L) {
                overview.setOwnerInitializationTimestamp(executionRound);
            }
            overview.setExpireAtMillis(0L);
            overview.setUpdatedAt(System.currentTimeMillis());
            setEntryValueWithTtl(entry, overview, 0L);
            return null;
        }
    }

    private static final class TerminalCleanupEntryProcessor
            implements EntryProcessor<Long, CheckpointOverview, Void> {

        private static final long serialVersionUID = 1L;

        private final long executionRound;
        private final boolean removeImmediately;
        private final long ttlMillis;
        private final boolean preserveEarlierDeadline;

        private TerminalCleanupEntryProcessor(
                long executionRound,
                boolean removeImmediately,
                long ttlMillis,
                boolean preserveEarlierDeadline) {
            this.executionRound = executionRound;
            this.removeImmediately = removeImmediately;
            this.ttlMillis = ttlMillis;
            this.preserveEarlierDeadline = preserveEarlierDeadline;
        }

        @Override
        public Void process(Map.Entry<Long, CheckpointOverview> entry) {
            CheckpointOverview overview = entry.getValue();
            if (overview == null) {
                return null;
            }
            if (executionRound > 0L
                    && overview.getOwnerInitializationTimestamp() > executionRound) {
                return null;
            }
            if (removeImmediately || ttlMillis <= 0L) {
                entry.setValue(null);
                return null;
            }
            long now = System.currentTimeMillis();
            boolean clearedInProgress = clearResidualInProgress(overview);
            long targetExpireAt = now + ttlMillis;
            long existingExpireAt = overview.getExpireAtMillis();
            if (preserveEarlierDeadline && existingExpireAt > 0L) {
                if (!clearedInProgress && existingExpireAt <= targetExpireAt) {
                    return null;
                }
                targetExpireAt = Math.min(existingExpireAt, targetExpireAt);
            }
            long remainingMillis = targetExpireAt - now;
            if (remainingMillis <= 0L) {
                entry.setValue(null);
                return null;
            }
            if (executionRound > 0L && overview.getOwnerInitializationTimestamp() == 0L) {
                overview.setOwnerInitializationTimestamp(executionRound);
            }
            overview.setExpireAtMillis(targetExpireAt);
            overview.setUpdatedAt(now);
            setEntryValueWithTtl(entry, overview, remainingMillis);
            return null;
        }
    }

    @Override
    public long getOverviewJobCount() {
        return overviewJobCount.get();
    }

    @Override
    public long getInProgressCheckpointCount() {
        return inProgressCheckpointCount.get();
    }

    @Override
    public long getRetainedHistoryCount() {
        return retainedHistoryCount.get();
    }

    @Override
    public void close() {
        removeOverviewListener();
    }

    private void initStats() {
        removeOverviewListener();
        overviewListenerId =
                overviewMap.addEntryListener(new CheckpointOverviewEntryListener(), true);
        statsInitializing.set(true);
        dirtyJobIds.clear();

        Map<Long, CheckpointOverviewStats> snapshotStats = new HashMap<>();
        overviewMap.forEach(
                (jobId, overview) -> snapshotStats.put(jobId, toOverviewStats(overview)));

        Set<Long> dirtyJobIdsDuringSnapshot = new HashSet<>(dirtyJobIds);
        for (Long jobId : dirtyJobIdsDuringSnapshot) {
            snapshotStats.put(jobId, toOverviewStats(overviewMap.get(jobId)));
        }

        synchronized (overviewStatsLock) {
            statsByJobId.clear();
            overviewJobCount.set(0L);
            inProgressCheckpointCount.set(0L);
            retainedHistoryCount.set(0L);
            snapshotStats.forEach(this::replaceOverviewStatsLocked);
            statsInitializing.set(false);

            Set<Long> postSnapshotDirtyJobIds = new HashSet<>(dirtyJobIds);
            dirtyJobIds.clear();
            for (Long jobId : postSnapshotDirtyJobIds) {
                replaceOverviewStatsLocked(jobId, toOverviewStats(overviewMap.get(jobId)));
            }
        }
    }

    private void removeOverviewListener() {
        if (overviewListenerId != null) {
            overviewMap.removeEntryListener(overviewListenerId);
            overviewListenerId = null;
        }
        statsInitializing.set(false);
        dirtyJobIds.clear();
        synchronized (overviewStatsLock) {
            statsByJobId.clear();
        }
        overviewJobCount.set(0L);
        inProgressCheckpointCount.set(0L);
        retainedHistoryCount.set(0L);
    }

    private CheckpointOverviewStats toOverviewStats(CheckpointOverview overview) {
        if (overview == null) {
            return CheckpointOverviewStats.EMPTY;
        }
        return new CheckpointOverviewStats(
                1L, getInProgressCount(overview), getHistoryCount(overview));
    }

    private void replaceOverviewStatsLocked(Long jobId, CheckpointOverviewStats stats) {
        CheckpointOverviewStats currentStats = statsByJobId.get(jobId);
        if (currentStats != null) {
            overviewJobCount.addAndGet(-currentStats.jobCount);
            inProgressCheckpointCount.addAndGet(-currentStats.inProgressCheckpointCount);
            retainedHistoryCount.addAndGet(-currentStats.retainedHistoryCount);
        }

        if (stats.isEmpty()) {
            statsByJobId.remove(jobId);
            return;
        }

        statsByJobId.put(jobId, stats);
        overviewJobCount.addAndGet(stats.jobCount);
        inProgressCheckpointCount.addAndGet(stats.inProgressCheckpointCount);
        retainedHistoryCount.addAndGet(stats.retainedHistoryCount);
    }

    private long getInProgressCount(CheckpointOverview overview) {
        return overview.getPipelines().values().stream()
                .filter(Objects::nonNull)
                .mapToLong(pipelineOverview -> pipelineOverview.getInProgress().size())
                .sum();
    }

    private long getHistoryCount(CheckpointOverview overview) {
        return overview.getPipelines().values().stream()
                .filter(Objects::nonNull)
                .map(PipelineCheckpointOverview::getHistory)
                .filter(Objects::nonNull)
                .mapToLong(Collection::size)
                .sum();
    }

    private void replaceOverviewStats(Long jobId, CheckpointOverview overview) {
        if (statsInitializing.get()) {
            dirtyJobIds.add(jobId);
            return;
        }
        synchronized (overviewStatsLock) {
            if (statsInitializing.get()) {
                dirtyJobIds.add(jobId);
                return;
            }
            replaceOverviewStatsLocked(jobId, toOverviewStats(overview));
        }
    }

    private final class CheckpointOverviewEntryListener
            implements EntryAddedListener<Long, CheckpointOverview>,
                    EntryUpdatedListener<Long, CheckpointOverview>,
                    EntryRemovedListener<Long, CheckpointOverview>,
                    EntryExpiredListener<Long, CheckpointOverview> {

        @Override
        public void entryAdded(EntryEvent<Long, CheckpointOverview> event) {
            replaceOverviewStats(event.getKey(), event.getValue());
        }

        @Override
        public void entryUpdated(EntryEvent<Long, CheckpointOverview> event) {
            replaceOverviewStats(event.getKey(), event.getValue());
        }

        @Override
        public void entryRemoved(EntryEvent<Long, CheckpointOverview> event) {
            replaceOverviewStats(event.getKey(), null);
        }

        @Override
        public void entryExpired(EntryEvent<Long, CheckpointOverview> event) {
            replaceOverviewStats(event.getKey(), null);
        }
    }

    private static final class CheckpointOverviewStats {
        private static final CheckpointOverviewStats EMPTY =
                new CheckpointOverviewStats(0L, 0L, 0L);

        private final long jobCount;
        private final long inProgressCheckpointCount;
        private final long retainedHistoryCount;

        private CheckpointOverviewStats(
                long jobCount, long inProgressCheckpointCount, long retainedHistoryCount) {
            this.jobCount = jobCount;
            this.inProgressCheckpointCount = inProgressCheckpointCount;
            this.retainedHistoryCount = retainedHistoryCount;
        }

        private boolean isEmpty() {
            return jobCount == 0L && inProgressCheckpointCount == 0L && retainedHistoryCount == 0L;
        }
    }
}
