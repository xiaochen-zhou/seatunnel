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

package org.apache.seatunnel.connectors.seatunnel.cdc.mysql.source.multi;

import org.apache.seatunnel.api.source.SourceEvent;
import org.apache.seatunnel.api.source.SourceSplitEnumerator;
import org.apache.seatunnel.connectors.cdc.base.source.enumerator.HybridSplitAssigner;
import org.apache.seatunnel.connectors.cdc.base.source.enumerator.IncrementalSplitAssigner;
import org.apache.seatunnel.connectors.cdc.base.source.enumerator.SplitAssigner;
import org.apache.seatunnel.connectors.cdc.base.source.enumerator.state.HybridPendingSplitsState;
import org.apache.seatunnel.connectors.cdc.base.source.enumerator.state.PendingSplitsState;
import org.apache.seatunnel.connectors.cdc.base.source.enumerator.state.SnapshotPhaseState;
import org.apache.seatunnel.connectors.cdc.base.source.event.SnapshotSplitWatermark;
import org.apache.seatunnel.connectors.cdc.base.source.split.SourceSplitBase;

import lombok.extern.slf4j.Slf4j;

import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeSet;
import java.util.stream.Collectors;

/**
 * Coordinates snapshot and incremental split assignment across multiple physical MySQL instances
 * inside a single SeaTunnel source.
 *
 * <p>Each physical instance owns an independent {@link SplitAssigner} (and therefore transitions
 * from snapshot to binlog streaming on its own timeline without waiting for slower instances).
 * Snapshot splits are dispatched round-robin to readers awaiting snapshot work, while incremental
 * splits are distributed across all registered readers by least incremental load so that even when
 * {@code parallelism < instanceCount}, every instance's binlog stream runs concurrently without
 * starving remaining snapshot or incremental splits.
 */
@Slf4j
public class MultiInstanceMySqlEnumerator
        implements SourceSplitEnumerator<
                MultiInstanceSourceSplit, MultiInstancePendingSplitsState> {

    private final SourceSplitEnumerator.Context<MultiInstanceSourceSplit> context;
    private final LinkedHashMap<String, SplitAssigner> assigners;
    private final List<String> instanceIds;

    /** Readers currently available for the next snapshot split (or awaiting NoMoreSplits). */
    private final TreeSet<Integer> readersAwaitingSplit = new TreeSet<>();

    /** Number of incremental splits currently assigned per subtask for balanced distribution. */
    private final Map<Integer, Integer> assignedIncrementalCounts = new HashMap<>();

    /**
     * Hybrid instances whose snapshot phase has finished and passed its completion checkpoint, so
     * their {@link HybridSplitAssigner#getNext()} is guaranteed to emit only incremental splits.
     */
    private final Set<String> snapshotCompletedInstances = new HashSet<>();

    /** Checkpoint id that will mark each hybrid instance's snapshot phase completed upon ack. */
    private final Map<String, Long> pendingSnapshotFinishCheckpoints = new HashMap<>();

    private int nextInstanceCursor = 0;
    private volatile boolean running = false;

    public MultiInstanceMySqlEnumerator(
            SourceSplitEnumerator.Context<MultiInstanceSourceSplit> context,
            LinkedHashMap<String, SplitAssigner> assigners) {
        this(context, assigners, Collections.emptySet());
    }

    public MultiInstanceMySqlEnumerator(
            SourceSplitEnumerator.Context<MultiInstanceSourceSplit> context,
            LinkedHashMap<String, SplitAssigner> assigners,
            Set<String> preCompletedSnapshotInstances) {
        this.context = context;
        this.assigners = new LinkedHashMap<>(assigners);
        this.instanceIds = new ArrayList<>(assigners.keySet());
        if (preCompletedSnapshotInstances != null) {
            this.snapshotCompletedInstances.addAll(preCompletedSnapshotInstances);
        }
    }

    @Override
    public void open() {
        for (Map.Entry<String, SplitAssigner> entry : assigners.entrySet()) {
            log.info("Opening split assigner for MySQL instance '{}'.", entry.getKey());
            entry.getValue().open();
        }
    }

    @Override
    public synchronized void run() throws Exception {
        this.running = true;
        assignSplits();
    }

    @Override
    public synchronized void handleSplitRequest(int subtaskId) {
        if (!context.registeredReaders().contains(subtaskId)) {
            return;
        }
        readersAwaitingSplit.add(subtaskId);
        if (running) {
            assignSplits();
        }
    }

    @Override
    public synchronized void addSplitsBack(List<MultiInstanceSourceSplit> splits, int subtaskId) {
        if (splits == null || splits.isEmpty()) {
            return;
        }
        log.debug("Enumerator adds splits back from subtask {}: {}", subtaskId, splits);

        Map<String, List<SourceSplitBase>> grouped = new LinkedHashMap<>();
        int returnedIncremental = 0;
        for (MultiInstanceSourceSplit split : splits) {
            if (split.isIncrementalSplit()) {
                returnedIncremental++;
            }
            grouped.computeIfAbsent(split.getInstanceId(), k -> new ArrayList<>())
                    .add(split.getDelegate());
        }
        if (returnedIncremental > 0) {
            final int decrement = returnedIncremental;
            assignedIncrementalCounts.computeIfPresent(
                    subtaskId, (k, count) -> Math.max(0, count - decrement));
        }

        synchronized (context) {
            for (Map.Entry<String, List<SourceSplitBase>> entry : grouped.entrySet()) {
                SplitAssigner assigner = assigners.get(entry.getKey());
                if (assigner == null) {
                    log.warn(
                            "Skipping {} restored split(s) for removed MySQL instance '{}'.",
                            entry.getValue().size(),
                            entry.getKey());
                    continue;
                }
                assigner.addSplits(entry.getValue());
            }
        }

        if (running) {
            assignSplits();
        }
    }

    @Override
    public int currentUnassignedSplitSize() {
        return 0;
    }

    @Override
    public void registerReader(int subtaskId) {
        // registeredReaders() is managed by context
    }

    @Override
    public synchronized void handleSourceEvent(int subtaskId, SourceEvent sourceEvent) {
        if (sourceEvent instanceof MultiInstanceCompletedSnapshotSplitsReportEvent) {
            MultiInstanceCompletedSnapshotSplitsReportEvent reportEvent =
                    (MultiInstanceCompletedSnapshotSplitsReportEvent) sourceEvent;
            String instanceId = reportEvent.getInstanceId();
            List<SnapshotSplitWatermark> watermarks =
                    reportEvent.getCompletedSnapshotSplitWatermarks();
            SplitAssigner assigner = assigners.get(instanceId);
            if (assigner == null) {
                log.warn(
                        "Received completed snapshot split report for unknown instance '{}' from subtask {}.",
                        instanceId,
                        subtaskId);
                return;
            }
            synchronized (context) {
                assigner.onCompletedSplits(watermarks);
            }
            List<String> delegateSplitIds =
                    watermarks.stream()
                            .map(SnapshotSplitWatermark::getSplitId)
                            .collect(Collectors.toList());
            context.sendEventToSourceReader(
                    subtaskId,
                    new MultiInstanceCompletedSnapshotSplitsAckEvent(instanceId, delegateSplitIds));
            if (running) {
                assignSplits();
            }
        } else if (sourceEvent instanceof MultiInstanceCompletedSnapshotPhaseEvent) {
            MultiInstanceCompletedSnapshotPhaseEvent phaseEvent =
                    (MultiInstanceCompletedSnapshotPhaseEvent) sourceEvent;
            SplitAssigner assigner = assigners.get(phaseEvent.getInstanceId());
            if (assigner instanceof HybridSplitAssigner) {
                synchronized (context) {
                    ((HybridSplitAssigner<?>) assigner)
                            .completedSnapshotPhase(phaseEvent.getTableIds());
                }
                log.info(
                        "Cleaned snapshot phase state for instance '{}' tables {}.",
                        phaseEvent.getInstanceId(),
                        phaseEvent.getTableIds());
            }
        }
    }

    @Override
    public MultiInstancePendingSplitsState snapshotState(long checkpointId) {
        LinkedHashMap<String, PendingSplitsState> states = new LinkedHashMap<>();
        synchronized (context) {
            for (Map.Entry<String, SplitAssigner> entry : assigners.entrySet()) {
                String instanceId = entry.getKey();
                PendingSplitsState state = entry.getValue().snapshotState(checkpointId);
                states.put(instanceId, state);
                if (state instanceof HybridPendingSplitsState) {
                    SnapshotPhaseState ss =
                            ((HybridPendingSplitsState) state).getSnapshotPhaseState();
                    if (ss.isAssignerCompleted()) {
                        snapshotCompletedInstances.add(instanceId);
                        pendingSnapshotFinishCheckpoints.remove(instanceId);
                    } else if (ss.getRemainingTables().isEmpty()
                            && ss.getRemainingSplits().isEmpty()
                            && ss.getAssignedSplits().size()
                                    == ss.getSplitCompletedOffsets().size()) {
                        pendingSnapshotFinishCheckpoints.putIfAbsent(instanceId, checkpointId);
                    }
                }
            }
        }
        return new MultiInstancePendingSplitsState(states);
    }

    @Override
    public synchronized void notifyCheckpointComplete(long checkpointId) {
        synchronized (context) {
            for (Map.Entry<String, SplitAssigner> entry : assigners.entrySet()) {
                String instanceId = entry.getKey();
                entry.getValue().notifyCheckpointComplete(checkpointId);
                Long finishCheckpointId = pendingSnapshotFinishCheckpoints.get(instanceId);
                if (finishCheckpointId != null && checkpointId >= finishCheckpointId) {
                    snapshotCompletedInstances.add(instanceId);
                    pendingSnapshotFinishCheckpoints.remove(instanceId);
                }
            }
        }
        if (running) {
            assignSplits();
        }
    }

    @Override
    public void close() {
        log.info("Closing multi-instance enumerator for {} instances...", assigners.size());
        for (SplitAssigner assigner : assigners.values()) {
            assigner.close();
        }
    }

    private void assignSplits() {
        pruneUnregisteredReaders();

        // Always dispatch ready incremental splits across registered readers immediately so that
        // fast instances enter binlog streaming without waiting for slower instances' snapshots.
        dispatchReadyIncrementalSplits();

        if (readersAwaitingSplit.isEmpty()) {
            return;
        }

        while (!readersAwaitingSplit.isEmpty()) {
            Optional<MultiInstanceSourceSplit> nextSplit = pollNextSplitRoundRobin();
            if (!nextSplit.isPresent()) {
                if (anyAssignerWaitingForCompletedSplits()) {
                    break;
                }
                Iterator<Integer> awaiting = readersAwaitingSplit.iterator();
                while (awaiting.hasNext()) {
                    int subtaskId = awaiting.next();
                    if (context.registeredReaders().contains(subtaskId)) {
                        log.info(
                                "No more splits available across all instances, signal no more splits to subtask {}.",
                                subtaskId);
                        context.signalNoMoreSplits(subtaskId);
                    }
                    awaiting.remove();
                }
                break;
            }

            MultiInstanceSourceSplit split = nextSplit.get();
            if (split.isIncrementalSplit()) {
                if (!assignIncrementalSplit(split)) {
                    break;
                }
            } else {
                Integer targetSubtask = readersAwaitingSplit.pollFirst();
                if (targetSubtask == null) {
                    break;
                }
                context.assignSplit(targetSubtask, split);
                log.debug(
                        "Assigned snapshot split {} (instance '{}') to subtask {}.",
                        split.splitId(),
                        split.getInstanceId(),
                        targetSubtask);
            }
        }
    }

    /**
     * Dispatches any already-ready incremental splits without ever pulling a snapshot split: for an
     * {@link IncrementalSplitAssigner}, every split is incremental; for a {@link
     * HybridSplitAssigner}, when {@code !waitingForCompletedSplits()} all snapshot splits have
     * already been assigned and completed, so {@code getNext()} yields either an incremental split
     * or empty.
     */
    private void dispatchReadyIncrementalSplits() {
        if (context.registeredReaders().isEmpty()) {
            return;
        }
        for (String instanceId : instanceIds) {
            SplitAssigner assigner = assigners.get(instanceId);
            boolean readyForIncremental =
                    assigner instanceof IncrementalSplitAssigner
                            || (assigner instanceof HybridSplitAssigner
                                    && snapshotCompletedInstances.contains(instanceId));
            if (!readyForIncremental) {
                continue;
            }
            while (true) {
                Optional<SourceSplitBase> next;
                synchronized (context) {
                    next = assigner.getNext();
                }
                if (!next.isPresent()) {
                    break;
                }
                SourceSplitBase split = next.get();
                if (!split.isIncrementalSplit()) {
                    // Defensive guard: never hold a snapshot split outside the assigner.
                    synchronized (context) {
                        assigner.addSplits(Collections.singletonList(split));
                    }
                    break;
                }
                if (!assignIncrementalSplit(new MultiInstanceSourceSplit(instanceId, split))) {
                    return;
                }
            }
        }
    }

    private boolean assignIncrementalSplit(MultiInstanceSourceSplit split) {
        Integer targetSubtask = pickLeastLoadedRegisteredReader();
        if (targetSubtask == null) {
            synchronized (context) {
                assigners
                        .get(split.getInstanceId())
                        .addSplits(Collections.singletonList(split.getDelegate()));
            }
            return false;
        }
        context.assignSplit(targetSubtask, split);
        assignedIncrementalCounts.merge(targetSubtask, 1, Integer::sum);
        log.info(
                "Assigned incremental split {} (instance '{}') to subtask {} (total incremental splits on subtask={}).",
                split.splitId(),
                split.getInstanceId(),
                targetSubtask,
                assignedIncrementalCounts.get(targetSubtask));
        return true;
    }

    private void pruneUnregisteredReaders() {
        Set<Integer> registered = context.registeredReaders();
        readersAwaitingSplit.removeIf(id -> !registered.contains(id));
    }

    private Optional<MultiInstanceSourceSplit> pollNextSplitRoundRobin() {
        int count = instanceIds.size();
        if (count == 0) {
            return Optional.empty();
        }
        synchronized (context) {
            for (int offset = 0; offset < count; offset++) {
                int idx = (nextInstanceCursor + offset) % count;
                String instanceId = instanceIds.get(idx);
                Optional<SourceSplitBase> split = assigners.get(instanceId).getNext();
                if (split.isPresent()) {
                    nextInstanceCursor = (idx + 1) % count;
                    return Optional.of(new MultiInstanceSourceSplit(instanceId, split.get()));
                }
            }
        }
        return Optional.empty();
    }

    private boolean anyAssignerWaitingForCompletedSplits() {
        synchronized (context) {
            for (SplitAssigner assigner : assigners.values()) {
                if (assigner.waitingForCompletedSplits()) {
                    return true;
                }
            }
        }
        return false;
    }

    private Integer pickLeastLoadedRegisteredReader() {
        Set<Integer> registered = context.registeredReaders();
        if (registered.isEmpty()) {
            return null;
        }
        return registered.stream()
                .min(
                        Comparator.comparingInt(
                                        (Integer id) ->
                                                assignedIncrementalCounts.getOrDefault(id, 0))
                                .thenComparingInt(Integer::intValue))
                .orElse(null);
    }
}
