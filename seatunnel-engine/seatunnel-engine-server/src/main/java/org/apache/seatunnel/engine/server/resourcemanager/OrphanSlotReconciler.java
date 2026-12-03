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

package org.apache.seatunnel.engine.server.resourcemanager;

import org.apache.seatunnel.common.utils.ExceptionUtils;
import org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SlotProfile;
import org.apache.seatunnel.engine.server.resourcemanager.worker.WorkerProfile;
import org.apache.seatunnel.engine.server.service.slot.WrongTargetSlotException;

import com.hazelcast.cluster.Address;
import lombok.Getter;
import lombok.extern.slf4j.Slf4j;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import java.util.function.LongSupplier;
import java.util.function.Supplier;

/**
 * Master-side reconciler that detects and reclaims orphan worker slots not referenced by any active
 * master slot ownership table ({@code ownedSlotProfilesIMap} or non-superseded {@code
 * preApplyResourceFutures}).
 *
 * <p>Uses only existing worker heartbeats ({@link WorkerProfile}) and {@code ReleaseSlotOperation}
 * via {@link ResourceManager#releaseResource(long, SlotProfile)}, requiring no worker-side upgrade
 * or protocol change.
 *
 * <p>Safety invariants:
 *
 * <ol>
 *   <li>Runs only when the master is active and post-failover job restoration has completed.
 *   <li>Captures in-flight allocation job IDs both before and after snapshotting worker profiles,
 *       and snapshots master ownership AFTER worker profiles to prevent racing with newly granted
 *       slots.
 *   <li>Aborts the entire round without touching suspect state if snapshot collection fails (never
 *       treats an unreadable ownership map as empty).
 *   <li>Requires at least two consecutive scans AND continuous observation >= {@code graceMillis}
 *       before reclaiming any slot.
 *   <li>Handles per-slot {@link WrongTargetSlotException} (already released/reassigned on worker)
 *       and transient failures independently so one slot never blocks reclaiming others.
 * </ol>
 */
@Slf4j
public class OrphanSlotReconciler {

    private static final int MIN_CONSECUTIVE_OBSERVATIONS = 2;
    private static final int RELEASE_BATCH_SIZE = 32;
    private static final long RELEASE_TIMEOUT_SECONDS = 10L;

    private final boolean enabled;
    private final long graceMillis;
    private final boolean dryRun;
    private final BooleanSupplier masterReadyCheck;
    private final Supplier<ResourceManager> resourceManagerSupplier;
    private final Supplier<Set<Long>> coordinatorProtectedJobIdsSupplier;
    private final Supplier<ValidSlotSnapshot> validSlotSnapshotSupplier;
    private final LongSupplier clockMillis;

    private final Map<SlotProfile, SuspectRecord> suspectSlots = new ConcurrentHashMap<>();

    public OrphanSlotReconciler(
            boolean enabled,
            long graceMillis,
            boolean dryRun,
            BooleanSupplier masterReadyCheck,
            Supplier<ResourceManager> resourceManagerSupplier,
            Supplier<Set<Long>> coordinatorProtectedJobIdsSupplier,
            Supplier<ValidSlotSnapshot> validSlotSnapshotSupplier) {
        this(
                enabled,
                graceMillis,
                dryRun,
                masterReadyCheck,
                resourceManagerSupplier,
                coordinatorProtectedJobIdsSupplier,
                validSlotSnapshotSupplier,
                System::currentTimeMillis);
    }

    public OrphanSlotReconciler(
            boolean enabled,
            long graceMillis,
            boolean dryRun,
            BooleanSupplier masterReadyCheck,
            Supplier<ResourceManager> resourceManagerSupplier,
            Supplier<Set<Long>> coordinatorProtectedJobIdsSupplier,
            Supplier<ValidSlotSnapshot> validSlotSnapshotSupplier,
            LongSupplier clockMillis) {
        this.enabled = enabled;
        this.graceMillis = Math.max(0L, graceMillis);
        this.dryRun = dryRun;
        this.masterReadyCheck = Objects.requireNonNull(masterReadyCheck, "masterReadyCheck");
        this.resourceManagerSupplier =
                Objects.requireNonNull(resourceManagerSupplier, "resourceManagerSupplier");
        this.coordinatorProtectedJobIdsSupplier =
                Objects.requireNonNull(
                        coordinatorProtectedJobIdsSupplier, "coordinatorProtectedJobIdsSupplier");
        this.validSlotSnapshotSupplier =
                Objects.requireNonNull(validSlotSnapshotSupplier, "validSlotSnapshotSupplier");
        this.clockMillis = Objects.requireNonNull(clockMillis, "clockMillis");
    }

    /** Clears all cached suspect observations (called on master step-down / reset). */
    public void clear() {
        suspectSlots.clear();
    }

    public int getSuspectCount() {
        return suspectSlots.size();
    }

    /** Executes one reconciliation tick synchronously. */
    public ReconcileResult reconcileOnce() {
        if (!enabled) {
            return ReconcileResult.skipped();
        }
        if (!masterReadyCheck.getAsBoolean()) {
            if (!suspectSlots.isEmpty()) {
                log.info(
                        "Master is not active or failover restore is incomplete; clearing {} cached suspect slots",
                        suspectSlots.size());
                suspectSlots.clear();
            }
            return ReconcileResult.skipped();
        }

        ResourceManager resourceManager = resourceManagerSupplier.get();
        if (resourceManager == null) {
            return ReconcileResult.skipped();
        }

        long now = clockMillis.getAsLong();

        // Step 1: Record protected (in-flight allocating / initializing / scheduling) jobs BEFORE
        // snapshotting worker assigned slots.
        Set<Long> protectedJobIds = new HashSet<>();
        try {
            addAllNonNull(protectedJobIds, resourceManager.getInFlightAllocationJobIds());
            addAllNonNull(protectedJobIds, coordinatorProtectedJobIdsSupplier.get());
        } catch (Throwable t) {
            log.warn(
                    "Skip orphan slot reconciliation: failed to collect pre-snapshot protected jobs: {}",
                    ExceptionUtils.getMessage(t));
            return ReconcileResult.skipped();
        }

        // Step 2: Snapshot assigned slots currently reported by registered workers.
        List<SlotProfile> workerAssignedSlots = snapshotWorkerAssignedSlots(resourceManager);

        // Step 3: Snapshot Master's authoritative valid slots AFTER reading worker profiles, and
        // merge post-snapshot protected jobs. If reading master state fails for any reason, abort
        // immediately so we never treat an unreadable ownership map as empty.
        ValidSlotSnapshot masterSnapshot;
        try {
            masterSnapshot = validSlotSnapshotSupplier.get();
            if (masterSnapshot == null) {
                log.warn(
                        "Skip orphan slot reconciliation: master valid-slot snapshot is unavailable");
                return ReconcileResult.skipped();
            }
            addAllNonNull(protectedJobIds, resourceManager.getInFlightAllocationJobIds());
            addAllNonNull(protectedJobIds, masterSnapshot.getProtectedJobIds());
        } catch (Throwable t) {
            log.warn(
                    "Skip orphan slot reconciliation: failed to collect master valid-slot snapshot: {}",
                    ExceptionUtils.getMessage(t));
            return ReconcileResult.skipped();
        }

        Set<SlotProfile> validSlots = masterSnapshot.getValidSlots();

        // Step 4: Identify orphan candidates for this round (skipping valid slots and slots whose
        // owner job has an active allocation or initialization in progress).
        Map<SlotProfile, SlotProfile> currentCandidates = new LinkedHashMap<>();
        int skippedProtected = 0;
        for (SlotProfile slot : workerAssignedSlots) {
            if (validSlots.contains(slot)) {
                continue;
            }
            if (protectedJobIds.contains(slot.getOwnerJobID())) {
                skippedProtected++;
                continue;
            }
            currentCandidates.put(slot, slot);
        }

        // Prune any previously tracked suspect that is no longer reported as an orphan candidate.
        suspectSlots.keySet().retainAll(currentCandidates.keySet());

        // Update observation counters and collect slots eligible for reclamation.
        List<SlotProfile> eligibleForReclaim = new ArrayList<>();
        for (SlotProfile candidate : currentCandidates.values()) {
            SuspectRecord record =
                    suspectSlots.compute(
                            candidate,
                            (key, existing) -> {
                                if (existing == null) {
                                    return new SuspectRecord(now, 1);
                                }
                                existing.observedCount++;
                                return existing;
                            });
            if (record.observedCount >= MIN_CONSECUTIVE_OBSERVATIONS
                    && (now - record.firstSeenMillis) >= graceMillis) {
                eligibleForReclaim.add(candidate);
            }
        }

        if (eligibleForReclaim.isEmpty()) {
            if (!suspectSlots.isEmpty()) {
                log.info(
                        "Orphan slot reconciliation observed {} suspect slot(s) waiting for grace window ({}ms, minScans={}), skippedProtected={}",
                        suspectSlots.size(),
                        graceMillis,
                        MIN_CONSECUTIVE_OBSERVATIONS,
                        skippedProtected);
            }
            return new ReconcileResult(
                    false,
                    workerAssignedSlots.size(),
                    validSlots.size(),
                    suspectSlots.size(),
                    skippedProtected,
                    0,
                    0,
                    0,
                    0);
        }

        logReclaimPlan(eligibleForReclaim, now);

        if (dryRun) {
            return new ReconcileResult(
                    false,
                    workerAssignedSlots.size(),
                    validSlots.size(),
                    suspectSlots.size(),
                    skippedProtected,
                    eligibleForReclaim.size(),
                    0,
                    0,
                    0);
        }

        int reclaimed = 0;
        int alreadyReleased = 0;
        int failed = 0;

        for (int start = 0; start < eligibleForReclaim.size(); start += RELEASE_BATCH_SIZE) {
            int end = Math.min(start + RELEASE_BATCH_SIZE, eligibleForReclaim.size());
            List<SlotProfile> batch = eligibleForReclaim.subList(start, end);
            Map<SlotProfile, CompletableFuture<Void>> releaseFutures = new LinkedHashMap<>();
            for (SlotProfile orphan : batch) {
                try {
                    releaseFutures.put(
                            orphan,
                            resourceManager.releaseResource(orphan.getOwnerJobID(), orphan));
                } catch (Throwable t) {
                    if (isWrongTargetSlot(t)) {
                        alreadyReleased++;
                        log.info(
                                "Orphan slot already released or reassigned before RPC completed: worker={}, slotId={}, ownerJobId={}, sequence={}",
                                orphan.getWorker(),
                                orphan.getSlotID(),
                                orphan.getOwnerJobID(),
                                orphan.getSequence());
                    } else {
                        failed++;
                        log.warn(
                                "Failed to initiate orphan slot release: worker={}, slotId={}, ownerJobId={}, sequence={}, error={}",
                                orphan.getWorker(),
                                orphan.getSlotID(),
                                orphan.getOwnerJobID(),
                                orphan.getSequence(),
                                ExceptionUtils.getMessage(t));
                    }
                    suspectSlots.remove(orphan);
                }
            }

            for (Map.Entry<SlotProfile, CompletableFuture<Void>> entry :
                    releaseFutures.entrySet()) {
                SlotProfile orphan = entry.getKey();
                CompletableFuture<Void> future = entry.getValue();
                try {
                    if (future != null) {
                        future.get(RELEASE_TIMEOUT_SECONDS, TimeUnit.SECONDS);
                    }
                    reclaimed++;
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    failed++;
                    log.warn(
                            "Interrupted while reclaiming orphan slot: worker={}, slotId={}, ownerJobId={}, sequence={}",
                            orphan.getWorker(),
                            orphan.getSlotID(),
                            orphan.getOwnerJobID(),
                            orphan.getSequence());
                } catch (Throwable t) {
                    if (isWrongTargetSlot(t)) {
                        alreadyReleased++;
                        log.info(
                                "Orphan slot already released or reassigned on worker: worker={}, slotId={}, ownerJobId={}, sequence={}, detail={}",
                                orphan.getWorker(),
                                orphan.getSlotID(),
                                orphan.getOwnerJobID(),
                                orphan.getSequence(),
                                ExceptionUtils.getMessage(t));
                    } else {
                        failed++;
                        log.warn(
                                "Failed to reclaim orphan slot: worker={}, slotId={}, ownerJobId={}, sequence={}, error={}",
                                orphan.getWorker(),
                                orphan.getSlotID(),
                                orphan.getOwnerJobID(),
                                orphan.getSequence(),
                                ExceptionUtils.getMessage(t));
                    }
                } finally {
                    // Remove after release attempt so any persistently failing slot backs off for a
                    // fresh grace cycle instead of retrying every tick in a tight loop.
                    suspectSlots.remove(orphan);
                }
            }
        }

        log.info(
                "Orphan slot reconciliation finished: eligible={}, reclaimed={}, alreadyReleased={}, failed={}, remainingSuspects={}",
                eligibleForReclaim.size(),
                reclaimed,
                alreadyReleased,
                failed,
                suspectSlots.size());

        return new ReconcileResult(
                false,
                workerAssignedSlots.size(),
                validSlots.size(),
                suspectSlots.size(),
                skippedProtected,
                eligibleForReclaim.size(),
                reclaimed,
                alreadyReleased,
                failed);
    }

    private void logReclaimPlan(List<SlotProfile> eligibleForReclaim, long now) {
        Map<String, Integer> byWorker = new HashMap<>();
        Map<Long, Integer> byJob = new HashMap<>();
        for (SlotProfile slot : eligibleForReclaim) {
            byWorker.merge(slot.getWorker().toString(), 1, Integer::sum);
            byJob.merge(slot.getOwnerJobID(), 1, Integer::sum);
            SuspectRecord record = suspectSlots.get(slot);
            long ageMs = record == null ? 0L : Math.max(0L, now - record.firstSeenMillis);
            int scans = record == null ? 0 : record.observedCount;
            log.info(
                    "Detected orphan slot (dryRun={}): worker={}, slotId={}, ownerJobId={}, sequence={}, observedScans={}, observedAgeMs={}",
                    dryRun,
                    slot.getWorker(),
                    slot.getSlotID(),
                    slot.getOwnerJobID(),
                    slot.getSequence(),
                    scans,
                    ageMs);
        }
        log.info(
                "Orphan slot reconciliation {} {} slot(s) across {} worker(s) and {} job(s): byWorker={}, byJob={}",
                dryRun ? "[DRY-RUN] would reclaim" : "reclaiming",
                eligibleForReclaim.size(),
                byWorker.size(),
                byJob.size(),
                byWorker,
                byJob);
    }

    private static List<SlotProfile> snapshotWorkerAssignedSlots(ResourceManager resourceManager) {
        ConcurrentMap<Address, WorkerProfile> registerWorker = resourceManager.getRegisterWorker();
        if (registerWorker == null || registerWorker.isEmpty()) {
            return Collections.emptyList();
        }
        List<SlotProfile> assigned = new ArrayList<>();
        for (WorkerProfile workerProfile : registerWorker.values()) {
            if (workerProfile == null || workerProfile.getAssignedSlots() == null) {
                continue;
            }
            for (SlotProfile slot : workerProfile.getAssignedSlots()) {
                if (slot != null
                        && slot.getOwnerJobID() > 0
                        && slot.getWorker() != null
                        && slot.getSequence() != null) {
                    assigned.add(slot);
                }
            }
        }
        return assigned;
    }

    private static void addAllNonNull(Set<Long> target, Set<Long> source) {
        if (source == null || source.isEmpty()) {
            return;
        }
        for (Long id : source) {
            if (id != null) {
                target.add(id);
            }
        }
    }

    private static boolean isWrongTargetSlot(Throwable throwable) {
        Throwable cursor = throwable;
        while (cursor != null) {
            if (cursor instanceof WrongTargetSlotException) {
                return true;
            }
            cursor = cursor.getCause();
        }
        return false;
    }

    private static final class SuspectRecord {
        private final long firstSeenMillis;
        private int observedCount;

        private SuspectRecord(long firstSeenMillis, int observedCount) {
            this.firstSeenMillis = firstSeenMillis;
            this.observedCount = observedCount;
        }
    }

    @Getter
    public static final class ValidSlotSnapshot {
        private final Set<SlotProfile> validSlots;
        private final Set<Long> protectedJobIds;

        public ValidSlotSnapshot(Set<SlotProfile> validSlots, Set<Long> protectedJobIds) {
            this.validSlots =
                    validSlots == null
                            ? Collections.emptySet()
                            : Collections.unmodifiableSet(validSlots);
            this.protectedJobIds =
                    protectedJobIds == null
                            ? Collections.emptySet()
                            : Collections.unmodifiableSet(protectedJobIds);
        }
    }

    @Getter
    public static final class ReconcileResult {
        private final boolean skipped;
        private final int workerAssignedSlotCount;
        private final int masterValidSlotCount;
        private final int remainingSuspectCount;
        private final int skippedProtectedCount;
        private final int eligibleCount;
        private final int reclaimedCount;
        private final int alreadyReleasedCount;
        private final int failedCount;

        public ReconcileResult(
                boolean skipped,
                int workerAssignedSlotCount,
                int masterValidSlotCount,
                int remainingSuspectCount,
                int skippedProtectedCount,
                int eligibleCount,
                int reclaimedCount,
                int alreadyReleasedCount,
                int failedCount) {
            this.skipped = skipped;
            this.workerAssignedSlotCount = workerAssignedSlotCount;
            this.masterValidSlotCount = masterValidSlotCount;
            this.remainingSuspectCount = remainingSuspectCount;
            this.skippedProtectedCount = skippedProtectedCount;
            this.eligibleCount = eligibleCount;
            this.reclaimedCount = reclaimedCount;
            this.alreadyReleasedCount = alreadyReleasedCount;
            this.failedCount = failedCount;
        }

        public static ReconcileResult skipped() {
            return new ReconcileResult(true, 0, 0, 0, 0, 0, 0, 0, 0);
        }
    }
}
