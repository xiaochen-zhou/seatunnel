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

import org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture;
import org.apache.seatunnel.engine.server.resourcemanager.OrphanSlotReconciler.ReconcileResult;
import org.apache.seatunnel.engine.server.resourcemanager.OrphanSlotReconciler.ValidSlotSnapshot;
import org.apache.seatunnel.engine.server.resourcemanager.resource.CPU;
import org.apache.seatunnel.engine.server.resourcemanager.resource.Memory;
import org.apache.seatunnel.engine.server.resourcemanager.resource.ResourceProfile;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SlotProfile;
import org.apache.seatunnel.engine.server.resourcemanager.worker.WorkerProfile;
import org.apache.seatunnel.engine.server.service.slot.WrongTargetSlotException;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import com.hazelcast.cluster.Address;

import java.net.UnknownHostException;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class OrphanSlotReconcilerTest {

    @Test
    public void testReclaimsOnlyOrphanSlotsForStillRunningJobAfterGraceWindow()
            throws UnknownHostException {
        Address workerA = new Address("10.217.65.89", 5801);
        Address workerB = new Address("10.217.65.90", 5801);
        Address workerC = new Address("10.217.65.91", 5801);

        long runningJobId = 504706L;
        SlotProfile active1 = assignedSlot(workerA, 1, runningJobId, "active-seq-1");
        SlotProfile active2 = assignedSlot(workerA, 2, runningJobId, "active-seq-2");
        SlotProfile leakedOnB = assignedSlot(workerB, 3, runningJobId, "leaked-seq-b");
        SlotProfile leakedOnC = assignedSlot(workerC, 4, runningJobId, "leaked-seq-c");

        ConcurrentMap<Address, WorkerProfile> workers = new ConcurrentHashMap<>();
        workers.put(workerA, worker(workerA, active1, active2));
        workers.put(workerB, worker(workerB, leakedOnB));
        workers.put(workerC, worker(workerC, leakedOnC));

        ResourceManager rm = Mockito.mock(ResourceManager.class);
        when(rm.getRegisterWorker()).thenReturn(workers);
        when(rm.getInFlightAllocationJobIds()).thenReturn(Collections.emptySet());
        when(rm.releaseResource(anyLong(), any(SlotProfile.class)))
                .thenReturn(CompletableFuture.completedFuture(null));

        Set<SlotProfile> validSlots = new HashSet<>(Arrays.asList(active1, active2));
        AtomicLong clock = new AtomicLong(1_000_000L);

        OrphanSlotReconciler reconciler =
                new OrphanSlotReconciler(
                        true,
                        60_000L,
                        false,
                        () -> true,
                        () -> rm,
                        Collections::emptySet,
                        () -> new ValidSlotSnapshot(validSlots, Collections.emptySet()),
                        clock::get);

        // Scan 1: observes 2 leaked slots, records suspects, does NOT release yet.
        ReconcileResult scan1 = reconciler.reconcileOnce();
        Assertions.assertFalse(scan1.isSkipped());
        Assertions.assertEquals(4, scan1.getWorkerAssignedSlotCount());
        Assertions.assertEquals(2, scan1.getMasterValidSlotCount());
        Assertions.assertEquals(2, scan1.getRemainingSuspectCount());
        Assertions.assertEquals(0, scan1.getEligibleCount());
        verify(rm, never()).releaseResource(anyLong(), any(SlotProfile.class));

        // Scan 2 before grace elapses (+30s): still waits.
        clock.addAndGet(30_000L);
        ReconcileResult scan2 = reconciler.reconcileOnce();
        Assertions.assertEquals(2, scan2.getRemainingSuspectCount());
        Assertions.assertEquals(0, scan2.getEligibleCount());
        verify(rm, never()).releaseResource(anyLong(), any(SlotProfile.class));

        // Scan 3 after grace elapses (+30s more = 60s): releases ONLY the 2 leaked slots.
        clock.addAndGet(30_000L);
        ReconcileResult scan3 = reconciler.reconcileOnce();
        Assertions.assertEquals(2, scan3.getEligibleCount());
        Assertions.assertEquals(2, scan3.getReclaimedCount());
        Assertions.assertEquals(0, scan3.getFailedCount());
        Assertions.assertEquals(0, scan3.getRemainingSuspectCount());

        verify(rm, times(1)).releaseResource(runningJobId, leakedOnB);
        verify(rm, times(1)).releaseResource(runningJobId, leakedOnC);
        verify(rm, never()).releaseResource(runningJobId, active1);
        verify(rm, never()).releaseResource(runningJobId, active2);
    }

    @Test
    public void testInFlightAndCoordinatorProtectedJobsAreNeverMarkedOrReclaimed()
            throws UnknownHostException {
        Address worker = new Address("127.0.0.1", 5801);
        SlotProfile inFlightSlot = assignedSlot(worker, 1, 1001L, "seq-inflight");
        SlotProfile initSlot = assignedSlot(worker, 2, 1002L, "seq-init");
        SlotProfile realOrphan = assignedSlot(worker, 3, 1003L, "seq-orphan");

        ConcurrentMap<Address, WorkerProfile> workers = new ConcurrentHashMap<>();
        workers.put(worker, worker(worker, inFlightSlot, initSlot, realOrphan));

        ResourceManager rm = Mockito.mock(ResourceManager.class);
        when(rm.getRegisterWorker()).thenReturn(workers);
        when(rm.getInFlightAllocationJobIds()).thenReturn(Collections.singleton(1001L));
        when(rm.releaseResource(anyLong(), any(SlotProfile.class)))
                .thenReturn(CompletableFuture.completedFuture(null));

        AtomicLong clock = new AtomicLong(1_000_000L);
        OrphanSlotReconciler reconciler =
                new OrphanSlotReconciler(
                        true,
                        10_000L,
                        false,
                        () -> true,
                        () -> rm,
                        () -> Collections.singleton(1002L),
                        () -> new ValidSlotSnapshot(Collections.emptySet(), Collections.emptySet()),
                        clock::get);

        ReconcileResult first = reconciler.reconcileOnce();
        Assertions.assertEquals(2, first.getSkippedProtectedCount());
        Assertions.assertEquals(1, first.getRemainingSuspectCount());

        clock.addAndGet(15_000L);
        ReconcileResult second = reconciler.reconcileOnce();
        Assertions.assertEquals(2, second.getSkippedProtectedCount());
        Assertions.assertEquals(1, second.getReclaimedCount());
        verify(rm, times(1)).releaseResource(1003L, realOrphan);
        verify(rm, never()).releaseResource(1001L, inFlightSlot);
        verify(rm, never()).releaseResource(1002L, initSlot);
    }

    @Test
    public void testTransientSuspectBecomesValidBeforeSecondScanAndIsPruned()
            throws UnknownHostException {
        Address worker = new Address("127.0.0.1", 5801);
        SlotProfile newlyGranted = assignedSlot(worker, 1, 2001L, "seq-new");

        ConcurrentMap<Address, WorkerProfile> workers = new ConcurrentHashMap<>();
        workers.put(worker, worker(worker, newlyGranted));

        ResourceManager rm = Mockito.mock(ResourceManager.class);
        when(rm.getRegisterWorker()).thenReturn(workers);
        when(rm.getInFlightAllocationJobIds()).thenReturn(Collections.emptySet());

        Set<SlotProfile> validSlots = new HashSet<>();
        AtomicLong clock = new AtomicLong(1_000_000L);
        OrphanSlotReconciler reconciler =
                new OrphanSlotReconciler(
                        true,
                        10_000L,
                        false,
                        () -> true,
                        () -> rm,
                        Collections::emptySet,
                        () ->
                                new ValidSlotSnapshot(
                                        new HashSet<>(validSlots), Collections.emptySet()),
                        clock::get);

        // Scan 1 catches hypothetical race before master writes ownedSlotProfilesIMap.
        ReconcileResult scan1 = reconciler.reconcileOnce();
        Assertions.assertEquals(1, scan1.getRemainingSuspectCount());

        // Master finishes persisting slot before scan 2.
        validSlots.add(newlyGranted);
        clock.addAndGet(20_000L);
        ReconcileResult scan2 = reconciler.reconcileOnce();
        Assertions.assertEquals(0, scan2.getRemainingSuspectCount());
        Assertions.assertEquals(0, scan2.getReclaimedCount());
        verify(rm, never()).releaseResource(anyLong(), any(SlotProfile.class));
    }

    @Test
    public void testDryRunDoesNotReleaseSlots() throws UnknownHostException {
        Address worker = new Address("127.0.0.1", 5801);
        SlotProfile orphan = assignedSlot(worker, 1, 3001L, "seq-dry");
        ConcurrentMap<Address, WorkerProfile> workers = new ConcurrentHashMap<>();
        workers.put(worker, worker(worker, orphan));

        ResourceManager rm = Mockito.mock(ResourceManager.class);
        when(rm.getRegisterWorker()).thenReturn(workers);
        when(rm.getInFlightAllocationJobIds()).thenReturn(Collections.emptySet());

        AtomicLong clock = new AtomicLong(1_000_000L);
        OrphanSlotReconciler reconciler =
                new OrphanSlotReconciler(
                        true,
                        10_000L,
                        true,
                        () -> true,
                        () -> rm,
                        Collections::emptySet,
                        () -> new ValidSlotSnapshot(Collections.emptySet(), Collections.emptySet()),
                        clock::get);

        reconciler.reconcileOnce();
        clock.addAndGet(20_000L);
        ReconcileResult result = reconciler.reconcileOnce();
        Assertions.assertEquals(1, result.getEligibleCount());
        Assertions.assertEquals(0, result.getReclaimedCount());
        verify(rm, never()).releaseResource(anyLong(), any(SlotProfile.class));
    }

    @Test
    public void testWrongTargetSlotAndErrorsAreIsolatedPerSlot() throws UnknownHostException {
        Address worker = new Address("127.0.0.1", 5801);
        SlotProfile alreadyFreed = assignedSlot(worker, 1, 4001L, "seq-1");
        SlotProfile networkError = assignedSlot(worker, 2, 4002L, "seq-2");
        SlotProfile reclaimable = assignedSlot(worker, 3, 4003L, "seq-3");

        ConcurrentMap<Address, WorkerProfile> workers = new ConcurrentHashMap<>();
        workers.put(worker, worker(worker, alreadyFreed, networkError, reclaimable));

        CompletableFuture<Void> wrongSlotFuture = new CompletableFuture<>();
        wrongSlotFuture.completeExceptionally(
                new WrongTargetSlotException("Wrong slot sequence in profile"));
        CompletableFuture<Void> failureFuture = new CompletableFuture<>();
        failureFuture.completeExceptionally(new RuntimeException("worker unreachable"));

        ResourceManager rm = Mockito.mock(ResourceManager.class);
        when(rm.getRegisterWorker()).thenReturn(workers);
        when(rm.getInFlightAllocationJobIds()).thenReturn(Collections.emptySet());
        when(rm.releaseResource(4001L, alreadyFreed)).thenReturn(wrongSlotFuture);
        when(rm.releaseResource(4002L, networkError)).thenReturn(failureFuture);
        when(rm.releaseResource(4003L, reclaimable))
                .thenReturn(CompletableFuture.completedFuture(null));

        AtomicLong clock = new AtomicLong(1_000_000L);
        OrphanSlotReconciler reconciler =
                new OrphanSlotReconciler(
                        true,
                        10_000L,
                        false,
                        () -> true,
                        () -> rm,
                        Collections::emptySet,
                        () -> new ValidSlotSnapshot(Collections.emptySet(), Collections.emptySet()),
                        clock::get);

        reconciler.reconcileOnce();
        clock.addAndGet(20_000L);
        ReconcileResult result = reconciler.reconcileOnce();
        Assertions.assertEquals(3, result.getEligibleCount());
        Assertions.assertEquals(1, result.getReclaimedCount());
        Assertions.assertEquals(1, result.getAlreadyReleasedCount());
        Assertions.assertEquals(1, result.getFailedCount());
        Assertions.assertEquals(0, reconciler.getSuspectCount());
    }

    @Test
    public void testMasterNotReadyClearsSuspectsAndSnapshotFailureSkipsSafely()
            throws UnknownHostException {
        Address worker = new Address("127.0.0.1", 5801);
        SlotProfile orphan = assignedSlot(worker, 1, 5001L, "seq-5001");
        ConcurrentMap<Address, WorkerProfile> workers = new ConcurrentHashMap<>();
        workers.put(worker, worker(worker, orphan));

        ResourceManager rm = Mockito.mock(ResourceManager.class);
        when(rm.getRegisterWorker()).thenReturn(workers);
        when(rm.getInFlightAllocationJobIds()).thenReturn(Collections.emptySet());

        AtomicBoolean masterReady = new AtomicBoolean(true);
        AtomicReference<RuntimeException> snapshotError = new AtomicReference<>();
        AtomicLong clock = new AtomicLong(1_000_000L);

        OrphanSlotReconciler reconciler =
                new OrphanSlotReconciler(
                        true,
                        10_000L,
                        false,
                        masterReady::get,
                        () -> rm,
                        Collections::emptySet,
                        () -> {
                            if (snapshotError.get() != null) {
                                throw snapshotError.get();
                            }
                            return new ValidSlotSnapshot(
                                    Collections.emptySet(), Collections.emptySet());
                        },
                        clock::get);

        // Scan 1 records suspect.
        reconciler.reconcileOnce();
        Assertions.assertEquals(1, reconciler.getSuspectCount());

        // Snapshot failure aborts without releasing or wiping state.
        snapshotError.set(new IllegalStateException("IMap temporarily unavailable"));
        clock.addAndGet(20_000L);
        ReconcileResult failedSnapshot = reconciler.reconcileOnce();
        Assertions.assertTrue(failedSnapshot.isSkipped());
        Assertions.assertEquals(1, reconciler.getSuspectCount());
        verify(rm, never()).releaseResource(anyLong(), any(SlotProfile.class));

        // Master failover / not ready clears cached suspects so post-failover restore starts clean.
        snapshotError.set(null);
        masterReady.set(false);
        ReconcileResult notReady = reconciler.reconcileOnce();
        Assertions.assertTrue(notReady.isSkipped());
        Assertions.assertEquals(0, reconciler.getSuspectCount());
    }

    private static SlotProfile assignedSlot(
            Address address, int slotId, long ownerJobId, String sequence) {
        SlotProfile profile =
                new SlotProfile(
                        address, slotId, new ResourceProfile(CPU.of(1), Memory.of(1024)), sequence);
        profile.assign(ownerJobId, sequence);
        return profile;
    }

    private static WorkerProfile worker(Address address, SlotProfile... assignedSlots) {
        WorkerProfile profile = new WorkerProfile(address);
        profile.setDynamicSlot(false);
        profile.setAssignedSlots(assignedSlots);
        profile.setUnassignedSlots(new SlotProfile[0]);
        return profile;
    }
}
