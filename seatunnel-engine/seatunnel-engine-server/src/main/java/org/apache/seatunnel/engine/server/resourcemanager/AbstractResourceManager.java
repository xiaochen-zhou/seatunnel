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

import org.apache.seatunnel.engine.common.config.EngineConfig;
import org.apache.seatunnel.engine.common.runtime.ExecutionMode;
import org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture;
import org.apache.seatunnel.engine.server.resourcemanager.allocation.strategy.RandomStrategy;
import org.apache.seatunnel.engine.server.resourcemanager.allocation.strategy.SlotAllocationStrategy;
import org.apache.seatunnel.engine.server.resourcemanager.allocation.strategy.SlotRatioStrategy;
import org.apache.seatunnel.engine.server.resourcemanager.allocation.strategy.SystemLoadStrategy;
import org.apache.seatunnel.engine.server.resourcemanager.opeartion.ReleaseSlotOperation;
import org.apache.seatunnel.engine.server.resourcemanager.opeartion.ResetResourceOperation;
import org.apache.seatunnel.engine.server.resourcemanager.opeartion.SyncWorkerProfileOperation;
import org.apache.seatunnel.engine.server.resourcemanager.resource.ResourceProfile;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SlotProfile;
import org.apache.seatunnel.engine.server.resourcemanager.worker.WorkerProfile;
import org.apache.seatunnel.engine.server.telemetry.metrics.entity.RequestSlotOperationStats;
import org.apache.seatunnel.engine.server.utils.NodeEngineUtil;

import com.hazelcast.cluster.Address;
import com.hazelcast.cluster.Member;
import com.hazelcast.internal.services.MembershipServiceEvent;
import com.hazelcast.spi.impl.NodeEngine;
import com.hazelcast.spi.impl.operationservice.Operation;
import lombok.Getter;
import lombok.extern.slf4j.Slf4j;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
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
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Collectors;

@Slf4j
public abstract class AbstractResourceManager implements ResourceManager {

    private static final long DEFAULT_WORKER_CHECK_INTERVAL = 500;

    @Getter public final ConcurrentMap<Address, WorkerProfile> registerWorker;

    protected final NodeEngine nodeEngine;

    private final ExecutionMode mode;

    @Getter private final EngineConfig engineConfig;

    private volatile boolean isRunning = true;

    @Getter private final SlotAllocationStrategy slotAllocationStrategy;

    private final FixedSlotReservations fixedSlotReservations = new FixedSlotReservations();

    // Tracks job IDs with active in-flight applyResources() calls so orphan slot reconciliation
    // never races with newly assigned slots before master ownership bookkeeping finishes.
    private final ConcurrentHashMap<Long, AtomicInteger> activeSlotRequestJobCounts =
            new ConcurrentHashMap<>();

    // Track master-side slot request cost without changing allocation behavior.
    private final AtomicLong requestSlotOperationSuccessCount = new AtomicLong();
    private final AtomicLong requestSlotOperationNoSlotCount = new AtomicLong();
    private final AtomicLong requestSlotOperationFailureCount = new AtomicLong();
    private final AtomicLong requestSlotOperationLastInvocationLatencyMs = new AtomicLong();
    private final AtomicLong requestSlotOperationMaxInvocationLatencyMs = new AtomicLong();

    public AbstractResourceManager(NodeEngine nodeEngine, EngineConfig engineConfig) {
        this.registerWorker = new ConcurrentHashMap<>();
        this.nodeEngine = nodeEngine;
        this.engineConfig = engineConfig;
        this.mode = engineConfig.getMode();

        switch (engineConfig.getSlotServiceConfig().getAllocateStrategy()) {
            case SYSTEM_LOAD:
                this.slotAllocationStrategy = new SystemLoadStrategy();
                break;
            case SLOT_RATIO:
                this.slotAllocationStrategy = new SlotRatioStrategy();
                break;
            case RANDOM:
            default:
                this.slotAllocationStrategy = new RandomStrategy();
                break;
        }
    }

    @Override
    public void init() {
        if (!isRunning) {
            throw new IllegalStateException("Resource manager has already been closed");
        }
        syncExistingWorkerProfiles();
    }

    /**
     * Synchronizes profiles from Engine workers that are already cluster members when this resource
     * manager starts.
     *
     * <p>This method does not request or create worker processes. Kubernetes resource managers
     * launch those processes through their platform drivers. Newly joined workers register later
     * through the normal worker heartbeat path; this startup synchronization only prevents an
     * existing member from being absent from the master-side registry until its next heartbeat.
     */
    protected void syncExistingWorkerProfiles() {
        log.info("Synchronizing existing worker profiles");
        List<Address> aliveNode =
                nodeEngine.getClusterService().getMembers().stream()
                        .map(Member::getAddress)
                        .collect(Collectors.toList());
        log.info("init live nodes: {}", aliveNode);
        List<CompletableFuture<Void>> futures =
                aliveNode.stream()
                        .map(
                                node ->
                                        sendToMember(new SyncWorkerProfileOperation(), node)
                                                .thenAccept(
                                                        p -> {
                                                            if (p != null) {
                                                                registerWorker.put(
                                                                        node, (WorkerProfile) p);
                                                                log.info(
                                                                        "received new worker register: "
                                                                                + ((WorkerProfile)
                                                                                                p)
                                                                                        .getAddress());
                                                            }
                                                        }))
                        .collect(Collectors.toList());
        futures.forEach(CompletableFuture::join);

        log.info("registerWorker: {}", registerWorker);
    }

    static final long LIVE_WORKER_PROFILE_SYNC_TIMEOUT_MS = 3000L;

    /**
     * Fetches the live {@link WorkerProfile} from {@code worker} via {@link
     * SyncWorkerProfileOperation} with a bounded timeout and publishes it through {@link
     * #heartbeat}.
     *
     * <p>Used when a fixed-slot pre-check fails against a cached heartbeat snapshot that may lag
     * behind the worker (for example a delayed heartbeat after slot release). Must not be called
     * while holding {@link #fixedSlotReservationLock()}.
     *
     * @return the live profile, or {@code null} when the member is gone, this manager has no {@link
     *     NodeEngine}, the worker is not a slot service, or the sync fails / times out
     */
    WorkerProfile syncLiveWorkerProfile(Address worker) {
        return syncLiveWorkerProfile(worker, LIVE_WORKER_PROFILE_SYNC_TIMEOUT_MS);
    }

    WorkerProfile syncLiveWorkerProfile(Address worker, long timeoutMillis) {
        if (worker == null || nodeEngine == null) {
            return null;
        }
        if (nodeEngine.getClusterService().getMember(worker) == null) {
            return null;
        }
        try {
            WorkerProfile profile =
                    this.<WorkerProfile>sendToMember(new SyncWorkerProfileOperation(), worker)
                            .get(timeoutMillis, TimeUnit.MILLISECONDS);
            if (profile != null) {
                heartbeat(profile);
            }
            return profile;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            log.warn("Interrupted while syncing live worker profile from {}", worker);
            return null;
        } catch (Exception e) {
            log.warn("Failed to sync live worker profile from {}: {}", worker, e.getMessage());
            return null;
        }
    }

    /**
     * Refreshes live {@link WorkerProfile} snapshots across multiple workers in parallel under a
     * shared bounded deadline so a hung or unreachable worker never blocks slot allocation for the
     * full Hazelcast operation call timeout.
     */
    Map<Address, WorkerProfile> syncLiveWorkerProfiles(Collection<Address> workers) {
        return syncLiveWorkerProfiles(workers, LIVE_WORKER_PROFILE_SYNC_TIMEOUT_MS);
    }

    Map<Address, WorkerProfile> syncLiveWorkerProfiles(
            Collection<Address> workers, long timeoutMillis) {
        if (workers == null || workers.isEmpty()) {
            return Collections.emptyMap();
        }
        if (workers.size() == 1 || nodeEngine == null) {
            Map<Address, WorkerProfile> refreshed = new HashMap<>();
            for (Address worker : workers) {
                WorkerProfile profile = syncLiveWorkerProfile(worker);
                if (profile != null) {
                    refreshed.put(worker, profile);
                }
            }
            return refreshed;
        }

        Map<Address, CompletableFuture<WorkerProfile>> inflight = new LinkedHashMap<>();
        for (Address worker : workers) {
            if (worker != null && nodeEngine.getClusterService().getMember(worker) != null) {
                inflight.put(
                        worker,
                        this.<WorkerProfile>sendToMember(new SyncWorkerProfileOperation(), worker));
            }
        }

        Map<Address, WorkerProfile> refreshed = new HashMap<>();
        long deadlineNanos = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMillis);
        for (Map.Entry<Address, CompletableFuture<WorkerProfile>> entry : inflight.entrySet()) {
            Address worker = entry.getKey();
            long remainingNanos = Math.max(1L, deadlineNanos - System.nanoTime());
            try {
                WorkerProfile profile = entry.getValue().get(remainingNanos, TimeUnit.NANOSECONDS);
                if (profile != null) {
                    heartbeat(profile);
                    refreshed.put(worker, profile);
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                log.warn("Interrupted while syncing live worker profile from {}", worker);
                break;
            } catch (Exception e) {
                log.warn(
                        "Failed to sync live worker profile from {} within {}ms: {}",
                        worker,
                        timeoutMillis,
                        e.getMessage());
            }
        }
        return refreshed;
    }

    @Override
    public CompletableFuture<SlotProfile> applyResource(
            long jobId, ResourceProfile resourceProfile, Map<String, String> tagFilter)
            throws NoEnoughResourceException {
        CompletableFuture<SlotProfile> completableFuture = new CompletableFuture<>();
        applyResources(jobId, Collections.singletonList(resourceProfile), tagFilter)
                .whenComplete(
                        (profile, error) -> {
                            if (error != null) {
                                completableFuture.completeExceptionally(error);
                            } else {
                                completableFuture.complete(profile.get(0));
                            }
                        });
        return completableFuture;
    }

    private void waitingWorkerRegister() {
        if (ExecutionMode.LOCAL.equals(mode)) {
            // Local mode, should wait worker(master node) register.
            try {
                while (registerWorker.isEmpty() && isRunning) {
                    log.info("waiting current worker register to resource manager...");
                    Thread.sleep(DEFAULT_WORKER_CHECK_INTERVAL);
                }
            } catch (InterruptedException e) {
                throw new RuntimeException(e);
            }
        }
    }

    @Override
    public void memberRemoved(MembershipServiceEvent event) {
        log.warn(
                "Node heartbeat timeout, disconnected for resource manager. "
                        + "Node Address: "
                        + event.getMember().getAddress());
        Address workerAddress = event.getMember().getAddress();
        registerWorker.remove(workerAddress);
        releaseFixedSlotReservationsForWorker(workerAddress);
    }

    @Override
    public void resetSlotAllocationState(long jobId) {
        slotAllocationStrategy.resetJobState(jobId);
    }

    @Override
    public CompletableFuture<List<SlotProfile>> applyResources(
            long jobId, List<ResourceProfile> resourceProfile, Map<String, String> tagFilter)
            throws NoEnoughResourceException {
        waitingWorkerRegister();
        ConcurrentMap<Address, WorkerProfile> matchedWorker = filterWorkerByTag(tagFilter);
        if (matchedWorker.isEmpty()) {
            log.error("No matched worker with tag filter {}.", tagFilter);
            throw new NoEnoughResourceException();
        }
        incrementInFlightAllocation(jobId);
        try {
            CompletableFuture<List<SlotProfile>> future =
                    new ResourceRequestHandler(
                                    jobId,
                                    resourceProfile,
                                    matchedWorker,
                                    this,
                                    slotAllocationStrategy)
                            .request(tagFilter);
            future.whenComplete((profiles, error) -> decrementInFlightAllocation(jobId));
            return future;
        } catch (Throwable t) {
            decrementInFlightAllocation(jobId);
            throw t;
        }
    }

    private void incrementInFlightAllocation(long jobId) {
        activeSlotRequestJobCounts.compute(
                jobId,
                (id, count) -> {
                    if (count == null) {
                        return new AtomicInteger(1);
                    }
                    count.incrementAndGet();
                    return count;
                });
    }

    private void decrementInFlightAllocation(long jobId) {
        activeSlotRequestJobCounts.computeIfPresent(
                jobId, (id, count) -> count.decrementAndGet() <= 0 ? null : count);
    }

    @Override
    public Set<Long> getInFlightAllocationJobIds() {
        return new HashSet<>(activeSlotRequestJobCounts.keySet());
    }

    protected boolean supportDynamicWorker() {
        return false;
    }

    /**
     * find new worker in third party resource manager, it returned after worker register successes.
     *
     * @param resourceProfiles the worker should have resource profile list
     */
    protected void findNewWorker(
            List<ResourceProfile> resourceProfiles, Map<String, String> tagFilter) {
        throw new UnsupportedOperationException(
                "Unsupported operation to find new worker in " + this.getClass().getName());
    }

    @Override
    public final synchronized void close() {
        if (!isRunning) {
            return;
        }
        isRunning = false;
        activeSlotRequestJobCounts.clear();
        try {
            closeResourceManager();
        } catch (Exception e) {
            throw new IllegalStateException("Could not close resource manager", e);
        }
    }

    /** Adds deployment-specific cleanup to the common idempotent close lifecycle. */
    protected void closeResourceManager() throws Exception {}

    protected <E> CompletableFuture<E> sendToMember(Operation operation, Address address) {
        return new CompletableFuture<>(
                NodeEngineUtil.sendOperationToMemberNode(nodeEngine, operation, address));
    }

    void recordRequestSlotOperationSuccess(long elapsedMillis) {
        updateRequestSlotOperationLatency(elapsedMillis);
        requestSlotOperationSuccessCount.incrementAndGet();
    }

    void recordRequestSlotOperationNoSlot(long elapsedMillis) {
        updateRequestSlotOperationLatency(elapsedMillis);
        requestSlotOperationNoSlotCount.incrementAndGet();
    }

    void recordRequestSlotOperationFailure(long elapsedMillis) {
        updateRequestSlotOperationLatency(elapsedMillis);
        requestSlotOperationFailureCount.incrementAndGet();
    }

    private void updateRequestSlotOperationLatency(long elapsedMillis) {
        requestSlotOperationLastInvocationLatencyMs.set(elapsedMillis);
        requestSlotOperationMaxInvocationLatencyMs.accumulateAndGet(elapsedMillis, Math::max);
    }

    /** Returns the latest master-side RequestSlotOperation observability snapshot. */
    @Override
    public RequestSlotOperationStats getRequestSlotOperationStats() {
        return new RequestSlotOperationStats(
                requestSlotOperationSuccessCount.get(),
                requestSlotOperationNoSlotCount.get(),
                requestSlotOperationFailureCount.get(),
                requestSlotOperationLastInvocationLatencyMs.get(),
                requestSlotOperationMaxInvocationLatencyMs.get());
    }

    @Override
    public CompletableFuture<Void> releaseResources(long jobId, List<SlotProfile> profiles) {
        CompletableFuture<Void> completableFuture = new CompletableFuture<>();
        List<CompletableFuture<Void>> futures = new ArrayList<>();
        Set<Address> releaseWorkers =
                profiles.stream()
                        .map(SlotProfile::getWorker)
                        .filter(
                                address ->
                                        nodeEngine.getClusterService().getMember(address) != null)
                        .collect(Collectors.toSet());
        for (SlotProfile profile : profiles) {
            futures.add(releaseResource(jobId, profile, false));
        }
        CompletableFuture.allOf(futures.toArray(new CompletableFuture[0]))
                .whenComplete(
                        (r, e) -> {
                            if (e != null) {
                                completableFuture.completeExceptionally(e);
                            } else {
                                refreshWorkerProfiles(releaseWorkers)
                                        .whenComplete(
                                                (unused, refreshError) -> {
                                                    if (refreshError != null) {
                                                        completableFuture.completeExceptionally(
                                                                refreshError);
                                                    } else {
                                                        completableFuture.complete(null);
                                                    }
                                                });
                            }
                        });
        return completableFuture;
    }

    /**
     * Refreshes the master-side worker profile cache for the given workers.
     *
     * <p>This is invoked from the resource-release path AFTER the slot release future has already
     * completed on the worker side. We deduplicate by worker so a batch release that targets
     * several slots on the same worker only triggers one profile sync, and we apply each refreshed
     * profile to {@code registerWorker} via {@link #heartbeat(WorkerProfile)}.
     *
     * <p>Note: profile-sync failures are logged and isolated per worker so that a single lagging or
     * departing worker does not discard refreshed profiles from healthy workers or fail an
     * already-completed slot release (periodic worker heartbeats will reconcile the lagging cache).
     */
    private CompletableFuture<Void> refreshWorkerProfiles(Collection<Address> workers) {
        CompletableFuture<Void> result = new CompletableFuture<>();
        if (workers.isEmpty()) {
            result.complete(null);
            return result;
        }

        List<CompletableFuture<Void>> futures =
                workers.stream()
                        .map(
                                worker -> {
                                    CompletableFuture<Void> perWorker = new CompletableFuture<>();
                                    this.<WorkerProfile>sendToMember(
                                                    new SyncWorkerProfileOperation(), worker)
                                            .whenComplete(
                                                    (workerProfile, error) -> {
                                                        if (error != null) {
                                                            log.warn(
                                                                    "Failed to refresh worker profile after slot release for {}: {}",
                                                                    worker,
                                                                    error.getMessage());
                                                        } else if (workerProfile != null) {
                                                            heartbeat(workerProfile);
                                                        }
                                                        perWorker.complete(null);
                                                    });
                                    return perWorker;
                                })
                        .collect(Collectors.toList());
        CompletableFuture.allOf(futures.toArray(new CompletableFuture[0]))
                .whenComplete((unused, error) -> result.complete(null));
        return result;
    }

    @Override
    public CompletableFuture<Void> releaseResource(long jobId, SlotProfile profile) {
        return releaseResource(jobId, profile, true);
    }

    /**
     * Releases a single slot on its owning worker.
     *
     * <p>The {@code refreshWorkerProfile} flag controls whether the master-side worker profile
     * cache is refreshed by this call. The single-slot entry point passes {@code true} so the
     * profile sync runs immediately after the slot release completes; the batch path {@link
     * #releaseResources(long, List)} passes {@code false} and refreshes each involved worker once
     * after all releases finish, instead of syncing per slot.
     */
    private CompletableFuture<Void> releaseResource(
            long jobId, SlotProfile profile, boolean refreshWorkerProfile) {
        if (nodeEngine.getClusterService().getMember(profile.getWorker()) != null) {
            CompletableFuture<Object> releaseFuture =
                    sendToMember(new ReleaseSlotOperation(jobId, profile), profile.getWorker());
            CompletableFuture<Void> result = new CompletableFuture<>();
            releaseFuture.whenComplete(
                    (unused, error) -> {
                        if (error != null) {
                            result.completeExceptionally(error);
                            return;
                        }
                        if (!refreshWorkerProfile) {
                            result.complete(null);
                            return;
                        }
                        refreshWorkerProfiles(Collections.singleton(profile.getWorker()))
                                .whenComplete(
                                        (refreshUnused, refreshError) -> {
                                            if (refreshError != null) {
                                                result.completeExceptionally(refreshError);
                                            } else {
                                                result.complete(null);
                                            }
                                        });
                    });
            return result;
        } else {
            return CompletableFuture.completedFuture(null);
        }
    }

    @Override
    public boolean slotActiveCheck(SlotProfile profile) {
        boolean active = false;
        WorkerProfile workerProfile = registerWorker.get(profile.getWorker());
        if (workerProfile != null && workerProfile.getAssignedSlots() != null) {
            active =
                    Arrays.stream(workerProfile.getAssignedSlots())
                            .filter(Objects::nonNull)
                            .anyMatch(
                                    s ->
                                            s.getSlotID() == profile.getSlotID()
                                                    && s.getSequence() != null
                                                    && s.getSequence().equals(profile.getSequence())
                                                    && s.getOwnerJobID()
                                                            == profile.getOwnerJobID());
        }

        if (!active) {
            log.info("received slot active check failed, profile: " + profile);
        } else {
            log.info("received slot active check success, profile: " + profile);
        }
        return active;
    }

    @Override
    public void heartbeat(WorkerProfile workerProfile) {
        if (!registerWorker.containsKey(workerProfile.getAddress())) {
            log.info("received new worker register: " + workerProfile.getAddress());
            sendToMember(new ResetResourceOperation(), workerProfile.getAddress()).join();
        } else {
            log.debug("received worker heartbeat from: " + workerProfile.getAddress());
        }
        registerWorker.put(workerProfile.getAddress(), workerProfile);

        this.updateWorkerLoad(workerProfile);
    }

    /** Update worker load info. */
    private void updateWorkerLoad(WorkerProfile workerProfile) {
        if (slotAllocationStrategy instanceof SystemLoadStrategy
                && Objects.nonNull(workerProfile.getSystemLoadInfo())) {
            ((SystemLoadStrategy) slotAllocationStrategy)
                    .updateWorkerLoad(
                            workerProfile.getAddress(), workerProfile.getSystemLoadInfo());
        }
    }

    @Override
    public List<SlotProfile> getUnassignedSlots(Map<String, String> tags) {
        return filterWorkerByTag(tags).values().stream()
                .flatMap(workerProfile -> Arrays.stream(workerProfile.getUnassignedSlots()))
                .collect(Collectors.toList());
    }

    @Override
    public List<SlotProfile> getAssignedSlots(Map<String, String> tags) {
        return filterWorkerByTag(tags).values().stream()
                .flatMap(workerProfile -> Arrays.stream(workerProfile.getAssignedSlots()))
                .collect(Collectors.toList());
    }

    @Override
    public int workerCount(Map<String, String> tags) {
        return filterWorkerByTag(tags).size();
    }

    private ConcurrentMap<Address, WorkerProfile> filterWorkerByTag(Map<String, String> tagFilter) {
        if (tagFilter == null || tagFilter.isEmpty()) {
            return registerWorker;
        }
        return registerWorker.entrySet().stream()
                .filter(
                        e -> {
                            Map<String, String> workerAttr = e.getValue().getAttributes();
                            if (workerAttr == null || workerAttr.isEmpty()) {
                                return false;
                            }
                            boolean match = true;
                            for (Map.Entry<String, String> entry : tagFilter.entrySet()) {
                                if (!workerAttr.containsKey(entry.getKey())
                                        || !workerAttr
                                                .get(entry.getKey())
                                                .equals(entry.getValue())) {
                                    return false;
                                }
                            }
                            return match;
                        })
                .collect(Collectors.toConcurrentMap(Map.Entry::getKey, Map.Entry::getValue));
    }

    /**
     * Lock that makes fixed-slot selection and reservation atomic across resource handlers.
     *
     * <p>Hold this lock while choosing a worker and reserving one of its unassigned slots.
     * Releasing a reservation does not require the lock.
     */
    Object fixedSlotReservationLock() {
        return fixedSlotReservations.lock();
    }

    /**
     * Whether {@code worker} has a fixed slot that satisfies {@code required} and is not already
     * reserved for an in-flight request.
     */
    boolean hasUnreservedFixedSlot(WorkerProfile worker, ResourceProfile required) {
        return fixedSlotReservations.hasMatchingSlot(worker, required, System.nanoTime());
    }

    /**
     * Reserves one matching fixed slot on {@code worker}. Caller must hold {@link
     * #fixedSlotReservationLock()}.
     *
     * @return the reservation (slot + ownership token), or {@code null} when no matching slot is
     *     free to reserve
     */
    FixedSlotReservations.FixedSlotReservation reserveFixedSlot(
            WorkerProfile worker, ResourceProfile required) {
        return fixedSlotReservations.tryReserve(worker, required, System.nanoTime());
    }

    /**
     * Drops the in-flight lease only when {@code reservation} still owns it. Idempotent for a late
     * or duplicate callback: a replacement lease at the same key is left untouched.
     */
    void releaseFixedSlotReservation(FixedSlotReservations.FixedSlotReservation reservation) {
        fixedSlotReservations.release(reservation);
    }

    boolean isFixedSlotReserved(Address worker, int slotId) {
        return fixedSlotReservations.isReserved(worker, slotId, System.nanoTime());
    }

    /**
     * Test hook. Installs a lease with an explicit deadline and returns its ownership token. A
     * deadline in the past is treated as not reserved on the next read.
     */
    FixedSlotReservations.FixedSlotReservation reserveFixedSlotUntil(
            Address worker, int slotId, long untilNanos) {
        return fixedSlotReservations.reserveUntil(worker, slotId, untilNanos);
    }

    /** Test hook. Rewrites a lease deadline without changing its ownership token. */
    void overrideFixedSlotReservationDeadline(
            FixedSlotReservations.FixedSlotReservation reservation, long untilNanos) {
        fixedSlotReservations.overrideDeadline(reservation, untilNanos);
    }

    /** Same membership-removal path as {@link #memberRemoved}. */
    void releaseFixedSlotReservationsForWorker(Address worker) {
        fixedSlotReservations.releaseWorker(worker);
    }

    int fixedSlotReservationCount() {
        return fixedSlotReservations.activeCount(System.nanoTime());
    }
}
