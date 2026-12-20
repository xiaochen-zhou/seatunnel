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

package org.apache.seatunnel.engine.server;

import org.apache.seatunnel.common.utils.ReflectionUtils;
import org.apache.seatunnel.engine.common.config.EngineConfig;
import org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture;
import org.apache.seatunnel.engine.core.job.JobImmutableInformation;
import org.apache.seatunnel.engine.server.common.SeaTunnelEngineContext;
import org.apache.seatunnel.engine.server.dag.physical.PhysicalPlan;
import org.apache.seatunnel.engine.server.dag.physical.PipelineLocation;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;
import org.apache.seatunnel.engine.server.master.JobMaster;
import org.apache.seatunnel.engine.server.resourcemanager.OrphanSlotReconciler;
import org.apache.seatunnel.engine.server.resourcemanager.resource.CPU;
import org.apache.seatunnel.engine.server.resourcemanager.resource.Memory;
import org.apache.seatunnel.engine.server.resourcemanager.resource.ResourceProfile;
import org.apache.seatunnel.engine.server.resourcemanager.resource.SlotProfile;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import com.hazelcast.cluster.Address;
import com.hazelcast.logging.ILogger;
import com.hazelcast.map.IMap;
import com.hazelcast.spi.impl.NodeEngineImpl;

import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

public class CoordinatorServiceOrphanSlotReconcilerTest {

    @SuppressWarnings("unchecked")
    @Test
    public void testCollectValidSlotSnapshotExcludesSupersededPreApplyAndCollectsProtectedJobs()
            throws Exception {
        CoordinatorService coordinatorService = newMockCoordinatorService();
        try {
            Address worker = new Address("127.0.0.1", 5801);
            PipelineLocation pipeline = new PipelineLocation(100L, 1);
            TaskGroupLocation tg1 = new TaskGroupLocation(100L, 1, 1L);
            TaskGroupLocation tg2 = new TaskGroupLocation(100L, 1, 2L);

            SlotProfile currentOwned = assignedSlot(worker, 1, 100L, "seq-owned");
            SlotProfile stalePreApply = assignedSlot(worker, 2, 100L, "seq-stale-preapply");
            SlotProfile newlyPreApplied = assignedSlot(worker, 3, 100L, "seq-new-preapply");

            Map<TaskGroupLocation, SlotProfile> ownedSlots = new HashMap<>();
            ownedSlots.put(tg1, currentOwned);
            IMap<PipelineLocation, Map<TaskGroupLocation, SlotProfile>> ownedMap = mock(IMap.class);
            when(ownedMap.values()).thenReturn(Collections.singletonList(ownedSlots));
            ReflectionUtils.setField(coordinatorService, "ownedSlotProfilesIMap", ownedMap);

            Map<TaskGroupLocation, CompletableFuture<SlotProfile>> preApplyFutures =
                    new ConcurrentHashMap<>();
            preApplyFutures.put(tg1, CompletableFuture.completedFuture(stalePreApply));
            preApplyFutures.put(tg2, CompletableFuture.completedFuture(newlyPreApplied));

            PhysicalPlan physicalPlan = mock(PhysicalPlan.class);
            when(physicalPlan.getPreApplyResourceFutures()).thenReturn(preApplyFutures);
            JobMaster runningMaster = mock(JobMaster.class);
            when(runningMaster.getPhysicalPlan()).thenReturn(physicalPlan);
            Map<Long, JobMaster> runningJobMasterMap =
                    (Map<Long, JobMaster>)
                            ReflectionUtils.getField(coordinatorService, "runningJobMasterMap")
                                    .get();
            runningJobMasterMap.put(100L, runningMaster);

            Set<Long> schedulingPendingJobIds =
                    (Set<Long>)
                            ReflectionUtils.getField(coordinatorService, "schedulingPendingJobIds")
                                    .get();
            schedulingPendingJobIds.add(300L);

            JobImmutableInformation schedulingInfo = mock(JobImmutableInformation.class);
            when(schedulingInfo.getJobId()).thenReturn(400L);
            JobMaster schedulingMaster = mock(JobMaster.class);
            when(schedulingMaster.getJobImmutableInformation()).thenReturn(schedulingInfo);
            Set<JobMaster> schedulingJobMasters =
                    (Set<JobMaster>)
                            ReflectionUtils.getField(coordinatorService, "schedulingJobMasters")
                                    .get();
            schedulingJobMasters.add(schedulingMaster);

            OrphanSlotReconciler.ValidSlotSnapshot snapshot =
                    coordinatorService.collectValidSlotSnapshot();
            Assertions.assertNotNull(snapshot);
            Assertions.assertTrue(snapshot.getValidSlots().contains(currentOwned));
            Assertions.assertTrue(snapshot.getValidSlots().contains(newlyPreApplied));
            Assertions.assertFalse(snapshot.getValidSlots().contains(stalePreApply));
            Assertions.assertTrue(snapshot.getProtectedJobIds().contains(300L));
            Assertions.assertTrue(snapshot.getProtectedJobIds().contains(400L));
        } finally {
            coordinatorService.shutdown();
        }
    }

    @Test
    public void testReconcileOrphanSlotsSkipsWhenMasterIsNotActive() {
        CoordinatorService coordinatorService = newMockCoordinatorService();
        try {
            OrphanSlotReconciler.ReconcileResult result = coordinatorService.reconcileOrphanSlots();
            Assertions.assertTrue(result.isSkipped());
        } finally {
            coordinatorService.shutdown();
        }
    }

    private CoordinatorService newMockCoordinatorService() {
        NodeEngineImpl nodeEngine = mock(NodeEngineImpl.class);
        ILogger logger = mock(ILogger.class);
        when(nodeEngine.getLogger(any(Class.class))).thenReturn(logger);
        SeaTunnelServer server = mock(SeaTunnelServer.class);
        when(server.isMasterNode()).thenReturn(false);
        SeaTunnelEngineContext engineContext = mock(SeaTunnelEngineContext.class);
        when(server.getEngineContext()).thenReturn(engineContext);

        EngineConfig engineConfig = new EngineConfig();
        engineConfig.getSlotServiceConfig().setOrphanSlotReclaimEnabled(true);
        return new CoordinatorService(nodeEngine, server, engineContext, engineConfig);
    }

    private static SlotProfile assignedSlot(
            Address address, int slotId, long ownerJobId, String sequence) {
        SlotProfile profile =
                new SlotProfile(
                        address, slotId, new ResourceProfile(CPU.of(1), Memory.of(1024)), sequence);
        profile.assign(ownerJobId, sequence);
        return profile;
    }
}
