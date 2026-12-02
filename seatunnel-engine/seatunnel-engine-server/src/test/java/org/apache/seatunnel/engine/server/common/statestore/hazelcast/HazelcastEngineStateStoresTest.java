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

package org.apache.seatunnel.engine.server.common.statestore.hazelcast;

import org.apache.seatunnel.engine.server.common.statestore.EngineStateStoreNames;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import com.hazelcast.cluster.Member;
import com.hazelcast.config.Config;
import com.hazelcast.core.Hazelcast;
import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.map.IMap;
import com.hazelcast.map.listener.MapListener;
import com.hazelcast.spi.impl.NodeEngine;

import java.util.function.BiConsumer;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class HazelcastEngineStateStoresTest {

    private static HazelcastInstance hazelcastInstance;

    @BeforeAll
    static void beforeAll() {
        Config config = new Config();
        config.setClusterName("HazelcastEngineStateStoresTest-" + System.nanoTime());
        hazelcastInstance = Hazelcast.newHazelcastInstance(config);
    }

    @AfterAll
    static void afterAll() {
        if (hazelcastInstance != null) {
            hazelcastInstance.shutdown();
        }
    }

    @Test
    @SuppressWarnings({"unchecked", "rawtypes"})
    void workerNodeShouldLazilyInitOnlyRequestedStoreWithoutListeners() {
        IMap metricsMap = spy(hazelcastInstance.getMap("worker-lazy-metrics"));
        HazelcastInstance mockHz = mock(HazelcastInstance.class);
        when(mockHz.getMap(EngineStateStoreNames.RUNNING_JOB_METRICS)).thenReturn(metricsMap);

        Member liteMember = mock(Member.class);
        when(liteMember.isLiteMember()).thenReturn(true);

        NodeEngine nodeEngine = mock(NodeEngine.class);
        when(nodeEngine.getHazelcastInstance()).thenReturn(mockHz);
        when(nodeEngine.getLocalMember()).thenReturn(liteMember);

        try (HazelcastEngineStateStores stores =
                new HazelcastEngineStateStores(nodeEngine, 8, false)) {
            stores.metricsSnapshotStore();

            verify(mockHz, times(1)).getMap(EngineStateStoreNames.RUNNING_JOB_METRICS);
            verify(mockHz, never()).getMap(EngineStateStoreNames.CHECKPOINT_MONITOR);
            verify(mockHz, never()).getMap(EngineStateStoreNames.CHECKPOINT_ID);
            verify(mockHz, never()).getMap(EngineStateStoreNames.ERROR_HANDLER_COUNTER);
            verify(metricsMap, never()).addEntryListener(any(MapListener.class), anyBoolean());
            verify(metricsMap, never()).forEach(any(BiConsumer.class));
        }

        verify(mockHz, never()).getMap(EngineStateStoreNames.CHECKPOINT_MONITOR);
    }

    @Test
    @SuppressWarnings({"unchecked", "rawtypes"})
    void masterNodeShouldLazilyInitEachStoreWithListenersEnabled() {
        IMap metricsMap = spy(hazelcastInstance.getMap("master-lazy-metrics"));
        IMap checkpointMap = spy(hazelcastInstance.getMap("master-lazy-checkpoint"));
        HazelcastInstance mockHz = mock(HazelcastInstance.class);
        when(mockHz.getMap(EngineStateStoreNames.RUNNING_JOB_METRICS)).thenReturn(metricsMap);
        when(mockHz.getMap(EngineStateStoreNames.CHECKPOINT_MONITOR)).thenReturn(checkpointMap);

        Member masterMember = mock(Member.class);
        when(masterMember.isLiteMember()).thenReturn(false);

        NodeEngine nodeEngine = mock(NodeEngine.class);
        when(nodeEngine.getHazelcastInstance()).thenReturn(mockHz);
        when(nodeEngine.getLocalMember()).thenReturn(masterMember);

        try (HazelcastEngineStateStores stores =
                new HazelcastEngineStateStores(nodeEngine, 4, true)) {
            stores.metricsSnapshotStore();

            verify(mockHz, times(1)).getMap(EngineStateStoreNames.RUNNING_JOB_METRICS);
            verify(mockHz, never()).getMap(EngineStateStoreNames.CHECKPOINT_MONITOR);
            verify(metricsMap, times(1)).addEntryListener(any(MapListener.class), anyBoolean());

            stores.checkpointOverviewStateStore();
            verify(mockHz, times(1)).getMap(EngineStateStoreNames.CHECKPOINT_MONITOR);
            verify(checkpointMap, times(1)).addEntryListener(any(MapListener.class), anyBoolean());
        }
    }
}
