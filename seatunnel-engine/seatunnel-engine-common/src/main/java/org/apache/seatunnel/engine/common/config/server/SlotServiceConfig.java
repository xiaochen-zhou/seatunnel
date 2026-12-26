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

package org.apache.seatunnel.engine.common.config.server;

import lombok.Data;

import java.io.Serializable;

import static com.hazelcast.internal.util.Preconditions.checkNotNegative;
import static com.hazelcast.internal.util.Preconditions.checkPositive;

@Data
public class SlotServiceConfig implements Serializable {

    private AllocateStrategy allocateStrategy =
            ServerConfigOptions.MasterServerConfigOptions.SLOT_ALLOCATE_STRATEGY.defaultValue();

    private boolean dynamicSlot =
            ServerConfigOptions.WorkerServerConfigOptions.DYNAMIC_SLOT.defaultValue();

    private int slotNum = ServerConfigOptions.WorkerServerConfigOptions.SLOT_NUM.defaultValue();

    private boolean orphanSlotReclaimEnabled =
            ServerConfigOptions.MasterServerConfigOptions.ORPHAN_SLOT_RECLAIM_ENABLED
                    .defaultValue();

    private int orphanSlotReclaimIntervalSeconds =
            ServerConfigOptions.MasterServerConfigOptions.ORPHAN_SLOT_RECLAIM_INTERVAL_SECONDS
                    .defaultValue();

    private int orphanSlotReclaimGraceSeconds =
            ServerConfigOptions.MasterServerConfigOptions.ORPHAN_SLOT_RECLAIM_GRACE_SECONDS
                    .defaultValue();

    private boolean orphanSlotReclaimDryRun =
            ServerConfigOptions.MasterServerConfigOptions.ORPHAN_SLOT_RECLAIM_DRY_RUN
                    .defaultValue();

    public void setSlotNum(int slotNum) {
        checkPositive(
                slotNum, ServerConfigOptions.WorkerServerConfigOptions.SLOT_NUM + " must be > 0");
        this.slotNum = slotNum;
    }

    public void setOrphanSlotReclaimIntervalSeconds(int orphanSlotReclaimIntervalSeconds) {
        checkPositive(
                orphanSlotReclaimIntervalSeconds,
                ServerConfigOptions.MasterServerConfigOptions.ORPHAN_SLOT_RECLAIM_INTERVAL_SECONDS
                        + " must be > 0");
        this.orphanSlotReclaimIntervalSeconds = orphanSlotReclaimIntervalSeconds;
    }

    public void setOrphanSlotReclaimGraceSeconds(int orphanSlotReclaimGraceSeconds) {
        checkNotNegative(
                orphanSlotReclaimGraceSeconds,
                ServerConfigOptions.MasterServerConfigOptions.ORPHAN_SLOT_RECLAIM_GRACE_SECONDS
                        + " must be >= 0");
        this.orphanSlotReclaimGraceSeconds = orphanSlotReclaimGraceSeconds;
    }
}
