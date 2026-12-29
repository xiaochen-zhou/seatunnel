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

import org.apache.seatunnel.connectors.cdc.base.source.enumerator.state.PendingSplitsState;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;

/** Checkpoint state for {@link MultiInstanceMySqlEnumerator}, keyed by physical instance id. */
public final class MultiInstancePendingSplitsState implements PendingSplitsState {

    private static final long serialVersionUID = 1L;

    private final LinkedHashMap<String, PendingSplitsState> instanceStates;

    public MultiInstancePendingSplitsState(Map<String, PendingSplitsState> instanceStates) {
        this.instanceStates =
                new LinkedHashMap<>(
                        Objects.requireNonNull(instanceStates, "instanceStates must not be null"));
    }

    public Map<String, PendingSplitsState> getInstanceStates() {
        return Collections.unmodifiableMap(instanceStates);
    }

    @Override
    public String toString() {
        return "MultiInstancePendingSplitsState{instanceStates=" + instanceStates.keySet() + '}';
    }
}
