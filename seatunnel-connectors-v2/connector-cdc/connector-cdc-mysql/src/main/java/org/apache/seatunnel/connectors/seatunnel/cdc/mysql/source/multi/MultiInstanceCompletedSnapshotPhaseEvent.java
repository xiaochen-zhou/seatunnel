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

import io.debezium.relational.TableId;
import lombok.AllArgsConstructor;
import lombok.Data;

import java.util.List;

/** Notifies the enumerator that an instance's incremental split entered pure binlog phase. */
@Data
@AllArgsConstructor
public class MultiInstanceCompletedSnapshotPhaseEvent implements SourceEvent {

    private static final long serialVersionUID = 1L;

    private final String instanceId;
    private final List<TableId> tableIds;
}
