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

import org.apache.seatunnel.api.source.SourceSplit;
import org.apache.seatunnel.connectors.cdc.base.source.split.IncrementalSplit;
import org.apache.seatunnel.connectors.cdc.base.source.split.SnapshotSplit;
import org.apache.seatunnel.connectors.cdc.base.source.split.SourceSplitBase;

import java.util.Objects;

/**
 * Wraps a single-instance CDC {@link SourceSplitBase} with its physical {@code instanceId} so that
 * splits from multiple MySQL instances remain globally unique and isolated in reader/checkpoint
 * state even when instances share identical {@code database.table} names.
 */
public final class MultiInstanceSourceSplit implements SourceSplit {

    private static final long serialVersionUID = 1L;
    private static final String SPLIT_ID_SEPARATOR = "::";

    private final String instanceId;
    private final SourceSplitBase delegate;
    private final String splitId;

    public MultiInstanceSourceSplit(String instanceId, SourceSplitBase delegate) {
        this.instanceId = Objects.requireNonNull(instanceId, "instanceId must not be null");
        this.delegate = Objects.requireNonNull(delegate, "delegate must not be null");
        this.splitId = formatSplitId(instanceId, delegate.splitId());
    }

    public static String formatSplitId(String instanceId, String delegateSplitId) {
        return instanceId + SPLIT_ID_SEPARATOR + delegateSplitId;
    }

    public String getInstanceId() {
        return instanceId;
    }

    public SourceSplitBase getDelegate() {
        return delegate;
    }

    public boolean isSnapshotSplit() {
        return delegate.isSnapshotSplit();
    }

    public boolean isIncrementalSplit() {
        return delegate.isIncrementalSplit();
    }

    public SnapshotSplit asSnapshotSplit() {
        return delegate.asSnapshotSplit();
    }

    public IncrementalSplit asIncrementalSplit() {
        return delegate.asIncrementalSplit();
    }

    @Override
    public String splitId() {
        return splitId;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof MultiInstanceSourceSplit)) {
            return false;
        }
        MultiInstanceSourceSplit that = (MultiInstanceSourceSplit) o;
        return Objects.equals(instanceId, that.instanceId) && Objects.equals(splitId, that.splitId);
    }

    @Override
    public int hashCode() {
        return Objects.hash(instanceId, splitId);
    }

    @Override
    public String toString() {
        return "MultiInstanceSourceSplit{"
                + "instanceId='"
                + instanceId
                + '\''
                + ", delegate="
                + delegate
                + '}';
    }
}
