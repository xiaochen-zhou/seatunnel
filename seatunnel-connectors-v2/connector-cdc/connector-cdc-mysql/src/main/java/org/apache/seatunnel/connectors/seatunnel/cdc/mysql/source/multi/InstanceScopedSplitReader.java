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

import org.apache.seatunnel.connectors.cdc.base.source.split.SourceRecords;
import org.apache.seatunnel.connectors.cdc.base.source.split.SourceSplitBase;
import org.apache.seatunnel.connectors.seatunnel.common.source.reader.RecordsWithSplitIds;
import org.apache.seatunnel.connectors.seatunnel.common.source.reader.splitreader.SplitReader;
import org.apache.seatunnel.connectors.seatunnel.common.source.reader.splitreader.SplitsAddition;
import org.apache.seatunnel.connectors.seatunnel.common.source.reader.splitreader.SplitsChange;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;

/**
 * Adapts a single-instance {@link SplitReader} over {@link SourceSplitBase} to operate on {@link
 * MultiInstanceSourceSplit}s for a specific physical MySQL instance, prefixing every returned split
 * id with {@code instanceId}.
 */
public final class InstanceScopedSplitReader
        implements SplitReader<SourceRecords, MultiInstanceSourceSplit> {

    private final String instanceId;
    private final SplitReader<SourceRecords, SourceSplitBase> delegate;

    public InstanceScopedSplitReader(
            String instanceId, SplitReader<SourceRecords, SourceSplitBase> delegate) {
        this.instanceId = Objects.requireNonNull(instanceId, "instanceId must not be null");
        this.delegate = Objects.requireNonNull(delegate, "delegate must not be null");
    }

    @Override
    public RecordsWithSplitIds<SourceRecords> fetch() throws IOException {
        RecordsWithSplitIds<SourceRecords> raw = delegate.fetch();
        return new PrefixedRecordsWithSplitIds(instanceId, raw);
    }

    @Override
    public void handleSplitsChanges(SplitsChange<MultiInstanceSourceSplit> splitsChanges) {
        if (!(splitsChanges instanceof SplitsAddition)) {
            throw new UnsupportedOperationException(
                    String.format(
                            "The SplitChange type of %s is not supported.",
                            splitsChanges.getClass()));
        }
        List<SourceSplitBase> delegateSplits = new ArrayList<>(splitsChanges.splits().size());
        for (MultiInstanceSourceSplit split : splitsChanges.splits()) {
            if (!instanceId.equals(split.getInstanceId())) {
                throw new IllegalArgumentException(
                        String.format(
                                "Split '%s' belongs to instance '%s', expected '%s'.",
                                split.splitId(), split.getInstanceId(), instanceId));
            }
            delegateSplits.add(split.getDelegate());
        }
        delegate.handleSplitsChanges(new SplitsAddition<>(delegateSplits));
    }

    @Override
    public void wakeUp() {
        delegate.wakeUp();
    }

    @Override
    public void close() throws Exception {
        delegate.close();
    }

    private static final class PrefixedRecordsWithSplitIds
            implements RecordsWithSplitIds<SourceRecords> {

        private final String instanceId;
        private final RecordsWithSplitIds<SourceRecords> delegate;
        private final Set<String> finishedSplits;

        private PrefixedRecordsWithSplitIds(
                String instanceId, RecordsWithSplitIds<SourceRecords> delegate) {
            this.instanceId = instanceId;
            this.delegate = delegate;
            Set<String> rawFinished = delegate.finishedSplits();
            if (rawFinished == null || rawFinished.isEmpty()) {
                this.finishedSplits = Collections.emptySet();
            } else {
                Set<String> mapped = new LinkedHashSet<>(rawFinished.size());
                for (String rawId : rawFinished) {
                    mapped.add(MultiInstanceSourceSplit.formatSplitId(instanceId, rawId));
                }
                this.finishedSplits = Collections.unmodifiableSet(mapped);
            }
        }

        @Override
        public String nextSplit() {
            String rawSplit = delegate.nextSplit();
            return rawSplit == null
                    ? null
                    : MultiInstanceSourceSplit.formatSplitId(instanceId, rawSplit);
        }

        @Override
        public SourceRecords nextRecordFromSplit() {
            return delegate.nextRecordFromSplit();
        }

        @Override
        public Set<String> finishedSplits() {
            return finishedSplits;
        }

        @Override
        public void recycle() {
            delegate.recycle();
        }
    }
}
