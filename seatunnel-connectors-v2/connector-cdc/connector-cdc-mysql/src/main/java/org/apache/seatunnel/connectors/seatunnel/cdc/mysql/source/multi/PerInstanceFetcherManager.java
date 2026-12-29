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
import org.apache.seatunnel.connectors.seatunnel.common.source.reader.RecordsWithSplitIds;
import org.apache.seatunnel.connectors.seatunnel.common.source.reader.fetcher.SplitFetcher;
import org.apache.seatunnel.connectors.seatunnel.common.source.reader.fetcher.SplitFetcherManager;
import org.apache.seatunnel.connectors.seatunnel.common.source.reader.splitreader.SplitReader;

import lombok.extern.slf4j.Slf4j;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiFunction;

/**
 * {@link SplitFetcherManager} that runs an isolated {@link SplitFetcher} thread per physical MySQL
 * instance inside a single {@link MultiInstanceMySqlReader} subtask.
 *
 * <p>Snapshot splits for the same instance share that instance's fetcher (and therefore reuse its
 * scan fetcher / JDBC connection pool). When an instance enters the incremental phase, its first
 * {@link org.apache.seatunnel.connectors.cdc.base.source.split.IncrementalSplit} reuses the
 * instance's existing fetcher (cleanly closing any prior scan fetcher); if multiple incremental
 * splits of the same instance land on the same subtask ({@code incremental.parallelism >
 * parallelism}), each additional incremental split gets its own dedicated fetcher thread.
 */
@Slf4j
public class PerInstanceFetcherManager
        extends SplitFetcherManager<SourceRecords, MultiInstanceSourceSplit> {

    private final Map<String, SplitFetcher<SourceRecords, MultiInstanceSourceSplit>>
            primaryFetcherByInstance = new HashMap<>();
    private final Set<Integer> incrementalFetcherIds = new HashSet<>();
    private final Map<String, Integer> instanceFetcherOrdinals = new HashMap<>();
    private final AtomicReference<FetcherCreationRequest> pendingCreation;

    public PerInstanceFetcherManager(
            BlockingQueue<RecordsWithSplitIds<SourceRecords>> elementsQueue,
            BiFunction<String, Integer, SplitReader<SourceRecords, MultiInstanceSourceSplit>>
                    splitReaderFactory) {
        this(elementsQueue, splitReaderFactory, new AtomicReference<>());
    }

    private PerInstanceFetcherManager(
            BlockingQueue<RecordsWithSplitIds<SourceRecords>> elementsQueue,
            BiFunction<String, Integer, SplitReader<SourceRecords, MultiInstanceSourceSplit>>
                    splitReaderFactory,
            AtomicReference<FetcherCreationRequest> pendingCreation) {
        super(
                elementsQueue,
                () -> {
                    FetcherCreationRequest req = pendingCreation.get();
                    if (req == null) {
                        throw new IllegalStateException(
                                "PerInstanceFetcherManager createSplitFetcher called without an active instance request");
                    }
                    return splitReaderFactory.apply(req.instanceId, req.fetcherOrdinal);
                });
        this.pendingCreation = pendingCreation;
    }

    @Override
    public synchronized void addSplits(Collection<MultiInstanceSourceSplit> splitsToAdd) {
        if (splitsToAdd == null || splitsToAdd.isEmpty()) {
            return;
        }
        // Group snapshot splits per instance so they stay on the same scan fetcher; handle
        // incremental splits individually in case multiple incremental splits belong to one
        // instance on this subtask.
        Map<String, List<MultiInstanceSourceSplit>> snapshotSplitsByInstance =
                new LinkedHashMap<>();
        List<MultiInstanceSourceSplit> incrementalSplits = new ArrayList<>();

        for (MultiInstanceSourceSplit split : splitsToAdd) {
            if (split.isSnapshotSplit()) {
                snapshotSplitsByInstance
                        .computeIfAbsent(split.getInstanceId(), k -> new ArrayList<>())
                        .add(split);
            } else {
                incrementalSplits.add(split);
            }
        }

        for (Map.Entry<String, List<MultiInstanceSourceSplit>> entry :
                snapshotSplitsByInstance.entrySet()) {
            String instanceId = entry.getKey();
            SplitFetcher<SourceRecords, MultiInstanceSourceSplit> fetcher =
                    getReusablePrimaryFetcher(instanceId);
            if (fetcher != null) {
                fetcher.addSplits(entry.getValue());
            } else {
                fetcher = startNewFetcher(instanceId, entry.getValue(), false);
                primaryFetcherByInstance.put(instanceId, fetcher);
            }
        }

        for (MultiInstanceSourceSplit incrementalSplit : incrementalSplits) {
            String instanceId = incrementalSplit.getInstanceId();
            SplitFetcher<SourceRecords, MultiInstanceSourceSplit> fetcher =
                    getReusablePrimaryFetcher(instanceId);
            if (fetcher != null) {
                incrementalFetcherIds.add(fetcher.getFetcherId());
                fetcher.addSplits(Collections.singletonList(incrementalSplit));
            } else {
                fetcher =
                        startNewFetcher(
                                instanceId, Collections.singletonList(incrementalSplit), true);
                primaryFetcherByInstance.putIfAbsent(instanceId, fetcher);
            }
        }
    }

    private SplitFetcher<SourceRecords, MultiInstanceSourceSplit> getReusablePrimaryFetcher(
            String instanceId) {
        SplitFetcher<SourceRecords, MultiInstanceSourceSplit> existing =
                primaryFetcherByInstance.get(instanceId);
        if (existing == null) {
            return null;
        }
        int fetcherId = existing.getFetcherId();
        if (!fetchers.containsKey(fetcherId)) {
            primaryFetcherByInstance.remove(instanceId);
            incrementalFetcherIds.remove(fetcherId);
            return null;
        }
        if (incrementalFetcherIds.contains(fetcherId)) {
            return null;
        }
        return existing;
    }

    private SplitFetcher<SourceRecords, MultiInstanceSourceSplit> startNewFetcher(
            String instanceId, Collection<MultiInstanceSourceSplit> splits, boolean isIncremental) {
        int ordinal = instanceFetcherOrdinals.getOrDefault(instanceId, 0);
        instanceFetcherOrdinals.put(instanceId, ordinal + 1);

        SplitFetcher<SourceRecords, MultiInstanceSourceSplit> fetcher;
        pendingCreation.set(new FetcherCreationRequest(instanceId, ordinal));
        try {
            fetcher = createSplitFetcher();
        } finally {
            pendingCreation.set(null);
        }
        if (isIncremental) {
            incrementalFetcherIds.add(fetcher.getFetcherId());
        }
        fetcher.addSplits(splits);
        startFetcher(fetcher);
        log.info(
                "Started split fetcher {} (ordinal={}) for MySQL instance '{}' with {} split(s).",
                fetcher.getFetcherId(),
                ordinal,
                instanceId,
                splits.size());
        return fetcher;
    }

    private static final class FetcherCreationRequest {
        private final String instanceId;
        private final int fetcherOrdinal;

        private FetcherCreationRequest(String instanceId, int fetcherOrdinal) {
            this.instanceId = instanceId;
            this.fetcherOrdinal = fetcherOrdinal;
        }
    }
}
