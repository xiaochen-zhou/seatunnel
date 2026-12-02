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

package org.apache.seatunnel.engine.server.metrics;

import org.apache.seatunnel.api.common.metrics.RawJobMetrics;
import org.apache.seatunnel.engine.server.execution.TaskGroupLocation;

import com.hazelcast.cluster.Member;
import com.hazelcast.internal.metrics.MetricDescriptor;
import com.hazelcast.internal.metrics.collectors.MetricsCollector;
import com.hazelcast.internal.metrics.impl.MetricsCompressor;
import com.hazelcast.logging.ILogger;

import java.util.Collection;
import java.util.Collections;
import java.util.HashSet;
import java.util.Objects;
import java.util.Set;
import java.util.function.UnaryOperator;

public class JobMetricsCollector implements MetricsCollector {

    private final Set<String> taskGroupLocationStrs;
    private final boolean filterByLocation;
    private final MetricsCompressor compressor;
    private final ILogger logger;
    private final UnaryOperator<MetricDescriptor> addPrefixFn;

    public JobMetricsCollector(Member member, ILogger logger) {
        Objects.requireNonNull(member, "member");
        this.logger = Objects.requireNonNull(logger, "logger");

        this.taskGroupLocationStrs = Collections.emptySet();
        this.filterByLocation = false;
        this.addPrefixFn = JobMetricsUtil.addMemberPrefixFn(member);
        this.compressor = new MetricsCompressor();
    }

    public JobMetricsCollector(TaskGroupLocation taskGroupLocation, Member member, ILogger logger) {
        Objects.requireNonNull(taskGroupLocation, "taskGroupLocation");
        Objects.requireNonNull(member, "member");
        this.logger = Objects.requireNonNull(logger, "logger");

        this.taskGroupLocationStrs = Collections.singleton(taskGroupLocation.toString());
        this.filterByLocation = true;
        this.addPrefixFn = JobMetricsUtil.addMemberPrefixFn(member);
        this.compressor = new MetricsCompressor();
    }

    public JobMetricsCollector(
            Collection<TaskGroupLocation> taskGroupLocations, Member member, ILogger logger) {
        Objects.requireNonNull(taskGroupLocations, "taskGroupLocations");
        Objects.requireNonNull(member, "member");
        this.logger = Objects.requireNonNull(logger, "logger");

        Set<String> locationStrs = new HashSet<>(taskGroupLocations.size());
        for (TaskGroupLocation location : taskGroupLocations) {
            if (location != null) {
                locationStrs.add(location.toString());
            }
        }
        this.taskGroupLocationStrs = locationStrs;
        this.filterByLocation = true;
        this.addPrefixFn = JobMetricsUtil.addMemberPrefixFn(member);
        this.compressor = new MetricsCompressor();
    }

    @Override
    public void collectLong(MetricDescriptor descriptor, long value) {
        if (matches(descriptor)) {
            compressor.addLong(addPrefixFn.apply(descriptor), value);
        }
    }

    @Override
    public void collectDouble(MetricDescriptor descriptor, double value) {
        if (matches(descriptor)) {
            compressor.addDouble(addPrefixFn.apply(descriptor), value);
        }
    }

    @Override
    public void collectException(MetricDescriptor descriptor, Exception e) {
        if (matches(descriptor)) {
            logger.warning("Exception when rendering job metrics: " + e, e);
        }
    }

    @Override
    public void collectNoValue(MetricDescriptor descriptor) {}

    public RawJobMetrics getMetrics() {
        return RawJobMetrics.of(compressor.getBlobAndReset());
    }

    private boolean matches(MetricDescriptor descriptor) {
        if (!filterByLocation) {
            return true;
        }
        String taskGroupLocationStr =
                JobMetricsUtil.getTaskGroupLocationFromMetricsDescriptor(descriptor);
        return taskGroupLocationStr != null && taskGroupLocationStrs.contains(taskGroupLocationStr);
    }
}
