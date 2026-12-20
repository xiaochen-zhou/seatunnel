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

package org.apache.seatunnel.api.common.metrics;

import lombok.extern.slf4j.Slf4j;

import java.io.IOException;
import java.io.ObjectInputStream;
import java.io.Serializable;
import java.util.Arrays;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Supplier;

@Slf4j
public abstract class AbstractMetricsContext implements MetricsContext, Serializable {

    private static final long serialVersionUID = 1L;

    protected final Map<String, Metric> metrics = new ConcurrentHashMap<>();

    // Gauges and histograms wrap live runtime callbacks or transient window state,
    // so they are excluded from Java serialization and evaluated dynamically during scrape.
    protected transient Map<String, Gauge<?>> gauges = new ConcurrentHashMap<>();

    protected transient Map<String, SlidingWindowHistogram> histograms = new ConcurrentHashMap<>();

    @Override
    public Counter counter(String name) {
        if (metrics.containsKey(name)) {
            return (Counter) metrics.get(name);
        }
        return this.counter(name, new ThreadSafeCounter(name));
    }

    @Override
    public <C extends Counter> C counter(String name, C counter) {
        this.addMetric(name, counter);
        return counter;
    }

    @Override
    public Meter meter(String name) {
        if (metrics.containsKey(name)) {
            return (Meter) metrics.get(name);
        }
        return this.meter(name, new ThreadSafeQPSMeter(name));
    }

    @Override
    public <M extends Meter> M meter(String name, M meter) {
        this.addMetric(name, meter);
        return meter;
    }

    @Override
    public <T extends Number> Gauge<T> gauge(String name, Gauge<T> gauge) {
        if (name == null || gauge == null) {
            log.warn(
                    "Ignoring attempted add of a gauge due to null name or gauge for name {}.",
                    name);
            return null;
        }
        synchronized (this) {
            if (this.metrics.containsKey(name)) {
                log.warn(
                        "Name collision: MetricsContext already contains a Metric with the name '"
                                + name
                                + "'. Gauge will not be reported.");
                return gauge;
            }
            this.gauges.put(name, gauge);
        }
        return gauge;
    }

    @Override
    public Histogram histogram(String name, int windowSize) {
        if (name == null) {
            log.warn("Ignoring attempted add of a histogram due to null name.");
            return MetricsContext.NOOP.histogram(null, windowSize);
        }
        synchronized (this) {
            SlidingWindowHistogram existing = this.histograms.get(name);
            if (existing != null) {
                return existing;
            }
            SlidingWindowHistogram histogram = new SlidingWindowHistogram(name, windowSize);
            this.histograms.put(name, histogram);
            histogram.registerGauges(this);
            return histogram;
        }
    }

    @Override
    public void unregister(String name) {
        if (name == null) {
            return;
        }
        synchronized (this) {
            this.metrics.remove(name);
            this.gauges.remove(name);
            SlidingWindowHistogram histogram = this.histograms.remove(name);
            if (histogram != null) {
                histogram.unregisterGauges(this);
            }
        }
    }

    @Override
    public void unregister(String name, Gauge<?> expectedGauge) {
        if (name == null || expectedGauge == null) {
            return;
        }
        synchronized (this) {
            if (this.gauges.get(name) == expectedGauge) {
                this.gauges.remove(name);
            }
        }
    }

    protected Map<String, Gauge<?>> getGauges() {
        return this.gauges;
    }

    private void readObject(ObjectInputStream in) throws IOException, ClassNotFoundException {
        in.defaultReadObject();
        this.gauges = new ConcurrentHashMap<>();
        this.histograms = new ConcurrentHashMap<>();
    }

    protected void addMetric(String name, Metric metric) {
        if (name == null || metric == null) {
            log.warn(
                    "Ignoring attempted add of a metric due to null name or metric for name {}.",
                    name);
        } else {
            synchronized (this) {
                if (this.gauges.containsKey(name)) {
                    log.warn(
                            "Name collision: MetricsContext already contains a Gauge with the name '"
                                    + name
                                    + "'. Metric will not be reported.");
                    return;
                }
                Metric prior = this.metrics.put(name, metric);
                if (prior != null) {
                    this.metrics.put(name, prior);
                    log.warn(
                            "Name collision: MetricsContext already contains a Metric with the name '"
                                    + name
                                    + "'. Metric will not be reported.");
                }
            }
        }
    }

    @Override
    public String toString() {
        return "AbstractMetricsContext{" + "metrics=" + metrics + '}';
    }

    private static String appendStatSuffix(String name, String stat) {
        int hashIdx = name.indexOf('#');
        return hashIdx < 0
                ? name + stat
                : name.substring(0, hashIdx) + stat + name.substring(hashIdx);
    }

    /** Pure-JDK sliding-window histogram avoiding external math library classpath conflicts. */
    private static final class SlidingWindowHistogram implements Histogram {
        private final String name;
        private final long[] ring;
        private final Map<String, Gauge<?>> statGauges = new ConcurrentHashMap<>();
        private int nextIndex;
        private int size;
        private volatile long count;

        private SlidingWindowHistogram(String name, int windowSize) {
            this.name = name;
            this.ring = new long[Math.max(1, windowSize)];
        }

        private void registerGauges(AbstractMetricsContext context) {
            bindStat(context, ".count", this::getCount);
            bindStat(context, ".mean", this::getMean);
            bindStat(context, ".max", this::getMax);
            bindStat(context, ".p99", () -> getQuantile(0.99d));
        }

        private void bindStat(
                AbstractMetricsContext context, String suffix, Supplier<Number> supplier) {
            String gaugeName = appendStatSuffix(name, suffix);
            Gauge<Number> registered = context.gauge(gaugeName, supplier);
            if (registered != null) {
                statGauges.put(gaugeName, registered);
            }
        }

        private void unregisterGauges(AbstractMetricsContext context) {
            statGauges.forEach(context::unregister);
            statGauges.clear();
        }

        @Override
        public synchronized void update(long value) {
            ring[nextIndex] = value;
            nextIndex = (nextIndex + 1) % ring.length;
            if (size < ring.length) {
                size++;
            }
            count++;
        }

        @Override
        public long getCount() {
            return count;
        }

        @Override
        public double getMean() {
            long[] sorted = sortedSnapshot();
            if (sorted.length == 0) {
                return 0.0d;
            }
            double sum = 0.0d;
            for (long v : sorted) {
                sum += v;
            }
            return sum / sorted.length;
        }

        @Override
        public long getMax() {
            long[] sorted = sortedSnapshot();
            return sorted.length == 0 ? 0L : sorted[sorted.length - 1];
        }

        @Override
        public double getQuantile(double quantile) {
            long[] sorted = sortedSnapshot();
            if (sorted.length == 0) {
                return 0.0d;
            }
            double pos = quantile * (sorted.length + 1);
            if (pos <= 1.0d) {
                return sorted[0];
            }
            if (pos >= sorted.length) {
                return sorted[sorted.length - 1];
            }
            int lower = (int) Math.floor(pos);
            return sorted[lower - 1] + (pos - lower) * (sorted[lower] - sorted[lower - 1]);
        }

        @Override
        public String name() {
            return name;
        }

        @Override
        public Unit unit() {
            return Unit.COUNT;
        }

        private long[] sortedSnapshot() {
            long[] copy;
            synchronized (this) {
                if (size == 0) {
                    return new long[0];
                }
                copy = Arrays.copyOf(ring, size);
            }
            Arrays.sort(copy);
            return copy;
        }
    }
}
