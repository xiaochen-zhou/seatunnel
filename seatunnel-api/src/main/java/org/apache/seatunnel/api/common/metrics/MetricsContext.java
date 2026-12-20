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

import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Supplier;

public interface MetricsContext {

    /** Null-object {@link Scope} whose operations are safe no-ops and never return {@code null}. */
    Scope NOOP = NoOpMetricsContext.INSTANCE;

    /** Returns {@code context} if non-null, otherwise {@link #NOOP}. */
    static MetricsContext orNoop(MetricsContext context) {
        return context == null ? NOOP : context;
    }

    /** Returns {@code scope} if non-null, otherwise {@link #NOOP}. */
    static Scope orNoop(Scope scope) {
        return scope == null ? NOOP : scope;
    }

    /**
     * registers a {@link ThreadSafeCounter} with SeaTunnel.
     *
     * @param name name of the counter
     * @return the created counter
     */
    Counter counter(String name);

    /**
     * Registers a {@link Counter} with SeaTunnel.
     *
     * @param name name of the counter
     * @param counter counter to register
     * @param <C> counter type
     * @return the given counter
     */
    <C extends Counter> C counter(String name, C counter);

    /**
     * Registers a {@link ThreadSafeQPSMeter} with SeaTunnel.
     *
     * @param name name of the meter
     * @return the registered meter
     */
    Meter meter(String name);

    /**
     * Registers a new {@link Meter} with SeaTunnel.
     *
     * @param name name of the meter
     * @param meter meter to register
     * @param <M> meter type
     * @return the registered meter
     */
    <M extends Meter> M meter(String name, M meter);

    /**
     * Registers a {@link Gauge} with SeaTunnel.
     *
     * @param name name of the gauge
     * @param gauge gauge to register
     * @param <T> numeric value type
     * @return the registered gauge
     */
    default <T extends Number> Gauge<T> gauge(String name, Gauge<T> gauge) {
        return gauge;
    }

    /**
     * Registers a {@link Gauge} backed by a live {@link Supplier} with {@link Unit#COUNT}.
     *
     * @param name name of the gauge
     * @param supplier supplier returning the current value
     * @param <T> numeric value type
     * @return the registered gauge
     */
    default <T extends Number> Gauge<T> gauge(String name, Supplier<T> supplier) {
        return gauge(name, Unit.COUNT, supplier);
    }

    /**
     * Registers a {@link Gauge} backed by a live {@link Supplier} with the given {@link Unit}.
     *
     * @param name name of the gauge
     * @param unit metric unit
     * @param supplier supplier returning the current value
     * @param <T> numeric value type
     * @return the registered gauge
     */
    default <T extends Number> Gauge<T> gauge(String name, Unit unit, Supplier<T> supplier) {
        if (name == null || supplier == null) {
            return null;
        }
        Unit resolvedUnit = unit == null ? Unit.COUNT : unit;
        Gauge<T> gauge =
                new Gauge<T>() {
                    @Override
                    public T getValue() {
                        return supplier.get();
                    }

                    @Override
                    public String name() {
                        return name;
                    }

                    @Override
                    public Unit unit() {
                        return resolvedUnit;
                    }
                };
        return gauge(name, gauge);
    }

    /**
     * Registers or returns an existing sliding-window {@link Histogram} with a default window size
     * of 100 samples, exposing {@code .count}, {@code .mean}, {@code .max}, and {@code .p99}
     * gauges.
     *
     * @param name histogram base metric name
     * @return the registered histogram, or {@code null} if unsupported
     */
    default Histogram histogram(String name) {
        return histogram(name, 100);
    }

    /**
     * Registers or returns an existing sliding-window {@link Histogram} with the given window size,
     * exposing {@code .count}, {@code .mean}, {@code .max}, and {@code .p99} gauges.
     *
     * @param name histogram base metric name
     * @param windowSize maximum number of recent samples retained in the sliding window
     * @return the registered histogram, or {@code null} if unsupported
     */
    default Histogram histogram(String name, int windowSize) {
        return NoOpMetricsContext.NOOP_HISTOGRAM;
    }

    /**
     * Unregisters a previously registered metric by name.
     *
     * @param name metric name to remove
     */
    default void unregister(String name) {}

    /**
     * Unregisters a previously registered {@link Gauge} only if the currently registered instance
     * matches {@code expectedGauge}, preventing an older component's close from removing a newer
     * replacement gauge.
     *
     * @param name gauge metric name
     * @param expectedGauge expected gauge instance
     */
    default void unregister(String name, Gauge<?> expectedGauge) {
        unregister(name);
    }

    /**
     * Creates an {@link AutoCloseable} scoped view that applies an optional metric prefix and
     * {@code #scope} suffix, and unregisters every metric created through it on {@link
     * Scope#close()}.
     *
     * @param prefix optional dotted prefix (for example {@code "starrocks.sink"})
     * @param scope optional table/replica scope suffix (for example {@code "db.orders.replica0"})
     * @return scoped metrics context that cleans up its own registrations on close
     */
    default Scope scope(String prefix, String scope) {
        return new DefaultScope(this, prefix, scope);
    }

    /**
     * Scoped {@link MetricsContext} view that unregisters all of its metrics on {@link #close()}.
     */
    interface Scope extends MetricsContext, AutoCloseable {
        @Override
        void close();
    }

    /** Default {@link Scope} implementation delegating to the parent {@link MetricsContext}. */
    final class DefaultScope implements Scope {
        private final MetricsContext delegate;
        private final String prefix;
        private final String scope;
        private final Set<String> registeredNames = ConcurrentHashMap.newKeySet();
        private final Map<String, Gauge<?>> registeredGauges = new ConcurrentHashMap<>();

        private DefaultScope(MetricsContext delegate, String prefix, String scope) {
            this.delegate = delegate;
            this.prefix = prefix;
            this.scope = scope;
        }

        private String formatName(String name) {
            if (name == null) {
                return null;
            }
            String base = (prefix == null || prefix.isEmpty()) ? name : prefix + "." + name;
            return (scope == null || scope.isEmpty()) ? base : base + "#" + scope;
        }

        @Override
        public Counter counter(String name) {
            String key = formatName(name);
            if (key != null) {
                registeredNames.add(key);
            }
            return delegate.counter(key);
        }

        @Override
        public <C extends Counter> C counter(String name, C counter) {
            String key = formatName(name);
            if (key != null) {
                registeredNames.add(key);
            }
            return delegate.counter(key, counter);
        }

        @Override
        public Meter meter(String name) {
            String key = formatName(name);
            if (key != null) {
                registeredNames.add(key);
            }
            return delegate.meter(key);
        }

        @Override
        public <M extends Meter> M meter(String name, M meter) {
            String key = formatName(name);
            if (key != null) {
                registeredNames.add(key);
            }
            return delegate.meter(key, meter);
        }

        @Override
        public <T extends Number> Gauge<T> gauge(String name, Gauge<T> gauge) {
            String key = formatName(name);
            if (key == null || gauge == null) {
                return null;
            }
            Gauge<T> registered = delegate.gauge(key, gauge);
            if (registered != null) {
                registeredGauges.put(key, registered);
            }
            return registered;
        }

        @Override
        public <T extends Number> Gauge<T> gauge(String name, Unit unit, Supplier<T> supplier) {
            String key = formatName(name);
            if (key == null || supplier == null) {
                return null;
            }
            Gauge<T> registered = delegate.gauge(key, unit, supplier);
            if (registered != null) {
                registeredGauges.put(key, registered);
            }
            return registered;
        }

        @Override
        public Histogram histogram(String name, int windowSize) {
            String key = formatName(name);
            if (key == null) {
                return NoOpMetricsContext.NOOP_HISTOGRAM;
            }
            registeredNames.add(key);
            return delegate.histogram(key, windowSize);
        }

        @Override
        public void unregister(String name) {
            String key = formatName(name);
            if (key == null) {
                return;
            }
            registeredGauges.remove(key);
            registeredNames.remove(key);
            delegate.unregister(key);
        }

        @Override
        public void unregister(String name, Gauge<?> expectedGauge) {
            String key = formatName(name);
            if (key == null || expectedGauge == null) {
                return;
            }
            registeredGauges.remove(key, expectedGauge);
            delegate.unregister(key, expectedGauge);
        }

        @Override
        public void close() {
            registeredGauges.forEach(delegate::unregister);
            registeredGauges.clear();
            registeredNames.forEach(delegate::unregister);
            registeredNames.clear();
        }
    }

    /** Null-object implementation eliminating null checks in connector metric code. */
    final class NoOpMetricsContext implements Scope {
        static final NoOpMetricsContext INSTANCE = new NoOpMetricsContext();
        static final Counter NOOP_COUNTER =
                new Counter() {
                    @Override
                    public void inc() {}

                    @Override
                    public void inc(long n) {}

                    @Override
                    public void dec() {}

                    @Override
                    public void dec(long n) {}

                    @Override
                    public void set(long n) {}

                    @Override
                    public long getCount() {
                        return 0L;
                    }

                    @Override
                    public String name() {
                        return "noop";
                    }

                    @Override
                    public Unit unit() {
                        return Unit.COUNT;
                    }
                };
        static final Meter NOOP_METER =
                new Meter() {
                    @Override
                    public void markEvent() {}

                    @Override
                    public void markEvent(long n) {}

                    @Override
                    public double getRate() {
                        return 0.0d;
                    }

                    @Override
                    public long getCount() {
                        return 0L;
                    }

                    @Override
                    public String name() {
                        return "noop";
                    }

                    @Override
                    public Unit unit() {
                        return Unit.COUNT;
                    }
                };
        static final Histogram NOOP_HISTOGRAM =
                new Histogram() {
                    @Override
                    public void update(long value) {}

                    @Override
                    public long getCount() {
                        return 0L;
                    }

                    @Override
                    public double getMean() {
                        return 0.0d;
                    }

                    @Override
                    public long getMax() {
                        return 0L;
                    }

                    @Override
                    public double getQuantile(double quantile) {
                        return 0.0d;
                    }

                    @Override
                    public String name() {
                        return "noop";
                    }

                    @Override
                    public Unit unit() {
                        return Unit.COUNT;
                    }
                };

        private NoOpMetricsContext() {}

        @Override
        public Counter counter(String name) {
            return NOOP_COUNTER;
        }

        @Override
        public <C extends Counter> C counter(String name, C counter) {
            return counter;
        }

        @Override
        public Meter meter(String name) {
            return NOOP_METER;
        }

        @Override
        public <M extends Meter> M meter(String name, M meter) {
            return meter;
        }

        @Override
        public <T extends Number> Gauge<T> gauge(String name, Gauge<T> gauge) {
            return gauge;
        }

        @Override
        public Histogram histogram(String name, int windowSize) {
            return NOOP_HISTOGRAM;
        }

        @Override
        public Scope scope(String prefix, String scope) {
            return this;
        }

        @Override
        public void close() {}
    }
}
