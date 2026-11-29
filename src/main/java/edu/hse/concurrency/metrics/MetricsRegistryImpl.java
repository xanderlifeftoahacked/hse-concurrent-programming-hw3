package edu.hse.concurrency.metrics;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.TreeMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.atomic.LongAdder;

public class MetricsRegistryImpl implements MetricsRegistry {

    private final Map<MetricId, Object> metrics = new HashMap<>();
    private final Map<String, long[]> timerBounds = new HashMap<>();
    private final CopyOnWriteArrayList<RegistrationListener> listeners = new CopyOnWriteArrayList<>();

    @Override
    public Counter counter(String name, Map<String, String> tags) {
        MetricId id = new MetricId(name, tags);
        if (!name.endsWith("_total")) {
            throw new IllegalArgumentException("Counter name must end with _total: " + name);
        }
        return (Counter) register(id, MetricType.COUNTER, new CounterImpl());
    }

    @Override
    public Gauge gauge(String name, Map<String, String> tags) {
        MetricId id = new MetricId(name, tags);
        if (name.endsWith("_total") || name.endsWith("_seconds") || name.endsWith("_bucket")
                || name.endsWith("_count") || name.endsWith("_sum")) {
            throw new IllegalArgumentException("Invalid gauge name: " + name);
        }
        return (Gauge) register(id, MetricType.GAUGE, new GaugeImpl());
    }

    @Override
    public Timer timer(String name, Map<String, String> tags, long... upperBoundsNanos) {
        Objects.requireNonNull(upperBoundsNanos, "upperBoundsNanos");
        MetricId id = new MetricId(name, tags);
        if (!name.endsWith("_seconds")) {
            throw new IllegalArgumentException("Timer name must end with _seconds: " + name);
        }
        long[] bounds = upperBoundsNanos.clone();
        if (bounds.length < 1 || bounds.length > 20) {
            throw new IllegalArgumentException("Timer must have from 1 to 20 bounds");
        }
        for (int i = 0; i < bounds.length; i++) {
            if (bounds[i] < 0 || i > 0 && bounds[i] <= bounds[i - 1]) {
                throw new IllegalArgumentException("Timer bounds must be nonnegative and strictly increasing");
            }
        }

        synchronized (metrics) {
            long[] current = timerBounds.get(name);
            if (current == null) {
                timerBounds.put(name, bounds);
            } else if (!Arrays.equals(current, bounds)) {
                throw new IllegalArgumentException("Different bounds for timer: " + name);
            } else {
                bounds = current;
            }
        }
        return (Timer) register(id, MetricType.TIMER, new TimerImpl(bounds));
    }

    @Override
    public String scrape() {
        List<Map.Entry<MetricId, Object>> entries;
        synchronized (metrics) {
            entries = new ArrayList<>(metrics.entrySet());
        }
        Map<String, List<Map.Entry<MetricId, Object>>> byName = new TreeMap<>();
        for (Map.Entry<MetricId, Object> entry : entries) {
            byName.computeIfAbsent(entry.getKey().name(), key -> new ArrayList<>()).add(entry);
        }

        StringBuilder out = new StringBuilder();
        for (List<Map.Entry<MetricId, Object>> series : byName.values()) {
            MetricId firstId = series.getFirst().getKey();
            Object first = series.getFirst().getValue();
            out.append("# TYPE ").append(firstId.name()).append(' ').append(typeName(first)).append('\n');
            for (Map.Entry<MetricId, Object> entry : series) {
                MetricId id = entry.getKey();
                switch (entry.getValue()) {
                    case CounterImpl counter -> appendSample(out, id, counter.count());
                    case GaugeImpl gauge -> appendSample(out, id, gauge.get());
                    case TimerImpl timer -> appendTimer(out, id, timer);
                    default -> throw new IllegalStateException("Unknown metric type");
                }
            }
        }
        return out.toString();
    }

    @Override
    public Registration onRegistration(RegistrationListener listener) {
        Objects.requireNonNull(listener, "listener");
        listeners.add(listener);
        return () -> listeners.remove(listener);
    }

    private Object register(MetricId id, MetricType type, Object metric) {
        Object result = metric;
        boolean added = false;
        synchronized (metrics) {
            Object current = metrics.get(id);
            if (current == null) {
                metrics.put(id, metric);
                added = true;
            } else {
                result = current;
            }
        }
        if (added) {
            for (RegistrationListener listener : listeners) {
                try {
                    listener.onRegistration(id, type);
                } catch (RuntimeException ignored) {
                }
            }
        }
        return result;
    }

    private static String typeName(Object metric) {
        return switch (metric) {
            case CounterImpl ignored -> "counter";
            case GaugeImpl ignored -> "gauge";
            case TimerImpl ignored -> "histogram";
            default -> throw new IllegalStateException("Unknown metric type");
        };
    }

    private static void appendSample(StringBuilder out, MetricId id, long value) {
        out.append(id.name());
        appendTags(out, id.tags(), null);
        out.append(' ').append(value).append('\n');
    }

    private static void appendTimer(StringBuilder out, MetricId id, TimerImpl timer) {
        TimerSnapshot snapshot = timer.snapshot();
        for (int i = 0; i < timer.bounds.length; i++) {
            out.append(id.name()).append("_bucket");
            appendTags(out, id.tags(), seconds(timer.bounds[i]));
            out.append(' ').append(snapshot.cumulativeBuckets().get(i)).append('\n');
        }
        out.append(id.name()).append("_bucket");
        appendTags(out, id.tags(), "+Inf");
        out.append(' ').append(snapshot.count()).append('\n');
        out.append(id.name()).append("_count");
        appendTags(out, id.tags(), null);
        out.append(' ').append(snapshot.count()).append('\n');
        out.append(id.name()).append("_sum");
        appendTags(out, id.tags(), null);
        out.append(' ').append(seconds(snapshot.totalNanos())).append('\n');
    }

    private static void appendTags(StringBuilder out, Map<String, String> tags, String le) {
        if (tags.isEmpty() && le == null) {
            return;
        }
        out.append('{');
        boolean comma = false;
        for (Map.Entry<String, String> tag : tags.entrySet()) {
            if (comma) {
                out.append(',');
            }
            out.append(tag.getKey()).append("=\"");
            appendEscaped(out, tag.getValue());
            out.append('"');
            comma = true;
        }
        if (le != null) {
            if (comma) {
                out.append(',');
            }
            out.append("le=\"").append(le).append('"');
        }
        out.append('}');
    }

    private static void appendEscaped(StringBuilder out, String value) {
        for (int i = 0; i < value.length(); i++) {
            char ch = value.charAt(i);
            switch (ch) {
                case '\\' -> out.append("\\\\");
                case '"' -> out.append("\\\"");
                case '\n' -> out.append("\\n");
                default -> out.append(ch);
            }
        }
    }

    private static String seconds(long nanos) {
        return BigDecimal.valueOf(nanos).scaleByPowerOfTen(-9).stripTrailingZeros().toPlainString();
    }

    private static final class CounterImpl implements Counter {
        private final LongAdder value = new LongAdder();

        @Override
        public void increment() {
            value.increment();
        }

        @Override
        public long count() {
            return value.sum();
        }
    }

    private static final class GaugeImpl implements Gauge {
        private final AtomicLong value = new AtomicLong();

        @Override
        public void set(long value) {
            this.value.set(value);
        }

        @Override
        public long get() {
            return value.get();
        }
    }

    private static final class TimerImpl implements Timer {
        private final long[] bounds;
        private final AtomicReference<State> state;

        private TimerImpl(long[] bounds) {
            this.bounds = bounds;
            state = new AtomicReference<>(new State(0, 0, 0, new long[bounds.length + 1]));
        }

        @Override
        public void record(long nanos) {
            if (nanos < 0) {
                throw new IllegalArgumentException("Negative timer value: " + nanos);
            }
            int index = Arrays.binarySearch(bounds, nanos);
            int bucket = index >= 0 ? index : -index - 1;
            while (true) {
                State current = state.get();
                long[] buckets = current.buckets.clone();
                buckets[bucket]++;
                State next = new State(current.count + 1, current.totalNanos + nanos,
                        Math.max(current.maxNanos, nanos), buckets);
                if (state.compareAndSet(current, next)) {
                    return;
                }
            }
        }

        @Override
        public TimerSnapshot snapshot() {
            State current = state.get();
            List<Long> buckets = new ArrayList<>(current.buckets.length);
            long sum = 0;
            for (long bucket : current.buckets) {
                sum += bucket;
                buckets.add(sum);
            }
            return new TimerSnapshot(current.count, current.totalNanos, current.maxNanos, buckets);
        }
    }

    private static final class State {
        private final long count;
        private final long totalNanos;
        private final long maxNanos;
        private final long[] buckets;

        private State(long count, long totalNanos, long maxNanos, long[] buckets) {
            this.count = count;
            this.totalNanos = totalNanos;
            this.maxNanos = maxNanos;
            this.buckets = buckets;
        }
    }
}
