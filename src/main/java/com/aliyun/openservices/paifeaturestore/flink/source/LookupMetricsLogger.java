package com.aliyun.openservices.paifeaturestore.flink.source;

import org.slf4j.LoggerFactory;

import java.util.Locale;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.LongSupplier;

/** Per-subtask window metrics; no state or lock is shared across subtasks. */
class LookupMetricsLogger {
    static final long DEFAULT_LOG_INTERVAL_MS = 60_000L;
    static final long DEFAULT_SLOW_THRESHOLD_MS = 200L;
    static final int DEFAULT_MAX_SLOW_LOGS_PER_WINDOW = 5;

    private static final org.slf4j.Logger LOG = LoggerFactory.getLogger(LookupMetricsLogger.class);
    private static final long[] BUCKET_UPPER_BOUNDS_MS = {
            1, 2, 5, 10, 20, 50, 80, 100, 150, 200, 300, 500, 1000, 2000, 5000
    };
    private static final LogSink SLF4J_SINK = new LogSink() {
        @Override
        public void info(String message) {
            LOG.info(message);
        }

        @Override
        public void warn(String message) {
            LOG.warn(message);
        }

        @Override
        public void error(String message, Throwable throwable) {
            LOG.error(message, throwable);
        }
    };

    enum RequestType {
        CACHE_HIT("cacheHit"), IN_FLIGHT_HIT("inFlightHit"), CACHE_MISS("cacheMiss"),
        EVICTING("evicting"), UNKNOWN("unknown");

        private final String text;

        RequestType(String text) {
            this.text = text;
        }
    }

    enum Status {
        FOUND("found"), NOT_FOUND("notFound"), ERROR("error");

        private final String text;

        Status(String text) {
            this.text = text;
        }
    }

    interface LogSink {
        void info(String message);

        void warn(String message);

        void error(String message, Throwable throwable);
    }

    private final String featureViewName;
    private final int subtask;
    private final long logIntervalMs;
    private final long slowThresholdMs;
    private final int maxSlowLogsPerWindow;
    private final LongSupplier clock;
    private final LogSink logSink;
    private final AtomicLong inFlight = new AtomicLong();
    private final Object windowLock = new Object();
    private Window window;
    private boolean closed;

    LookupMetricsLogger(String featureViewName, int subtask) {
        this(featureViewName, subtask, DEFAULT_LOG_INTERVAL_MS, DEFAULT_SLOW_THRESHOLD_MS,
                DEFAULT_MAX_SLOW_LOGS_PER_WINDOW, LookupMetricsLogger::monotonicMillis, SLF4J_SINK);
    }

    LookupMetricsLogger(String featureViewName, int subtask, long logIntervalMs,
            long slowThresholdMs, int maxSlowLogsPerWindow, LongSupplier clock, LogSink logSink) {
        this.featureViewName = featureViewName;
        this.subtask = subtask;
        this.logIntervalMs = logIntervalMs;
        this.slowThresholdMs = slowThresholdMs;
        this.maxSlowLogsPerWindow = maxSlowLogsPerWindow;
        this.clock = clock;
        this.logSink = logSink;
        this.window = new Window(clock.getAsLong(), 0L);
    }

    void beginRequest() {
        Window completed;
        synchronized (windowLock) {
            completed = rotateWindowIfDue(clock.getAsLong());
            long current = inFlight.incrementAndGet();
            window.maxInFlight = Math.max(window.maxInFlight, current);
        }
        logWindow(completed);
    }

    void completeRequest(RequestType type, Status status, LookupLoadMetrics load,
            long invokeNanos, long completeNanos, long e2eNanos,
            String joinId, Throwable throwable) {
        long e2eMs = millis(e2eNanos);
        boolean slow = e2eMs >= slowThresholdMs;
        boolean error = status == Status.ERROR || throwable != null;
        boolean emitSlow = false;
        boolean emitError = false;
        long currentInFlight;
        Window completed;
        Window lateCompleted;
        synchronized (windowLock) {
            long nowMs = clock.getAsLong();
            // Decrement with the window update so close cannot exclude a request
            // whose begin has already been counted while its completion is in progress.
            completed = rotateWindowIfDue(nowMs);
            currentInFlight = inFlight.decrementAndGet();
            window.total++;
            switch (type) {
                case CACHE_HIT:
                    window.cacheHit++;
                    break;
                case IN_FLIGHT_HIT:
                    window.inFlightHit++;
                    break;
                case CACHE_MISS:
                    window.cacheMiss++;
                    break;
                case EVICTING:
                    window.evicting++;
                    break;
                default:
                    break;
            }
            if (status == Status.FOUND) {
                window.found++;
            } else if (status == Status.NOT_FOUND) {
                window.notFound++;
            } else {
                window.err++;
            }
            if (load != null) {
                if (load.queueWaitNs >= 0) {
                    window.queueWait.record(load.queueWaitNs);
                }
                if (load.fetchNs >= 0) {
                    window.fetch.record(load.fetchNs);
                }
                if (load.convertNs >= 0) {
                    window.convert.record(load.convertNs);
                }
            }
            window.invoke.record(invokeNanos);
            window.complete.record(completeNanos);
            window.e2e.record(e2eNanos);
            if (slow) {
                window.slowCount++;
            }
            // An error always has an independent quota, even when five slow lookups
            // have already printed in this window. Error+slow produces only ERROR.
            if (error) {
                if (window.errorDetailCount < maxSlowLogsPerWindow) {
                    window.errorDetailCount++;
                    emitError = true;
                } else {
                    window.errSuppressed++;
                }
            } else if (slow) {
                if (window.slowDetailCount < maxSlowLogsPerWindow) {
                    window.slowDetailCount++;
                    emitSlow = true;
                } else {
                    window.slowSuppressed++;
                }
            }
            // close flushes the current window and marks the logger closed. Requests
            // that were already in flight still get one grouped final summary.
            lateCompleted = closed && currentInFlight == 0 ? flushWindowLocked(nowMs) : null;
        }
        logWindow(completed);
        logWindow(lateCompleted);
        if (emitError || emitSlow) {
            String message = formatDetail(type, status, load, invokeNanos,
                    completeNanos, e2eNanos, joinId, currentInFlight);
            if (emitError) {
                logSink.error(message, throwable);
            } else {
                logSink.warn(message);
            }
        }
    }

    void recordNullKey() {
        Window completed;
        synchronized (windowLock) {
            completed = rotateWindowIfDue(clock.getAsLong());
            window.total++;
            window.nullKey++;
        }
        logWindow(completed);
    }

    void flush() {
        Window completed;
        synchronized (windowLock) {
            completed = flushWindowLocked(clock.getAsLong());
        }
        logWindow(completed);
    }

    void shutdown() {
        Window completed;
        synchronized (windowLock) {
            closed = true;
            completed = flushWindowLocked(clock.getAsLong());
        }
        logWindow(completed);
    }

    /** Must be called with windowLock held. */
    private Window rotateWindowIfDue(long nowMs) {
        if (nowMs - window.startMs < logIntervalMs) {
            return null;
        }
        return flushWindowLocked(nowMs);
    }

    /** Must be called with windowLock held. */
    private Window flushWindowLocked(long nowMs) {
        window.endMs = nowMs;
        window.currentInFlight = inFlight.get();
        // Stalled-only windows are crucial backpressure evidence and must not vanish.
        Window completed = window.total > 0 || window.maxInFlight > 0 ? window : null;
        window = new Window(nowMs, window.currentInFlight);
        return completed;
    }

    private void logWindow(Window completed) {
        if (completed != null) {
            logSink.info(formatWindow(completed));
        }
    }

    private String formatWindow(Window completed) {
        long windowMs = Math.max(0L, completed.endMs - completed.startMs);
        double qps = windowMs > 0 ? completed.total * 1000.0 / windowMs : 0.0;
        double hitRate = completed.total > 0 ? completed.cacheHit * 100.0 / completed.total : 0.0;
        return "[FeatureStoreLookupStats] fv=" + featureViewName
                + " subtask=" + subtask
                + " windowMs=" + windowMs
                + " total=" + completed.total
                + String.format(Locale.ROOT, " qps=%.2f", qps)
                + " cacheHit=" + completed.cacheHit
                + String.format(Locale.ROOT, "(%.2f%%)", hitRate)
                + " inFlightHit=" + completed.inFlightHit
                + " cacheMiss=" + completed.cacheMiss
                + " evicting=" + completed.evicting
                + " found=" + completed.found
                + " notFound=" + completed.notFound
                + " err=" + completed.err
                + " nullKey=" + completed.nullKey
                + " inFlight(cur/max)=" + completed.currentInFlight + "/" + completed.maxInFlight
                + " invokeMs(avg/max)=" + completed.invoke.format()
                + " queueWaitMs(avg/p95/p99/max)=" + completed.queueWait.format()
                + " fetchMs(avg/p95/p99/max)=" + completed.fetch.format()
                + " convertMs(avg/p95/p99/max)=" + completed.convert.format()
                + " completeMs(avg/max)=" + completed.complete.format()
                + " e2eMs(avg/p95/p99/max)=" + completed.e2e.format()
                + " slowCnt=" + completed.slowCount
                + " slowSuppressed=" + completed.slowSuppressed
                + " errSuppressed=" + completed.errSuppressed;
    }

    private String formatDetail(RequestType type, Status status, LookupLoadMetrics load,
            long invokeNanos, long completeNanos, long e2eNanos,
            String joinId, long currentInFlight) {
        return "[FeatureStoreLookupSlow] fv=" + featureViewName
                + " subtask=" + subtask
                + " joinId=" + joinId
                + " type=" + type.text
                + " status=" + status.text
                + " e2eMs=" + millis(e2eNanos)
                + " queueWaitMs=" + displayMillis(load == null ? -1L : load.queueWaitNs)
                + " fetchMs=" + displayMillis(load == null ? -1L : load.fetchNs)
                + " convertMs=" + displayMillis(load == null ? -1L : load.convertNs)
                + " completeMs=" + millis(completeNanos)
                + " invokeMs=" + millis(invokeNanos)
                + " inFlight=" + currentInFlight;
    }

    private static String displayMillis(long nanos) {
        return nanos < 0 ? "NA" : String.valueOf(millis(nanos));
    }

    private static long monotonicMillis() {
        return TimeUnit.NANOSECONDS.toMillis(System.nanoTime());
    }

    private static long millis(long nanos) {
        return nanos < 0 ? 0L : TimeUnit.NANOSECONDS.toMillis(nanos);
    }

    private static double averageMillis(long totalNanos, long count) {
        return count == 0 ? 0.0 : totalNanos / (double) TimeUnit.MILLISECONDS.toNanos(1) / count;
    }

    private static long percentileRank(long count, int percentile) {
        return (count * percentile + 99) / 100;
    }

    private static final class Window {
        private final long startMs;
        private long endMs;
        private long currentInFlight;
        private long maxInFlight;
        private long total;
        private long cacheHit;
        private long inFlightHit;
        private long cacheMiss;
        private long evicting;
        private long found;
        private long notFound;
        private long err;
        private long nullKey;
        private long slowCount;
        private long slowSuppressed;
        private long errSuppressed;
        private long slowDetailCount;
        private long errorDetailCount;
        private final Duration invoke = new Duration(false);
        private final Duration queueWait = new Duration(true);
        private final Duration fetch = new Duration(true);
        private final Duration convert = new Duration(true);
        private final Duration complete = new Duration(false);
        private final Duration e2e = new Duration(true);

        private Window(long startMs, long currentInFlight) {
            this.startMs = startMs;
            this.endMs = startMs;
            this.currentInFlight = currentInFlight;
            this.maxInFlight = currentInFlight;
        }
    }

    private static final class Duration {
        private final boolean histogram;
        private final long[] buckets;
        private long count;
        private long totalNanos;
        private long maxNanos;

        private Duration(boolean histogram) {
            this.histogram = histogram;
            this.buckets = histogram ? new long[BUCKET_UPPER_BOUNDS_MS.length + 1] : null;
        }

        private void record(long durationNanos) {
            long nonNegative = Math.max(0L, durationNanos);
            count++;
            totalNanos += nonNegative;
            maxNanos = Math.max(maxNanos, nonNegative);
            if (histogram) {
                int bucket = 0;
                while (bucket < BUCKET_UPPER_BOUNDS_MS.length
                        && nonNegative > TimeUnit.MILLISECONDS.toNanos(BUCKET_UPPER_BOUNDS_MS[bucket])) {
                    bucket++;
                }
                buckets[bucket]++;
            }
        }

        private String format() {
            if (!histogram) {
                return String.format(Locale.ROOT, "%.2f/%d",
                        averageMillis(totalNanos, count), millis(maxNanos));
            }
            return String.format(Locale.ROOT, "%.2f/%s/%s/%d",
                    averageMillis(totalNanos, count), percentile(95), percentile(99), millis(maxNanos));
        }

        private String percentile(int percentile) {
            if (count == 0) {
                return "0";
            }
            long rank = percentileRank(count, percentile);
            long samples = 0;
            for (int i = 0; i < buckets.length; i++) {
                samples += buckets[i];
                if (samples >= rank) {
                    return i == BUCKET_UPPER_BOUNDS_MS.length
                            ? ">" + BUCKET_UPPER_BOUNDS_MS[BUCKET_UPPER_BOUNDS_MS.length - 1]
                            : String.valueOf(BUCKET_UPPER_BOUNDS_MS[i]);
                }
            }
            return ">" + BUCKET_UPPER_BOUNDS_MS[BUCKET_UPPER_BOUNDS_MS.length - 1];
        }
    }
}

final class LookupLoadMetrics {
    final long submitNs;
    long queueWaitNs = -1L;
    long fetchNs = -1L;
    long convertNs = -1L;

    LookupLoadMetrics(long submitNs) {
        this.submitNs = submitNs;
    }
}
