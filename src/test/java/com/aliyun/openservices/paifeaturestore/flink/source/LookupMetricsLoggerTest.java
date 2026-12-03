package com.aliyun.openservices.paifeaturestore.flink.source;

import org.junit.Test;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;

public class LookupMetricsLoggerTest {

    @Test
    public void testWindowSummaryAndPercentiles() {
        TestFixture fixture = new TestFixture();
        fixture.complete(LookupMetricsLogger.RequestType.CACHE_HIT,
                LookupMetricsLogger.Status.FOUND, null, 1, null);
        fixture.complete(LookupMetricsLogger.RequestType.IN_FLIGHT_HIT,
                LookupMetricsLogger.Status.NOT_FOUND, null, 2, null);
        fixture.complete(LookupMetricsLogger.RequestType.CACHE_MISS,
                LookupMetricsLogger.Status.FOUND, load(1, 6, 11), 3, null);
        fixture.complete(LookupMetricsLogger.RequestType.CACHE_MISS,
                LookupMetricsLogger.Status.FOUND, load(2, 21, 101), 4, null);
        fixture.complete(LookupMetricsLogger.RequestType.CACHE_MISS,
                LookupMetricsLogger.Status.ERROR, load(3, 30, -1), 5, new IllegalStateException("fetch failed"));
        fixture.complete(LookupMetricsLogger.RequestType.EVICTING,
                LookupMetricsLogger.Status.NOT_FOUND, null, 1, null);
        fixture.logger.recordNullKey();

        fixture.now.set(60_000L);
        fixture.logger.flush();
        assertEquals(1, fixture.sink.infos.size());
        String summary = fixture.sink.infos.get(0);
        assertEquals(7, field(summary, "total"));
        assertEquals(1, field(summary, "cacheHit"));
        assertEquals(1, field(summary, "inFlightHit"));
        assertEquals(3, field(summary, "cacheMiss"));
        assertEquals(1, field(summary, "evicting"));
        assertEquals(3, field(summary, "found"));
        assertEquals(2, field(summary, "notFound"));
        assertEquals(1, field(summary, "err"));
        assertEquals(1, field(summary, "nullKey"));
        assertTrue(summary, summary.contains("inFlight(cur/max)=0/1"));
        assertEquals(60_000L, field(summary, "windowMs"));
        assertTrue(summary, summary.contains("qps=0.12"));
        assertTrue(summary, summary.contains("queueWaitMs(avg/p95/p99/max)=2.00/5/5/3"));
        assertTrue(summary, summary.contains("fetchMs(avg/p95/p99/max)=19.00/50/50/30"));
        assertTrue(summary, summary.contains("convertMs(avg/p95/p99/max)=56.00/150/150/101"));
        assertTrue(summary, summary.contains("invokeMs(avg/max)=0.25/0"));
        assertTrue(summary, summary.contains("completeMs(avg/max)=0.50/0"));
        assertTrue(summary, summary.contains("cacheHit=1(14.29%)"));
    }

    @Test
    public void testNearestRankAndInfinityBucket() {
        TestFixture fixture = new TestFixture();
        for (int i = 0; i < 94; i++) {
            fixture.complete(LookupMetricsLogger.RequestType.CACHE_HIT,
                    LookupMetricsLogger.Status.FOUND, null, 1, null);
        }
        for (int i = 0; i < 5; i++) {
            fixture.complete(LookupMetricsLogger.RequestType.CACHE_HIT,
                    LookupMetricsLogger.Status.FOUND, null, 50, null);
        }
        fixture.complete(LookupMetricsLogger.RequestType.CACHE_HIT,
                LookupMetricsLogger.Status.FOUND, null, 6001, null);
        fixture.logger.flush();
        assertTrue(fixture.sink.infos.get(0), fixture.sink.infos.get(0)
                .contains("e2eMs(avg/p95/p99/max)=63.45/50/50/6001"));

        fixture.complete(LookupMetricsLogger.RequestType.CACHE_HIT,
                LookupMetricsLogger.Status.FOUND, null, 6001, null);
        fixture.logger.flush();
        assertEquals(2, fixture.sink.infos.size());
        assertTrue(fixture.sink.infos.get(1), fixture.sink.infos.get(1)
                .contains("e2eMs(avg/p95/p99/max)=6001.00/>5000/>5000/6001"));
    }

    @Test
    public void testFractionalMillisUsesNanosecondBucketBoundary() {
        TestFixture fixture = new TestFixture();
        fixture.logger.beginRequest();
        fixture.logger.completeRequest(LookupMetricsLogger.RequestType.CACHE_HIT,
                LookupMetricsLogger.Status.FOUND, null, 0, 0, 1_900_000L, "42", null);
        fixture.logger.flush();
        assertTrue(fixture.sink.infos.get(0), fixture.sink.infos.get(0)
                .contains("e2eMs(avg/p95/p99/max)=1.90/2/2/1"));
    }

    @Test
    public void testErrorAndSlowLogsHaveIndependentBudgetsAndReset() {
        TestFixture fixture = new TestFixture();
        for (int i = 0; i < 6; i++) {
            fixture.complete(LookupMetricsLogger.RequestType.CACHE_HIT,
                    LookupMetricsLogger.Status.FOUND, null, 200, null);
        }
        IllegalStateException error = new IllegalStateException("fast error");
        for (int i = 0; i < 6; i++) {
            fixture.complete(LookupMetricsLogger.RequestType.CACHE_MISS,
                    LookupMetricsLogger.Status.ERROR, null, 1, error);
        }

        assertEquals(5, fixture.sink.warnings.size());
        assertEquals(5, fixture.sink.errors.size());
        assertSame(error, fixture.sink.errors.get(0).throwable);
        assertTrue(fixture.sink.errors.get(0).message.contains("status=error"));
        assertTrue(fixture.sink.errors.get(0).message.contains("type=cacheMiss"));
        assertTrue(fixture.sink.errors.get(0).message.contains("joinId=42"));
        assertTrue(fixture.sink.errors.get(0).message.contains("queueWaitMs=NA"));

        fixture.now.set(60_000L);
        fixture.complete(LookupMetricsLogger.RequestType.CACHE_MISS,
                LookupMetricsLogger.Status.ERROR, null, 1, error);
        assertEquals(1, fixture.sink.infos.size());
        String summary = fixture.sink.infos.get(0);
        assertEquals(6, field(summary, "slowCnt"));
        assertEquals(1, field(summary, "slowSuppressed"));
        assertEquals(1, field(summary, "errSuppressed"));
        assertEquals(6, fixture.sink.errors.size());
    }

    @Test
    public void testConcurrentInFlightAndWindowRotation() throws Exception {
        final int threadCount = 8;
        final int iterations = 1000;
        final TestFixture fixture = new TestFixture();
        final CountDownLatch ready = new CountDownLatch(threadCount);
        final CountDownLatch start = new CountDownLatch(1);
        List<Thread> threads = new ArrayList<>();
        for (int i = 0; i < threadCount; i++) {
            Thread thread = new Thread(() -> {
                ready.countDown();
                try {
                    start.await();
                    for (int j = 0; j < iterations; j++) {
                        fixture.complete(LookupMetricsLogger.RequestType.CACHE_MISS,
                                LookupMetricsLogger.Status.FOUND, null, 1, null);
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new AssertionError(e);
                }
            });
            threads.add(thread);
            thread.start();
        }
        ready.await(5, TimeUnit.SECONDS);
        fixture.now.set(60_000L);
        start.countDown();
        for (Thread thread : threads) {
            thread.join(10_000L);
            assertTrue("Worker did not terminate", !thread.isAlive());
        }
        fixture.logger.flush();

        long total = 0;
        for (String info : fixture.sink.infos) {
            total += field(info, "total");
            assertTrue(info, maxInFlight(info) >= 1);
        }
        assertEquals(threadCount * iterations, total);
        String lastSummary = fixture.sink.infos.get(fixture.sink.infos.size() - 1);
        assertTrue(lastSummary, lastSummary.contains("inFlight(cur/max)=0/"));
    }

    @Test
    public void testMaxInFlightSurvivesWindowRotationAndStalledWindowIsVisible() {
        TestFixture fixture = new TestFixture();
        fixture.logger.beginRequest();
        fixture.now.set(60_000L);
        fixture.logger.beginRequest();
        fixture.logger.completeRequest(LookupMetricsLogger.RequestType.CACHE_MISS,
                LookupMetricsLogger.Status.FOUND, null, 0, 0, 1_000_000L, "42", null);
        fixture.logger.completeRequest(LookupMetricsLogger.RequestType.IN_FLIGHT_HIT,
                LookupMetricsLogger.Status.FOUND, null, 0, 0, 1_000_000L, "42", null);
        fixture.logger.flush();
        assertEquals(2, fixture.sink.infos.size());
        assertTrue(fixture.sink.infos.get(0).contains("total=0"));
        assertTrue(fixture.sink.infos.get(0).contains("inFlight(cur/max)=1/1"));
        assertTrue(fixture.sink.infos.get(1).contains("total=2"));
        assertTrue(fixture.sink.infos.get(1).contains("inFlight(cur/max)=0/2"));
    }

    @Test
    public void testCrossWindowCompletionKeepsInFlightMaximum() {
        TestFixture fixture = new TestFixture();
        fixture.logger.beginRequest();
        fixture.now.set(60_000L);
        fixture.logger.completeRequest(LookupMetricsLogger.RequestType.CACHE_MISS,
                LookupMetricsLogger.Status.FOUND, null, 0, 0, 1_000_000L, "42", null);
        fixture.logger.flush();

        assertEquals(2, fixture.sink.infos.size());
        String previousWindow = fixture.sink.infos.get(0);
        String currentWindow = fixture.sink.infos.get(1);
        assertTrue(previousWindow, previousWindow.contains("inFlight(cur/max)=1/1"));
        assertTrue(currentWindow, currentWindow.contains(" total=1 "));
        assertTrue(currentWindow, currentWindow.contains("inFlight(cur/max)=0/1"));
    }

    @Test
    public void testShutdownWithLateCompletionWritesBothWindows() {
        TestFixture fixture = new TestFixture();
        fixture.logger.beginRequest();
        fixture.logger.shutdown();
        assertEquals(1, fixture.sink.infos.size());
        assertTrue(fixture.sink.infos.get(0).contains("inFlight(cur/max)=1/1"));

        fixture.logger.completeRequest(LookupMetricsLogger.RequestType.CACHE_MISS,
                LookupMetricsLogger.Status.FOUND, null, 0, 0, 1_000_000L, "42", null);
        fixture.logger.shutdown();
        assertEquals(2, fixture.sink.infos.size());
        assertTrue(fixture.sink.infos.get(1).contains(" total=1 "));
        assertTrue(fixture.sink.infos.get(1).contains("inFlight(cur/max)=0/1"));
    }

    @Test
    public void testFlushEmptyIsSilentAndIdempotent() {
        TestFixture fixture = new TestFixture();
        fixture.logger.flush();
        fixture.logger.shutdown();
        assertEquals(0, fixture.sink.infos.size());
        fixture.complete(LookupMetricsLogger.RequestType.CACHE_HIT,
                LookupMetricsLogger.Status.FOUND, null, 1, null);
        fixture.logger.flush();
        fixture.logger.flush();
        assertEquals(1, fixture.sink.infos.size());
    }

    private static LookupLoadMetrics load(long queueMs, long fetchMs, long convertMs) {
        LookupLoadMetrics load = new LookupLoadMetrics(0L);
        load.queueWaitNs = nanos(queueMs);
        load.fetchNs = nanos(fetchMs);
        if (convertMs >= 0) {
            load.convertNs = nanos(convertMs);
        }
        return load;
    }

    private static long nanos(long millis) {
        return TimeUnit.MILLISECONDS.toNanos(millis);
    }

    private static long field(String message, String name) {
        String prefix = " " + name + "=";
        int start = message.indexOf(prefix);
        assertTrue("Missing field " + name + " in " + message, start >= 0);
        start += prefix.length();
        int end = message.indexOf(' ', start);
        if (end < 0) {
            end = message.length();
        }
        String value = message.substring(start, end);
        int delimiter = value.indexOf('(');
        if (delimiter >= 0) {
            value = value.substring(0, delimiter);
        }
        return Long.parseLong(value);
    }

    private static int maxInFlight(String message) {
        String inFlight = "inFlight(cur/max)=";
        int start = message.indexOf(inFlight) + inFlight.length();
        int end = message.indexOf(' ', start);
        return Integer.parseInt(message.substring(start, end).split("/")[1]);
    }

    private static final class TestFixture {
        private final AtomicLong now = new AtomicLong();
        private final RecordingLogSink sink = new RecordingLogSink();
        private final LookupMetricsLogger logger = new LookupMetricsLogger(
                "test_fv", 3, 60_000L, 200L, 5, now::get, sink);

        private void complete(LookupMetricsLogger.RequestType type,
                LookupMetricsLogger.Status status, LookupLoadMetrics load,
                long e2eMs, Throwable throwable) {
            logger.beginRequest();
            logger.completeRequest(type, status, load, nanos(1) / 4, nanos(1) / 2,
                    nanos(e2eMs), "42", throwable);
        }
    }

    private static final class RecordingLogSink implements LookupMetricsLogger.LogSink {
        private final List<String> infos = Collections.synchronizedList(new ArrayList<>());
        private final List<String> warnings = Collections.synchronizedList(new ArrayList<>());
        private final List<ErrorLog> errors = Collections.synchronizedList(new ArrayList<>());

        @Override
        public void info(String message) {
            infos.add(message);
        }

        @Override
        public void warn(String message) {
            warnings.add(message);
        }

        @Override
        public void error(String message, Throwable throwable) {
            errors.add(new ErrorLog(message, throwable));
        }
    }

    private static final class ErrorLog {
        private final String message;
        private final Throwable throwable;

        private ErrorLog(String message, Throwable throwable) {
            this.message = message;
            this.throwable = throwable;
        }
    }
}
