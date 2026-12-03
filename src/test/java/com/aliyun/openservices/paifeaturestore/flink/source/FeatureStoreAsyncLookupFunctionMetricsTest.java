package com.aliyun.openservices.paifeaturestore.flink.source;

import com.aliyun.openservices.paifeaturestore.constants.FSType;
import com.aliyun.openservices.paifeaturestore.domain.FeatureResult;
import com.github.benmanes.caffeine.cache.AsyncCache;
import org.apache.flink.streaming.api.functions.async.ResultFuture;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.api.TableSchema;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.junit.Test;

import java.lang.reflect.Proxy;
import java.sql.Timestamp;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.LockSupport;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

public class FeatureStoreAsyncLookupFunctionMetricsTest {

    @Test
    public void testCacheMissThenCacheHit() throws Exception {
        TestFixture fixture = new TestFixture();
        Collection<RowData> first = fixture.lookup("42");
        Collection<RowData> second = fixture.lookup("42");
        RowData firstRow = first.iterator().next();

        assertEquals(1, first.size());
        assertEquals("42", firstRow.getString(0).toString());
        assertEquals(7, firstRow.getInt(1));
        assertSame(firstRow, second.iterator().next());
        assertEquals(1, fixture.function.loads.get());

        fixture.function.close();
        String summary = fixture.sink.singleSummary();
        assertTrue(summary, summary.contains(" total=2 "));
        assertTrue(summary, summary.contains(" cacheMiss=1 "));
        assertTrue(summary, summary.contains(" cacheHit=1(50.00%)"));
        assertTrue(summary, summary.contains(" found=2 "));
        assertTrue(summary, summary.contains(" inFlight(cur/max)=0/1 "));
    }

    @Test
    public void testInFlightRequestsShareOneLoad() throws Exception {
        TestFixture fixture = new TestFixture();
        fixture.function.loaderEntered = new CountDownLatch(1);
        fixture.function.allowLoad = new CountDownLatch(1);
        ResultFutureRecorder first = new ResultFutureRecorder();
        ResultFutureRecorder second = new ResultFutureRecorder();

        fixture.function.asyncInvoke(input("42"), first);
        assertTrue("Loader did not start", fixture.function.loaderEntered.await(5, TimeUnit.SECONDS));
        fixture.function.asyncInvoke(input("42"), second);
        assertEquals(1, fixture.function.loads.get());
        assertTrue(!first.result.isDone());
        assertTrue(!second.result.isDone());

        fixture.function.allowLoad.countDown();
        assertSame(first.result.get(5, TimeUnit.SECONDS).iterator().next(),
                second.result.get(5, TimeUnit.SECONDS).iterator().next());
        assertEquals(1, fixture.function.loads.get());
        assertTrue("Metric callbacks did not complete", fixture.logger.awaitCompletions(2, 5));

        fixture.function.close();
        String summary = fixture.sink.singleSummary();
        assertTrue(summary, summary.contains(" cacheMiss=1 "));
        assertTrue(summary, summary.contains(" inFlightHit=1 "));
        assertTrue(summary, summary.contains(" found=2 "));
        assertTrue(summary, summary.contains(" inFlight(cur/max)=0/2 "));
    }

    @Test
    public void testNotFoundAndFailureReturnEmpty() throws Exception {
        TestFixture fixture = new TestFixture();
        assertTrue(fixture.lookup("missing").isEmpty());
        assertTrue(fixture.lookup("error").isEmpty());
        assertEquals(2, fixture.function.loads.get());
        assertEquals(1, fixture.sink.errors.size());
        assertTrue(fixture.sink.errors.get(0).message.contains("type=cacheMiss"));

        // Caffeine's eviction callback can run after a caller observes the future.
        fixture.awaitEvicted("missing");
        fixture.awaitEvicted("error");
        assertTrue(fixture.lookup("missing").isEmpty());
        assertTrue(fixture.lookup("error").isEmpty());
        assertEquals(4, fixture.function.loads.get());
        assertEquals(2, fixture.sink.errors.size());

        fixture.function.close();
        String summary = fixture.sink.singleSummary();
        assertTrue(summary, summary.contains(" notFound=2 "));
        assertTrue(summary, summary.contains(" err=2 "));
        assertTrue(summary, summary.contains(" cacheMiss=4 "));
        assertTrue(summary, summary.contains(" inFlight(cur/max)=0/1 "));
    }

    @Test
    public void testNullRowAndNullJoinKeySkipCacheAndInFlight() throws Exception {
        TestFixture fixture = new TestFixture();
        assertTrue(fixture.lookup(null).isEmpty());
        ResultFutureRecorder nullKey = new ResultFutureRecorder();
        fixture.function.asyncInvoke(new GenericRowData(1), nullKey);
        assertTrue(nullKey.result.get(5, TimeUnit.SECONDS).isEmpty());
        assertEquals(0, fixture.function.loads.get());

        fixture.function.close();
        String summary = fixture.sink.singleSummary();
        assertTrue(summary, summary.contains(" total=2 "));
        assertTrue(summary, summary.contains(" nullKey=2 "));
        assertTrue(summary, summary.contains(" inFlight(cur/max)=0/0 "));
    }

    @Test
    public void testCloseFlushesOnlyNonEmptyWindow() throws Exception {
        TestFixture fixture = new TestFixture();
        fixture.lookup("42");
        assertEquals(0, fixture.sink.infos.size());
        fixture.function.close();
        assertEquals(1, fixture.sink.infos.size());
        fixture.function.close();
        fixture.function.flushMetricsForTest();
        assertEquals(1, fixture.sink.infos.size());
    }

    @Test
    public void testSynchronousSubmissionFailureDecrementsInFlight() throws Exception {
        TestFixture fixture = new TestFixture();
        IllegalStateException failure = new IllegalStateException("synchronous cache failure");
        fixture.function.cache = failingCache(failure);
        try {
            fixture.function.asyncInvoke(input("42"), new ResultFutureRecorder());
            fail("The original cache failure must be propagated to Flink");
        } catch (IllegalStateException e) {
            assertSame(failure, e);
        }

        fixture.function.close();
        String summary = fixture.sink.singleSummary();
        assertTrue(summary, summary.contains(" total=1 "));
        assertTrue(summary, summary.contains(" err=1 "));
        assertTrue(summary, summary.contains(" cacheMiss=0 "));
        assertTrue(summary, summary.contains(" inFlight(cur/max)=0/1 "));
        assertEquals(1, fixture.sink.errors.size());
        assertSame(failure, fixture.sink.errors.get(0).throwable);
        assertTrue(fixture.sink.errors.get(0).message.contains("type=unknown"));
    }

    @Test
    public void testCompleteCallbackFailureRecordsErrorAndDecrementsInFlight() throws Exception {
        TestFixture fixture = new TestFixture();
        fixture.function.asyncInvoke(input("42"), new ResultFuture<RowData>() {
            @Override
            public void complete(Collection<RowData> rows) {
                throw new IllegalStateException("callback delivery failed");
            }

            @Override
            public void completeExceptionally(Throwable throwable) {
                fail("The lookup itself should complete normally");
            }
        });
        assertTrue("Metric callback did not complete", fixture.logger.awaitCompletions(1, 5));
        fixture.function.close();
        String summary = fixture.sink.singleSummary();
        assertTrue(summary, summary.contains("inFlight(cur/max)=0/1"));
        assertTrue(summary, summary.contains(" err=1 "));
        assertTrue(summary, summary.contains(" found=0 "));
        assertEquals(1, fixture.sink.errors.size());
        assertEquals("callback delivery failed", fixture.sink.errors.get(0).throwable.getMessage());
    }

    @Test
    public void testLookupUsesBoundedDaemonThreadPoolAndShutsDownOnClose() throws Exception {
        TestFixture fixture = new TestFixture(2);
        fixture.function.loaderEntered = new CountDownLatch(2);
        fixture.function.allowLoad = new CountDownLatch(1);

        List<ResultFutureRecorder> recorders = new ArrayList<>();
        for (int i = 0; i < 6; i++) {
            ResultFutureRecorder recorder = new ResultFutureRecorder();
            recorders.add(recorder);
            fixture.function.asyncInvoke(input("k" + i), recorder);
        }

        assertTrue("Pool threads did not start", fixture.function.loaderEntered.await(5, TimeUnit.SECONDS));
        // Brief pause to confirm queued tasks do not spawn extra threads beyond pool size.
        LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(50));
        assertEquals(2, fixture.function.activeLoads.get());
        assertEquals(2, fixture.function.maxActiveLoads.get());

        fixture.function.allowLoad.countDown();
        for (ResultFutureRecorder recorder : recorders) {
            assertEquals(1, recorder.result.get(5, TimeUnit.SECONDS).size());
        }
        assertTrue("Metric callbacks did not complete", fixture.logger.awaitCompletions(6, 5));

        assertEquals(2, fixture.function.maxActiveLoads.get());
        assertTrue("Expected daemon worker threads", fixture.function.allDaemonThreads.get());
        assertTrue("Expected at most 2 pooled threads, got: " + fixture.function.threadNames,
                fixture.function.threadNames.size() <= 2);
        for (String name : fixture.function.threadNames) {
            assertTrue("Unexpected thread name: " + name,
                    name.startsWith("featurestore-lookup-test_fv-subtask--1-"));
        }

        fixture.function.close();
        assertTrue("Lookup executor should shut down on close", fixture.function.lookupExecutor.isShutdown());
    }

    @Test
    public void testCloseWithFullPoolAndQueuedTasksDrainsGracefully() throws Exception {
        TestFixture fixture = new TestFixture(2);
        fixture.function.loaderEntered = new CountDownLatch(2);
        fixture.function.allowLoad = new CountDownLatch(1);

        List<ResultFutureRecorder> recorders = new ArrayList<>();
        for (int i = 0; i < 5; i++) {
            ResultFutureRecorder recorder = new ResultFutureRecorder();
            recorders.add(recorder);
            fixture.function.asyncInvoke(input("q" + i), recorder);
        }

        assertTrue("Pool threads did not fill", fixture.function.loaderEntered.await(5, TimeUnit.SECONDS));
        assertEquals(2, fixture.function.activeLoads.get());

        // Close while both pool threads are busy and 3 tasks are still queued.
        fixture.function.close();
        assertTrue("Lookup executor should be shut down", fixture.function.lookupExecutor.isShutdown());
        assertEquals(1, fixture.sink.infos.size());
        assertTrue(fixture.sink.infos.get(0), fixture.sink.infos.get(0).contains("inFlight(cur/max)=5/5"));

        // Release in-flight loads; queued tasks must still complete cleanly and drain inFlight to 0.
        fixture.function.allowLoad.countDown();
        for (ResultFutureRecorder recorder : recorders) {
            assertEquals(1, recorder.result.get(5, TimeUnit.SECONDS).size());
        }
        assertTrue("All in-flight and queued callbacks must complete", fixture.logger.awaitCompletions(5, 5));
        assertTrue("Lookup executor should terminate after draining queued tasks",
                fixture.function.lookupExecutor.awaitTermination(5, TimeUnit.SECONDS));

        assertEquals(2, fixture.sink.infos.size());
        String finalSummary = fixture.sink.infos.get(1);
        assertTrue(finalSummary, finalSummary.contains(" total=5 "));
        assertTrue(finalSummary, finalSummary.contains(" found=5 "));
        assertTrue(finalSummary, finalSummary.contains(" inFlight(cur/max)=0/5 "));
    }

    @Test
    public void testNonPositiveLookupThreadPoolSizeRejected() {
        for (int invalid : new int[]{0, -1}) {
            try {
                new TestLookupFunction(null, invalid);
                fail("Expected IllegalArgumentException for lookupThreadPoolSize=" + invalid);
            } catch (IllegalArgumentException expected) {
                assertTrue(expected.getMessage().contains("lookupThreadPoolSize"));
            }
        }
    }

    @SuppressWarnings("unchecked")
    private static AsyncCache<String, RowData> failingCache(IllegalStateException failure) {
        return (AsyncCache<String, RowData>) Proxy.newProxyInstance(
                FeatureStoreAsyncLookupFunctionMetricsTest.class.getClassLoader(),
                new Class<?>[]{AsyncCache.class}, (proxy, method, args) -> {
                    if (method.getName().equals("get") && args.length == 2) {
                        throw failure;
                    }
                    throw new UnsupportedOperationException(method.getName());
                });
    }

    private static GenericRowData input(String key) {
        return GenericRowData.of(StringData.fromString(key));
    }

    private static final class TestFixture {
        private final AtomicLong now = new AtomicLong();
        private final RecordingLogSink sink = new RecordingLogSink();
        private final RecordingMetricsLogger logger = new RecordingMetricsLogger(now, sink);
        private final TestLookupFunction function;

        private TestFixture() throws Exception {
            this(FeatureStoreAsyncLookupFunction.DEFAULT_LOOKUP_THREAD_POOL_SIZE);
        }

        private TestFixture(int lookupThreadPoolSize) throws Exception {
            this.function = new TestLookupFunction(logger, lookupThreadPoolSize);
            function.open(new org.apache.flink.configuration.Configuration());
        }

        private Collection<RowData> lookup(String key) throws Exception {
            int expected = logger.completionCount() + 1;
            ResultFutureRecorder recorder = new ResultFutureRecorder();
            function.asyncInvoke(key == null ? null : input(key), recorder);
            Collection<RowData> rows = recorder.result.get(5, TimeUnit.SECONDS);
            if (key != null) {
                assertTrue("Metric callback did not complete", logger.awaitCompletions(expected, 5));
            }
            return rows;
        }

        private void awaitEvicted(String key) {
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            while (function.cache.getIfPresent(key) != null && System.nanoTime() < deadline) {
                LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(1));
            }
            assertTrue("Cache entry was not evicted for " + key, function.cache.getIfPresent(key) == null);
        }
    }

    private static final class TestLookupFunction extends FeatureStoreAsyncLookupFunction {
        private final LookupMetricsLogger logger;
        private final AtomicInteger loads = new AtomicInteger();
        private final AtomicInteger activeLoads = new AtomicInteger();
        private final AtomicInteger maxActiveLoads = new AtomicInteger();
        private final AtomicBoolean allDaemonThreads = new AtomicBoolean(true);
        private final Set<String> threadNames = Collections.synchronizedSet(new HashSet<>());
        private volatile CountDownLatch loaderEntered;
        private volatile CountDownLatch allowLoad;

        private TestLookupFunction(LookupMetricsLogger logger, int lookupThreadPoolSize) {
            super("cn-hangzhou", "ak", "sk", "test_project", "test_fv",
                    "user", "pass", null, false, false, 1000L, 60L, lookupThreadPoolSize,
                    TableSchema.builder()
                            .field("user_id", DataTypes.STRING().notNull())
                            .field("score", DataTypes.INT())
                            .primaryKey("user_id")
                            .build());
            this.logger = logger;
        }

        @Override
        void initializeFeatureView() {
            // No network in unit tests.
        }

        @Override
        FeatureResult getOnlineFeatures(String joinId) throws Exception {
            Thread current = Thread.currentThread();
            threadNames.add(current.getName());
            if (!current.isDaemon()) {
                allDaemonThreads.set(false);
            }
            int active = activeLoads.incrementAndGet();
            maxActiveLoads.accumulateAndGet(active, Math::max);
            try {
                loads.incrementAndGet();
                if (loaderEntered != null) {
                    loaderEntered.countDown();
                }
                if (allowLoad != null && !allowLoad.await(5, TimeUnit.SECONDS)) {
                    throw new IllegalStateException("Timed out waiting to finish test load");
                }
                if (joinId.equals("error")) {
                    throw new IllegalStateException("FeatureStore unavailable");
                }
                Map<String, Object> row = new HashMap<>();
                if (!joinId.equals("missing")) {
                    row.put("user_id", joinId);
                    row.put("score", 7);
                }
                return new TestFeatureResult(row);
            } finally {
                activeLoads.decrementAndGet();
            }
        }

        @Override
        String getEntityJoinId() {
            return "user_id";
        }

        @Override
        LookupMetricsLogger createMetricsLogger(int subtask) {
            return logger;
        }

        private void flushMetricsForTest() {
            logger.flush();
        }
    }

    private static final class ResultFutureRecorder implements ResultFuture<RowData> {
        private final CompletableFuture<Collection<RowData>> result = new CompletableFuture<>();

        @Override
        public void complete(Collection<RowData> rows) {
            result.complete(rows);
        }

        @Override
        public void completeExceptionally(Throwable throwable) {
            result.completeExceptionally(throwable);
        }
    }

    private static final class RecordingMetricsLogger extends LookupMetricsLogger {
        private final Object completionMonitor = new Object();
        private int completions;

        private RecordingMetricsLogger(AtomicLong now, RecordingLogSink sink) {
            super("test_fv", -1, 60_000L, 200L, 5, now::get, sink);
        }

        @Override
        void completeRequest(RequestType type, Status status, LookupLoadMetrics load,
                long invokeNanos, long completeNanos, long e2eNanos,
                String joinId, Throwable throwable) {
            super.completeRequest(type, status, load, invokeNanos, completeNanos,
                    e2eNanos, joinId, throwable);
            synchronized (completionMonitor) {
                completions++;
                completionMonitor.notifyAll();
            }
        }

        private int completionCount() {
            synchronized (completionMonitor) {
                return completions;
            }
        }

        private boolean awaitCompletions(int expected, long timeoutSeconds) throws InterruptedException {
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(timeoutSeconds);
            synchronized (completionMonitor) {
                while (completions < expected) {
                    long remaining = deadline - System.nanoTime();
                    if (remaining <= 0) {
                        return false;
                    }
                    TimeUnit.NANOSECONDS.timedWait(completionMonitor, remaining);
                }
                return true;
            }
        }
    }

    private static final class RecordingLogSink implements LookupMetricsLogger.LogSink {
        private final List<String> infos = Collections.synchronizedList(new ArrayList<>());
        private final List<ErrorLog> errors = Collections.synchronizedList(new ArrayList<>());

        @Override
        public void info(String message) {
            infos.add(message);
        }

        @Override
        public void warn(String message) {
        }

        @Override
        public void error(String message, Throwable throwable) {
            errors.add(new ErrorLog(message, throwable));
        }

        private String singleSummary() {
            assertEquals(1, infos.size());
            return infos.get(0);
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

    private static final class TestFeatureResult implements FeatureResult {
        private final List<Map<String, Object>> rows;

        private TestFeatureResult(Map<String, Object> row) {
            this.rows = row.isEmpty() ? Collections.emptyList() : Collections.singletonList(row);
        }

        @Override
        public FSType getType(String featureName) {
            return FSType.FS_STRING;
        }

        @Override
        public boolean isNull(String featureName) {
            return rows.get(0).get(featureName) == null;
        }

        @Override
        public Object getObject(String featureName) {
            return rows.get(0).get(featureName);
        }

        @Override
        public String getString(String featureName) {
            return (String) rows.get(0).get(featureName);
        }

        @Override
        public int getInt(String featureName) {
            return (Integer) rows.get(0).get(featureName);
        }

        @Override
        public float getFloat(String featureName) {
            return (Float) rows.get(0).get(featureName);
        }

        @Override
        public double getDouble(String featureName) {
            return (Double) rows.get(0).get(featureName);
        }

        @Override
        public long getLong(String featureName) {
            return (Long) rows.get(0).get(featureName);
        }

        @Override
        public boolean getBoolean(String featureName) {
            return (Boolean) rows.get(0).get(featureName);
        }

        @Override
        public Timestamp getTimestamp(String featureName) {
            return (Timestamp) rows.get(0).get(featureName);
        }

        @Override
        public boolean next() {
            return true;
        }

        @Override
        public List<Map<String, Object>> getFeatureData() {
            return rows;
        }

        @Override
        public String[] getFeatureFields() {
            return rows.isEmpty() ? new String[0] : rows.get(0).keySet().toArray(new String[0]);
        }

        @Override
        public Map<String, FSType> getFeatureFieldTypeMap() {
            return Collections.emptyMap();
        }
    }
}
