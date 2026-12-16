package com.aliyun.openservices.paifeaturestore.api;

import com.aliyun.tea.TeaException;
import com.aliyun.tea.TeaRetryableException;
import com.aliyun.tea.TeaUnretryableException;
import com.aliyun.teautil.models.TeaUtilException;
import org.junit.Test;

import java.io.IOException;
import java.net.ConnectException;
import java.net.SocketTimeoutException;
import java.net.UnknownHostException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.LongUnaryOperator;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

public class OpenApiRetryExecutorTest {

    private static class RecordingSleeper implements OpenApiRetryExecutor.Sleeper {
        final List<Long> delays = new ArrayList<Long>();
        private final boolean interrupt;

        RecordingSleeper() {
            this(false);
        }

        RecordingSleeper(boolean interrupt) {
            this.interrupt = interrupt;
        }

        @Override
        public void sleep(long millis) throws InterruptedException {
            delays.add(millis);
            if (interrupt) {
                throw new InterruptedException("simulated interrupt");
            }
        }
    }

    private static OpenApiRetryExecutor executor(int maxRetries, RecordingSleeper sleeper, long randomValue) {
        return new OpenApiRetryExecutor(maxRetries, 500L, 10_000L, sleeper, new LongUnaryOperator() {
            @Override
            public long applyAsLong(long bound) {
                return Math.min(randomValue, bound - 1);
            }
        });
    }

    private static OpenApiRetryExecutor defaultRetryExecutor(RecordingSleeper sleeper) {
        LongUnaryOperator zeroRandom = new LongUnaryOperator() {
            @Override
            public long applyAsLong(long bound) {
                return 0L;
            }
        };
        return new OpenApiRetryExecutor(OpenApiRetryExecutor.DEFAULT_MAX_RETRIES,
                OpenApiRetryExecutor.DEFAULT_INITIAL_BACKOFF_MS,
                OpenApiRetryExecutor.DEFAULT_MAX_BACKOFF_MS,
                sleeper, zeroRandom);
    }

    private static TeaException teaException(Integer statusCode, String code) {
        TeaException exception = new TeaException();
        exception.setStatusCode(statusCode);
        exception.setCode(code);
        exception.setMessage("simulated tea error");
        return exception;
    }

    private static TeaException teaExceptionWithDataStatus(Integer statusCode, String code) {
        TeaException exception = new TeaException();
        exception.setCode(code);
        Map<String, Object> data = new HashMap<String, Object>();
        data.put("statusCode", statusCode);
        data.put("RequestId", "req-123");
        exception.setData(data);
        return exception;
    }

    @Test
    public void firstSuccessDoesNotRetryOrSleep() throws Exception {
        RecordingSleeper sleeper = new RecordingSleeper();
        AtomicInteger attempts = new AtomicInteger();
        OpenApiRetryExecutor executor = executor(3, sleeper, 0L);

        String result = executor.execute("listInstances",
                () -> {
                    attempts.incrementAndGet();
                    return "ok";
                });

        assertEquals("ok", result);
        assertEquals(1, attempts.get());
        assertTrue(sleeper.delays.isEmpty());
    }

    @Test
    public void retriesTransientTeaStatusCodesThenSucceeds() throws Exception {
        int[] statuses = new int[]{429, 408, 500, 502, 503, 504};
        for (final int status : statuses) {
            RecordingSleeper sleeper = new RecordingSleeper();
            AtomicInteger attempts = new AtomicInteger();
            OpenApiRetryExecutor executor = executor(1, sleeper, 0L);
            final TeaException error = teaException(status, null);

            String result = executor.execute("listInstances",
                    () -> {
                        if (attempts.incrementAndGet() == 1) {
                            throw error;
                        }
                        return "ok";
                    });

            assertEquals("status " + status, "ok", result);
            assertEquals("status " + status, 2, attempts.get());
            assertEquals("status " + status, 1, sleeper.delays.size());
        }
    }

    @Test
    public void retriesThrottlingCodesOnHttp400() throws Exception {
        String[] codes = new String[]{
                "Throttling", "Throttling.User", "Throttling.Api", "FlowControl",
                "ServiceUnavailable", "TooManyRequests", "LimitExceeded", "InternalError",
                "RequestTimeout", "GatewayTimeout"
        };
        for (final String code : codes) {
            RecordingSleeper sleeper = new RecordingSleeper();
            AtomicInteger attempts = new AtomicInteger();
            OpenApiRetryExecutor executor = executor(1, sleeper, 0L);
            final TeaException error = teaException(400, code);

            String result = executor.execute("getDatasource",
                    () -> {
                        if (attempts.incrementAndGet() == 1) {
                            throw error;
                        }
                        return "ok";
                    });

            assertEquals("code " + code, "ok", result);
            assertEquals("code " + code, 2, attempts.get());
            assertEquals("code " + code, 1, sleeper.delays.size());
        }
    }

    @Test
    public void retriesWhenStatusCodeComesFromExceptionData() throws Exception {
        RecordingSleeper sleeper = new RecordingSleeper();
        AtomicInteger attempts = new AtomicInteger();
        OpenApiRetryExecutor executor = executor(1, sleeper, 0L);
        final TeaException error = teaExceptionWithDataStatus(429, "Throttling");

        String result = executor.execute("listProjects",
                () -> {
                    if (attempts.incrementAndGet() == 1) {
                        throw error;
                    }
                    return "ok";
                });

        assertEquals("ok", result);
        assertEquals(2, attempts.get());
        assertEquals(1, sleeper.delays.size());
    }

    @Test
    public void failsFastOnDeterministicTeaErrors() throws Exception {
        TeaException[] errors = new TeaException[]{
                teaException(401, "InvalidAccessKeyId.NotFound"),
                teaException(403, "Forbidden.RAM"),
                teaException(404, "ResourceNotFound"),
                teaException(400, "InvalidParameter"),
                teaException(400, "null"),
                teaException(400, null)
        };
        for (final TeaException expected : errors) {
            RecordingSleeper sleeper = new RecordingSleeper();
            AtomicInteger attempts = new AtomicInteger();
            OpenApiRetryExecutor executor = executor(3, sleeper, 0L);

            try {
                executor.execute("getFeatureView",
                        () -> {
                            attempts.incrementAndGet();
                            throw expected;
                        });
                fail("Expected fail-fast for status=" + expected.getStatusCode()
                        + " code=" + expected.getCode());
            } catch (Exception actual) {
                assertSame(expected, actual);
            }
            assertEquals(1, attempts.get());
            assertTrue(sleeper.delays.isEmpty());
        }
    }

    @Test
    public void retriesTransportExceptionsWrappedInTeaUnretryable() throws Exception {
        IOException[] causes = new IOException[]{
                new SocketTimeoutException("read timed out"),
                new ConnectException("connection refused"),
                new UnknownHostException("pop endpoint")
        };
        for (final IOException cause : causes) {
            RecordingSleeper sleeper = new RecordingSleeper();
            AtomicInteger attempts = new AtomicInteger();
            OpenApiRetryExecutor executor = executor(1, sleeper, 0L);
            final RuntimeException error = new TeaUnretryableException(new TeaRetryableException(cause));

            String result = executor.execute("listFeatureViews",
                    () -> {
                        if (attempts.incrementAndGet() == 1) {
                            throw error;
                        }
                        return "ok";
                    });

            assertEquals("cause " + cause.getClass().getSimpleName(), "ok", result);
            assertEquals(2, attempts.get());
            assertEquals(1, sleeper.delays.size());
        }
    }

    @Test
    public void retriesDirectIOException() throws Exception {
        RecordingSleeper sleeper = new RecordingSleeper();
        AtomicInteger attempts = new AtomicInteger();
        OpenApiRetryExecutor executor = executor(1, sleeper, 0L);
        final IOException error = new IOException("connection reset");

        String result = executor.execute("listDatasources",
                () -> {
                    if (attempts.incrementAndGet() == 1) {
                        throw error;
                    }
                    return "ok";
                });

        assertEquals("ok", result);
        assertEquals(2, attempts.get());
        assertEquals(1, sleeper.delays.size());
    }

    @Test
    public void failsFastWhenTeaRetryableCauseIsNonRetryable() throws Exception {
        RecordingSleeper sleeper = new RecordingSleeper();
        AtomicInteger attempts = new AtomicInteger();
        OpenApiRetryExecutor executor = executor(3, sleeper, 0L);
        final RuntimeException error = new TeaUnretryableException(
                new TeaRetryableException(new IllegalArgumentException("bad argument")));

        try {
            executor.execute("listInstances",
                    () -> {
                        attempts.incrementAndGet();
                        throw error;
                    });
            fail("Expected fail-fast for non-retryable cause");
        } catch (Exception actual) {
            assertSame(error, actual);
        }
        assertEquals(1, attempts.get());
        assertTrue(sleeper.delays.isEmpty());
    }

    @Test
    public void failsFastForTeaUnretryableWithoutCause() throws Exception {
        RecordingSleeper sleeper = new RecordingSleeper();
        AtomicInteger attempts = new AtomicInteger();
        OpenApiRetryExecutor executor = executor(3, sleeper, 0L);
        final RuntimeException error = new TeaUnretryableException((Throwable) null);

        try {
            executor.execute("listInstances",
                    () -> {
                        attempts.incrementAndGet();
                        throw error;
                    });
            fail("Expected fail-fast");
        } catch (Exception actual) {
            assertSame(error, actual);
        }
        assertEquals(1, attempts.get());
        assertTrue(sleeper.delays.isEmpty());
    }

    @Test
    public void retriesGatewayNonJsonErrorPages() throws Exception {
        String[] messages = new String[]{
                "502 Bad Gateway",
                "503 Service Unavailable",
                "504 Gateway Timeout",
                "429 Too Many Requests",
                "Service Temporarily Unavailable"
        };
        for (final String message : messages) {
            RecordingSleeper sleeper = new RecordingSleeper();
            AtomicInteger attempts = new AtomicInteger();
            OpenApiRetryExecutor executor = executor(1, sleeper, 0L);
            final TeaUtilException error = new TeaUtilException(message);

            String result = executor.execute("listFeatureEntities",
                    () -> {
                        if (attempts.incrementAndGet() == 1) {
                            throw error;
                        }
                        return "ok";
                    });

            assertEquals(message, "ok", result);
            assertEquals(2, attempts.get());
            assertEquals(1, sleeper.delays.size());
        }
    }

    @Test
    public void failsFastForNonGatewayTeaUtilException() throws Exception {
        RecordingSleeper sleeper = new RecordingSleeper();
        AtomicInteger attempts = new AtomicInteger();
        OpenApiRetryExecutor executor = executor(3, sleeper, 0L);
        final TeaUtilException error = new TeaUtilException("unexpected token in json");

        try {
            executor.execute("listFeatureEntities",
                    () -> {
                        attempts.incrementAndGet();
                        throw error;
                    });
            fail("Expected fail-fast");
        } catch (Exception actual) {
            assertSame(error, actual);
        }
        assertEquals(1, attempts.get());
        assertTrue(sleeper.delays.isEmpty());
    }

    @Test
    public void exhaustsDefaultMaxRetriesAndThrowsLastExceptionInstance() throws Exception {
        RecordingSleeper sleeper = new RecordingSleeper();
        AtomicInteger attempts = new AtomicInteger();
        OpenApiRetryExecutor executor = defaultRetryExecutor(sleeper);
        final TeaException[] last = new TeaException[1];

        try {
            executor.execute("listInstances",
                    () -> {
                        attempts.incrementAndGet();
                        last[0] = teaException(429, "Throttling.User");
                        throw last[0];
                    });
            fail("Expected retries to be exhausted");
        } catch (Exception actual) {
            assertSame(last[0], actual);
        }

        assertEquals(1 + OpenApiRetryExecutor.DEFAULT_MAX_RETRIES, attempts.get());
        assertEquals(OpenApiRetryExecutor.DEFAULT_MAX_RETRIES, sleeper.delays.size());
        assertEquals(Arrays.asList(250L, 500L, 1000L, 2000L, 4000L, 5000L, 5000L, 5000L),
                sleeper.delays);
    }

    @Test
    public void equalJitterStaysWithinBoundsAndCapsWithoutOverflow() {
        final long[] randomValues = new long[]{0L, Long.MAX_VALUE};
        for (final long randomValue : randomValues) {
            OpenApiRetryExecutor executor = new OpenApiRetryExecutor(
                    OpenApiRetryExecutor.DEFAULT_MAX_RETRIES,
                    OpenApiRetryExecutor.DEFAULT_INITIAL_BACKOFF_MS,
                    OpenApiRetryExecutor.DEFAULT_MAX_BACKOFF_MS,
                    new RecordingSleeper(),
                    new LongUnaryOperator() {
                        @Override
                        public long applyAsLong(long bound) {
                            return randomValue == 0L ? 0L : bound - 1L;
                        }
                    });
            long[] caps = new long[]{500L, 1000L, 2000L, 4000L, 8000L, 10000L, 10000L, 10000L};
            for (int retryIndex = 0; retryIndex < caps.length; retryIndex++) {
                long delay = executor.computeBackoffMs(retryIndex);
                long half = caps[retryIndex] / 2L;
                assertTrue("delay " + delay + " below lower bound for retry " + retryIndex,
                        delay >= half);
                assertTrue("delay " + delay + " above cap for retry " + retryIndex,
                        delay <= caps[retryIndex]);
                if (randomValue == 0L) {
                    assertEquals(half, delay);
                } else {
                    assertEquals(caps[retryIndex], delay);
                }
            }
            long largeIndexDelay = executor.computeBackoffMs(64L);
            assertTrue(largeIndexDelay >= 5000L && largeIndexDelay <= 10000L);
        }
    }

    @Test
    public void interruptionAbortsRetryAndRestoresInterruptFlag() throws Exception {
        RecordingSleeper sleeper = new RecordingSleeper(true);
        AtomicInteger attempts = new AtomicInteger();
        OpenApiRetryExecutor executor = executor(3, sleeper, 0L);
        final TeaException error = teaException(429, "Throttling.User");

        try {
            try {
                executor.execute("listInstances",
                        () -> {
                            attempts.incrementAndGet();
                            throw error;
                        });
                fail("Expected InterruptedException");
            } catch (InterruptedException ie) {
                assertTrue(Thread.currentThread().isInterrupted());
                assertSame(error, ie.getSuppressed()[0]);
            }
        } finally {
            Thread.interrupted();
        }
        assertEquals(1, attempts.get());
        assertEquals(1, sleeper.delays.size());
    }

    @Test
    public void zeroMaxRetriesExecutesOnceWithoutSleeping() throws Exception {
        RecordingSleeper sleeper = new RecordingSleeper();
        AtomicInteger attempts = new AtomicInteger();
        OpenApiRetryExecutor executor = executor(0, sleeper, 0L);
        final TeaException error = teaException(429, "Throttling");

        try {
            executor.execute("listInstances",
                    () -> {
                        attempts.incrementAndGet();
                        throw error;
                    });
            fail("Expected exception");
        } catch (Exception actual) {
            assertSame(error, actual);
        }
        assertEquals(1, attempts.get());
        assertTrue(sleeper.delays.isEmpty());
    }

    @Test
    public void isRetryableClassifiesRepresentativeThrowables() {
        assertTrue(OpenApiRetryExecutor.isRetryable(teaException(429, null)));
        assertTrue(OpenApiRetryExecutor.isRetryable(teaException(503, null)));
        assertTrue(OpenApiRetryExecutor.isRetryable(teaException(400, "Throttling.Api")));
        assertTrue(OpenApiRetryExecutor.isRetryable(new SocketTimeoutException("timeout")));
        assertTrue(OpenApiRetryExecutor.isRetryable(new TeaUtilException("504 Gateway Timeout")));
        assertTrue(OpenApiRetryExecutor.isRetryable(
                new TeaUtilException("Read timed out", new SocketTimeoutException("Read timed out"))));
        assertTrue(OpenApiRetryExecutor.isRetryable(
                new TeaUtilException("Connection reset", new IOException("Connection reset"))));
        assertTrue(OpenApiRetryExecutor.isRetryable(
                new TeaUnretryableException(new TeaRetryableException(new ConnectException("refused")))));
        assertTrue(OpenApiRetryExecutor.isRetryable(
                new TeaException("read failed", new SocketTimeoutException("Read timed out"))));
        assertTrue(OpenApiRetryExecutor.isRetryable(
                new TeaException("connection reset", new IOException("Connection reset"))));

        assertFalse(OpenApiRetryExecutor.isRetryable(teaException(403, "Forbidden.RAM")));
        assertFalse(OpenApiRetryExecutor.isRetryable(teaException(400, "InvalidParameter")));
        assertFalse(OpenApiRetryExecutor.isRetryable(teaException(null, null)));
        TeaException deterministic4xxWithTransportCause =
                new TeaException("bad request", new SocketTimeoutException("timeout"));
        deterministic4xxWithTransportCause.setStatusCode(400);
        assertFalse(OpenApiRetryExecutor.isRetryable(deterministic4xxWithTransportCause));
        assertFalse(OpenApiRetryExecutor.isRetryable(
                new TeaException("parse failed", new IllegalArgumentException("bad"))));
        assertFalse(OpenApiRetryExecutor.isRetryable(new IllegalArgumentException("bad")));
        assertFalse(OpenApiRetryExecutor.isRetryable(new TeaUtilException("bad json")));
        assertFalse(OpenApiRetryExecutor.isRetryable(
                new TeaUtilException("bad json", new IllegalArgumentException("parse"))));
        assertFalse(OpenApiRetryExecutor.isRetryable(null));
    }
}
