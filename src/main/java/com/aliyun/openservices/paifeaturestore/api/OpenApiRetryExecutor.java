package com.aliyun.openservices.paifeaturestore.api;

import com.aliyun.tea.TeaException;
import com.aliyun.tea.TeaRetryableException;
import com.aliyun.tea.TeaUnretryableException;
import com.aliyun.teautil.models.TeaUtilException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.util.Arrays;
import java.util.HashSet;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ThreadLocalRandom;
import java.util.function.LongUnaryOperator;

/**
 * Retry executor for idempotent read-only OpenAPI metadata calls.
 * Uses equal jitter exponential backoff and retries only transient errors.
 */
final class OpenApiRetryExecutor {
    private static final Logger LOGGER = LoggerFactory.getLogger(OpenApiRetryExecutor.class);

    static final int DEFAULT_MAX_RETRIES = 8;
    static final long DEFAULT_INITIAL_BACKOFF_MS = 500L;
    static final long DEFAULT_MAX_BACKOFF_MS = 10_000L;
    private static final int MAX_CAUSE_DEPTH = 10;

    private static final Set<String> RETRYABLE_ERROR_CODES = new HashSet<String>(Arrays.asList(
            "flowcontrol",
            "toomanyrequests",
            "limitexceeded",
            "serviceunavailable",
            "internalerror",
            "requesttimeout",
            "gatewaytimeout"));

    private static final String[] GATEWAY_ERROR_PAGE_MARKERS = new String[]{
            "502 bad gateway",
            "503 service",
            "504 gateway",
            "429 too many",
            "service temporarily unavailable"
    };

    interface Sleeper {
        void sleep(long millis) throws InterruptedException;
    }

    private final int maxRetries;
    private final long initialBackoffMs;
    private final long maxBackoffMs;
    private final Sleeper sleeper;
    private final LongUnaryOperator randomNextLong;

    OpenApiRetryExecutor() {
        this(DEFAULT_MAX_RETRIES, DEFAULT_INITIAL_BACKOFF_MS, DEFAULT_MAX_BACKOFF_MS,
                new Sleeper() {
                    @Override
                    public void sleep(long millis) throws InterruptedException {
                        if (millis > 0L) {
                            Thread.sleep(millis);
                        }
                    }
                },
                new LongUnaryOperator() {
                    @Override
                    public long applyAsLong(long bound) {
                        return ThreadLocalRandom.current().nextLong(bound);
                    }
                });
    }

    OpenApiRetryExecutor(int maxRetries, long initialBackoffMs, long maxBackoffMs,
                         Sleeper sleeper, LongUnaryOperator randomNextLong) {
        this.maxRetries = Math.max(0, maxRetries);
        this.initialBackoffMs = Math.max(0L, initialBackoffMs);
        this.maxBackoffMs = Math.max(0L, maxBackoffMs);
        this.sleeper = Objects.requireNonNull(sleeper, "sleeper");
        this.randomNextLong = Objects.requireNonNull(randomNextLong, "randomNextLong");
    }

    <T> T execute(String operation, ApiClient.CheckedSupplier<T> action) throws Exception {
        long startNanos = System.nanoTime();
        int retries = 0;
        while (true) {
            try {
                T result = action.get();
                if (retries > 0) {
                    LOGGER.info("[OpenApiRetry] op={} succeeded after {} retries elapsedMs={}",
                            operation, retries, elapsedMillis(startNanos));
                }
                return result;
            } catch (Exception e) {
                if (!isRetryable(e)) {
                    throw e;
                }
                if (retries >= maxRetries) {
                    LOGGER.error("[OpenApiRetry] op={} exhausted after {} attempts elapsedMs={} "
                                    + "statusCode={} errorCode={} requestId={} cause={}",
                            operation, retries + 1, elapsedMillis(startNanos),
                            extractStatusCode(e), extractRawErrorCode(e), extractRequestId(e),
                            describeCause(e));
                    throw e;
                }
                long backoffMs = computeBackoffMs(retries);
                LOGGER.warn("[OpenApiRetry] op={} retry={}/{} backoffMs={} statusCode={} "
                                + "errorCode={} requestId={} cause={}",
                        operation, retries + 1, maxRetries, backoffMs,
                        extractStatusCode(e), extractRawErrorCode(e), extractRequestId(e),
                        describeCause(e));
                try {
                    sleeper.sleep(backoffMs);
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                    ie.addSuppressed(e);
                    throw ie;
                }
                retries++;
            }
        }
    }

    long computeBackoffMs(long retryIndex) {
        long cap = initialBackoffMs;
        for (int i = 0; i < retryIndex && cap < maxBackoffMs; i++) {
            cap = cap > maxBackoffMs / 2 ? maxBackoffMs : cap * 2;
        }
        cap = Math.min(cap, maxBackoffMs);
        if (cap <= 0L) {
            return 0L;
        }
        if (cap == 1L) {
            return 1L;
        }
        long half = cap / 2L;
        long span = cap - half + 1L;
        return half + randomNextLong.applyAsLong(span);
    }

    static boolean isRetryable(Throwable t) {
        return isRetryable(t, 0);
    }

    private static boolean isRetryable(Throwable t, int depth) {
        if (t == null || depth > MAX_CAUSE_DEPTH) {
            return false;
        }
        if (t instanceof TeaRetryableException) {
            Throwable cause = t.getCause();
            if (cause == null) {
                return true;
            }
            if (containsIOException(cause, 0)) {
                return true;
            }
            return isRetryable(cause, depth + 1);
        }
        if (t instanceof TeaUnretryableException) {
            return isRetryable(t.getCause(), depth + 1);
        }
        if (t instanceof TeaException) {
            TeaException teaException = (TeaException) t;
            Integer statusCode = extractStatusCode((Throwable) teaException);
            if (statusCode != null) {
                int code = statusCode;
                if (code == 429 || code == 408 || (code >= 500 && code < 600)) {
                    return true;
                }
                return isRetryableErrorCode(extractRawErrorCode((Throwable) teaException));
            }
            if (isRetryableErrorCode(extractRawErrorCode((Throwable) teaException))) {
                return true;
            }
            // statusCode == null: may be a pure exception wrapper such as
            // new TeaException(message, cause) carrying a transport exception; fall through.
        }
        if (t instanceof TeaUtilException) {
            if (isGatewayNonJsonErrorPage(t.getMessage())) {
                return true;
            }
            // Fall through to inspect the cause chain; two-arg TeaUtilException wraps
            // underlying transport exceptions (e.g. SocketTimeoutException) as its cause.
        }
        if (t instanceof IOException) {
            return true;
        }
        Throwable cause = t.getCause();
        if (cause == null || cause == t) {
            return false;
        }
        return isRetryable(cause, depth + 1);
    }

    private static boolean containsIOException(Throwable t, int depth) {
        if (t == null || depth > MAX_CAUSE_DEPTH) {
            return false;
        }
        if (t instanceof IOException) {
            return true;
        }
        Throwable cause = t.getCause();
        if (cause == null || cause == t) {
            return false;
        }
        return containsIOException(cause, depth + 1);
    }

    private static boolean isRetryableErrorCode(String rawCode) {
        if (rawCode == null) {
            return false;
        }
        String code = rawCode.trim().toLowerCase(Locale.ROOT);
        if (code.isEmpty() || "null".equals(code)) {
            return false;
        }
        return "throttling".equals(code) || code.startsWith("throttling.")
                || RETRYABLE_ERROR_CODES.contains(code);
    }

    private static boolean isGatewayNonJsonErrorPage(String message) {
        if (message == null) {
            return false;
        }
        String lowerMessage = message.toLowerCase(Locale.ROOT);
        for (String marker : GATEWAY_ERROR_PAGE_MARKERS) {
            if (lowerMessage.contains(marker)) {
                return true;
            }
        }
        return false;
    }

    private static Integer extractStatusCode(Throwable t) {
        TeaException teaException = findTeaException(t);
        if (teaException == null) {
            return null;
        }
        if (teaException.getStatusCode() != null) {
            return teaException.getStatusCode();
        }
        Map<String, Object> data = teaException.getData();
        if (data == null) {
            return null;
        }
        Object value = data.get("statusCode");
        if (value == null) {
            value = data.get("StatusCode");
        }
        if (value instanceof Number) {
            return ((Number) value).intValue();
        }
        if (value instanceof String) {
            try {
                return Integer.valueOf(((String) value).trim());
            } catch (NumberFormatException ignored) {
                return null;
            }
        }
        return null;
    }

    private static String extractRawErrorCode(Throwable t) {
        TeaException teaException = findTeaException(t);
        if (teaException == null) {
            return null;
        }
        if (teaException.getCode() != null) {
            return teaException.getCode();
        }
        Map<String, Object> data = teaException.getData();
        if (data == null) {
            return null;
        }
        Object value = data.get("Code");
        if (value == null) {
            value = data.get("code");
        }
        return value == null ? null : String.valueOf(value);
    }

    private static String extractRequestId(Throwable t) {
        TeaException teaException = findTeaException(t);
        if (teaException == null) {
            return null;
        }
        Map<String, Object> data = teaException.getData();
        if (data == null) {
            return null;
        }
        String[] keys = new String[]{"RequestId", "requestId", "requestid"};
        for (String key : keys) {
            Object value = data.get(key);
            if (value != null) {
                return String.valueOf(value);
            }
        }
        return null;
    }

    private static TeaException findTeaException(Throwable t) {
        Throwable current = t;
        for (int i = 0; i <= MAX_CAUSE_DEPTH && current != null; i++) {
            if (current instanceof TeaException) {
                return (TeaException) current;
            }
            Throwable cause = current.getCause();
            if (cause == null || cause == current) {
                break;
            }
            current = cause;
        }
        return null;
    }

    private static String describeCause(Throwable t) {
        if (t == null) {
            return "null";
        }
        // Only log exception types: exception messages may echo raw response bodies
        // (e.g. TeaUtilException embeds the response text), which could leak sensitive data.
        StringBuilder builder = new StringBuilder(t.getClass().getSimpleName());
        Throwable rootCause = t.getCause();
        int depth = 0;
        while (rootCause != null && rootCause != t && depth < MAX_CAUSE_DEPTH) {
            builder.append("<-").append(rootCause.getClass().getSimpleName());
            Throwable next = rootCause.getCause();
            if (next == rootCause) {
                break;
            }
            rootCause = next;
            depth++;
        }
        return builder.toString();
    }

    private static long elapsedMillis(long startNanos) {
        return (System.nanoTime() - startNanos) / 1_000_000L;
    }
}
