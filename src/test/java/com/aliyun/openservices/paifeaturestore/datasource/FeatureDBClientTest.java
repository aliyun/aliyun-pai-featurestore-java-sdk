package com.aliyun.openservices.paifeaturestore.datasource;

import okhttp3.Call;
import okhttp3.EventListener;
import okhttp3.OkHttpClient;
import okhttp3.Protocol;
import okhttp3.Request;
import okhttp3.Response;
import okhttp3.ResponseBody;
import okio.Buffer;
import okio.ForwardingSource;
import okio.Okio;
import org.junit.Test;

import java.io.EOFException;
import java.io.IOException;
import java.net.SocketTimeoutException;
import java.util.Collections;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

public class FeatureDBClientTest {
    @Test
    public void readsFrameWhenHeaderArrivesInParts() throws Exception {
        FeatureDBClient client = clientWithFragmentedResponse(new byte[]{3, 0, 0, 0, 10, 20, 30});
        try {
            assertArrayEquals(new byte[]{10, 20, 30}, client.doRequest(new Request.Builder().url("http://localhost").build()));
        } finally {
            client.close();
        }
    }

    @Test
    public void readsAsyncFrameWhenHeaderArrivesInParts() throws Exception {
        FeatureDBClient client = clientWithFragmentedResponse(new byte[]{3, 0, 0, 0, 10, 20, 30});
        try {
            Request request = new Request.Builder().url("http://localhost").build();
            assertArrayEquals(new byte[]{10, 20, 30}, client.doRequestAsync(request).get(5, TimeUnit.SECONDS));
        } finally {
            client.getHttpclient().dispatcher().executorService().shutdown();
            client.close();
        }
    }

    @Test
    public void rejectsTruncatedFrameHeader() throws Exception {
        FeatureDBClient client = clientWithFragmentedResponse(new byte[]{3, 0, 0});
        try {
            Request request = new Request.Builder().url("http://localhost").build();
            HttpException error = assertThrows(HttpException.class, () -> client.doRequest(request));
            assertEquals(-1, error.getCode());
        } finally {
            client.close();
        }
    }

    private static FeatureDBClient clientWithFragmentedResponse(byte[] responseBytes) {
        FeatureDBClient client = new FeatureDBClient(new HttpConfig());
        client.setHttpclient(new OkHttpClient.Builder().addInterceptor(chain -> {
            ForwardingSource source = new ForwardingSource(new Buffer().write(responseBytes)) {
                @Override
                public long read(Buffer sink, long byteCount) throws IOException {
                    return super.read(sink, Math.min(byteCount, 2L));
                }
            };
            return new Response.Builder()
                    .request(chain.request())
                    .protocol(Protocol.HTTP_1_1)
                    .code(200)
                    .message("OK")
                    .body(ResponseBody.create(null, responseBytes.length, Okio.buffer(source)))
                    .build();
        }).build());
        return client;
    }

    @Test
    public void batchGetKv2DoesNotRetryClientErrorsOrServiceUnavailable() throws Exception {
        for (int status : new int[]{400, 401, 403, 404, 429, 503}) {
            tryBatchGetKv2(new HttpException(status, "test error"), 1, false);
        }
    }

    @Test
    public void batchGetKv2DoesNotRetry429Or503WhenErrorBodyReadFails() throws Exception {
        for (int status : new int[]{429, 503}) {
            AtomicInteger attempts = new AtomicInteger();
            FeatureDBClient client = new FeatureDBClient(new HttpConfig());
            client.setAddress("http://localhost");
            client.setToken("test-token");
            client.setSignature("test-signature");
            client.setHttpclient(new OkHttpClient.Builder().addInterceptor(chain -> {
                attempts.incrementAndGet();
                ForwardingSource source = new ForwardingSource(new Buffer()) {
                    @Override
                    public long read(Buffer sink, long byteCount) throws IOException {
                        throw new EOFException("Truncated error response body");
                    }
                };
                return new Response.Builder()
                        .request(chain.request())
                        .protocol(Protocol.HTTP_1_1)
                        .code(status)
                        .message("test error")
                        .body(ResponseBody.create(null, 8, Okio.buffer(source)))
                        .build();
            }).build());

            try {
                assertNull(client.requestFeatureDB(Collections.singletonList("key"), "db", "schema", "table"));
                assertEquals("HTTP " + status, 1, attempts.get());
            } finally {
                client.close();
            }
        }
    }

    @Test
    public void batchGetKv2StillRetriesRequestTimeoutAndOtherServerErrors() throws Exception {
        for (int status : new int[]{408, 500, 502, 504}) {
            tryBatchGetKv2(new HttpException(status, "test error"), 2, true);
        }
    }

    @Test
    public void batchGetKv2KeepsThreeAttemptsOnReadTimeout() throws Exception {
        StubReadClient client = new StubReadClient(new SocketTimeoutException("Read timed out"), 3);
        try {
            assertNull(client.requestFeatureDB(Collections.singletonList("key"), "db", "schema", "table"));
            assertEquals(3, client.attempts);
        } finally {
            client.close();
        }
    }

    private static void tryBatchGetKv2(HttpException failure, int expectedAttempts, boolean succeeds) throws Exception {
        StubReadClient client = new StubReadClient(failure, 1);
        try {
            byte[] result = client.requestFeatureDB(Collections.singletonList("key"), "db", "schema", "table");
            assertEquals("HTTP " + failure.getCode(), expectedAttempts, client.attempts);
            if (succeeds) {
                assertArrayEquals(StubReadClient.PAYLOAD, result);
            } else {
                assertNull(result);
            }
        } finally {
            client.close();
        }
    }

    private static final class StubReadClient extends FeatureDBClient {
        private static final byte[] PAYLOAD = {1};
        private final IOException failure;
        private final int failuresBeforeSuccess;
        private int attempts;

        private StubReadClient(IOException failure, int failuresBeforeSuccess) {
            super(new HttpConfig());
            setAddress("http://localhost");
            setToken("test-token");
            setSignature("test-signature");
            this.failure = failure;
            this.failuresBeforeSuccess = failuresBeforeSuccess;
        }

        @Override
        public byte[] doRequest(Request request) throws IOException {
            if (++attempts <= failuresBeforeSuccess) {
                throw failure;
            }
            return PAYLOAD;
        }
    }

    @Test
    public void cancelsTimedOutAddressProbe() throws Exception {
        CountDownLatch finish = new CountDownLatch(1);
        AtomicReference<Call> probe = new AtomicReference<>();
        FeatureDBClient client = new FeatureDBClient(new HttpConfig());
        client.setHttpclient(new OkHttpClient.Builder()
                .eventListenerFactory(call -> {
                    probe.set(call);
                    return EventListener.NONE;
                })
                .addInterceptor(chain -> {
                    try {
                        finish.await(5, TimeUnit.SECONDS);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                    throw new IOException("Probe did not return a response");
                }).build());

        try {
            assertFalse(client.CheckAddress("http://localhost"));
            assertNotNull(probe.get());
            assertTrue(probe.get().isCanceled());
        } finally {
            finish.countDown();
            client.close();
        }
    }
}
