package com.aliyun.openservices.paifeaturestore.datasource;

import okhttp3.Call;
import okhttp3.EventListener;
import okhttp3.OkHttpClient;
import org.junit.Test;

import java.io.IOException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;

public class FeatureDBClientTest {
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
