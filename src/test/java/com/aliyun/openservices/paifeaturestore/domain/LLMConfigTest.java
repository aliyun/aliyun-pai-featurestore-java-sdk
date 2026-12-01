package com.aliyun.openservices.paifeaturestore.domain;

import com.google.gson.JsonParser;
import com.sun.net.httpserver.HttpServer;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import java.io.IOException;
import java.io.InputStreamReader;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.fail;

public class LLMConfigTest {
    private HttpServer server;
    private LLMConfig config;
    private volatile int status;
    private volatile String response;
    private volatile String requestPath;
    private volatile String requestMethod;
    private volatile String authorization;
    private volatile String auth;
    private final List<String> inputs = new CopyOnWriteArrayList<>();

    @Before
    public void startServer() throws IOException {
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/", exchange -> {
            requestPath = exchange.getRequestURI().getPath();
            requestMethod = exchange.getRequestMethod();
            authorization = exchange.getRequestHeaders().getFirst("Authorization");
            auth = exchange.getRequestHeaders().getFirst("Auth");
            try (InputStreamReader reader = new InputStreamReader(exchange.getRequestBody(), StandardCharsets.UTF_8)) {
                new JsonParser().parse(reader).getAsJsonObject().getAsJsonArray("input")
                        .forEach(text -> inputs.add(text.getAsString()));
            }
            byte[] body = response.getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(status, body.length);
            exchange.getResponseBody().write(body);
            exchange.close();
        });
        server.start();
        config = new LLMConfig("42", "text_embedding_demo", "text-embedding-v4",
                "TEXT_EMBEDDING", 1, "fs-test", "http://127.0.0.1:" + server.getAddress().getPort(),
                "test-token", "test-signature", false);
    }

    @After
    public void stopServer() {
        if (server != null) {
            server.stop(0);
        }
    }

    @Test
    public void usesRegisteredIdAndFeatureDBCredentials() throws IOException {
        status = 200;
        response = "{\"code\":\"OK\",\"data\":{\"embeddings\":[[0.25,-0.5]]}}";
        List<List<Float>> result = config.createTextEmbeddings(Collections.singletonList("文本"));

        assertEquals("POST", requestMethod);
        assertEquals("/api/v1/llm_configs/fs-test/42/text_embeddings", requestPath);
        assertEquals("test-token", authorization);
        assertEquals("test-signature", auth);
        assertEquals(Collections.singletonList("文本"), inputs);
        assertEquals(Collections.singletonList(Arrays.asList(0.25f, -0.5f)), result);
    }

    @Test
    public void failsOnIncompleteResult() throws IOException {
        status = 200;
        response = "{\"code\":\"OK\",\"data\":{\"embeddings\":[]}}";
        try {
            config.createTextEmbeddings(Collections.singletonList("文本"));
            fail("Expected an IOException");
        } catch (IOException e) {
            assertEquals("FeatureDB returned an unexpected number of embeddings", e.getMessage());
        }
    }

    @Test
    public void splitsInputAtTheRegisteredBatchSize() throws IOException {
        status = 200;
        response = "{\"code\":\"OK\",\"data\":{\"embeddings\":[[0.25]]}}";
        List<List<Float>> result = config.createTextEmbeddings(Arrays.asList("第一条", "第二条"));

        assertEquals(Arrays.asList("第一条", "第二条"), inputs);
        assertEquals(Arrays.asList(Collections.singletonList(0.25f), Collections.singletonList(0.25f)), result);
    }

    @Test
    public void rejectsNullBeforeSendingAnyBatches() throws IOException {
        try {
            config.createTextEmbeddings(Arrays.asList("文本", null));
            fail("Expected an IllegalArgumentException");
        } catch (IllegalArgumentException e) {
            assertEquals("Input text at index 1 is null", e.getMessage());
            assertEquals(Collections.emptyList(), inputs);
        }
    }

    @Test
    public void reportsServiceErrorWithRequestId() throws IOException {
        status = 403;
        response = "{\"code\":\"ERROR\",\"request_id\":\"test-42\",\"message\":\"provider detail\"}";
        try {
            config.createTextEmbeddings(Collections.singletonList("文本"));
            fail("Expected an IOException");
        } catch (IOException e) {
            assertEquals("FeatureDB embedding request failed (HTTP 403, code ERROR, request ID test-42)", e.getMessage());
        }
    }

    @Test
    public void rejectsMalformedEmbeddingCoordinates() throws IOException {
        status = 200;
        for (String coordinate : Arrays.asList("null", "1e100", "\"unexpected upstream value\"")) {
            response = "{\"code\":\"OK\",\"data\":{\"embeddings\":[[" + coordinate + "]]}}";
            try {
                config.createTextEmbeddings(Collections.singletonList("文本"));
                fail("Expected an IOException");
            } catch (IOException e) {
                String expected = coordinate.startsWith("\"")
                        ? "Unable to decode FeatureDB embedding response (HTTP 200)"
                        : "FeatureDB returned an invalid embedding coordinate";
                assertEquals(expected, e.getMessage());
            }
        }
    }
}
