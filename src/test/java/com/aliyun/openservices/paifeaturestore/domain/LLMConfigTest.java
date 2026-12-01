package com.aliyun.openservices.paifeaturestore.domain;

import com.aliyun.openservices.paifeaturestore.FeatureStoreClient;
import com.aliyun.openservices.paifeaturestore.api.ApiClient;
import com.aliyun.openservices.paifeaturestore.api.Configuration;
import com.google.gson.JsonObject;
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
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

public class LLMConfigTest {
    private HttpServer server;
    private LLMConfig config;
    private volatile int status;
    private volatile String response;
    private volatile String responseType;
    private volatile String requestPath;
    private volatile String requestMethod;
    private volatile String authorization;
    private volatile String auth;
    private final List<String> inputs = new CopyOnWriteArrayList<>();
    private final AtomicInteger embeddingRequests = new AtomicInteger();

    @Before
    public void startServer() throws IOException {
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/", exchange -> {
            embeddingRequests.incrementAndGet();
            requestPath = exchange.getRequestURI().getPath();
            requestMethod = exchange.getRequestMethod();
            authorization = exchange.getRequestHeaders().getFirst("Authorization");
            auth = exchange.getRequestHeaders().getFirst("Auth");
            try (InputStreamReader reader = new InputStreamReader(exchange.getRequestBody(), StandardCharsets.UTF_8)) {
                new JsonParser().parse(reader).getAsJsonObject().getAsJsonArray("input")
                        .forEach(text -> inputs.add(text.getAsString()));
            }
            byte[] body = response.getBytes(StandardCharsets.UTF_8);
            if (responseType != null) {
                exchange.getResponseHeaders().set("Content-Type", responseType);
            }
            exchange.sendResponseHeaders(status, body.length);
            exchange.getResponseBody().write(body);
            exchange.close();
        });
        server.start();
        config = new LLMConfig("42", "text_embedding_demo", "text-embedding-v4",
                "TEXT_EMBEDDING", "fs-test", "http://127.0.0.1:" + server.getAddress().getPort(),
                "test-token", "test-signature");
    }

    @After
    public void stopServer() {
        if (server != null) {
            server.stop(0);
        }
    }

    @Test
    public void sendsAllTextsInOneRequestOverTheAdvertisedPublicProtocol() throws Exception {
        String instancePath = "/api/v1/instances/fs-test";
        String host = "127.0.0.1:" + server.getAddress().getPort();
        serveJson("/api/v1/instances", "{\"Instances\":[{\"InstanceId\":\"fs-test\"}]}");
        serveJson(instancePath + "/llmconfigs", "{\"LLMConfigs\":[{\"LLMConfigId\":\"42\","
                + "\"Name\":\"text_embedding_demo\",\"Model\":\"text-embedding-v4\","
                + "\"ModelType\":\"TEXT_EMBEDDING\",\"WorkspaceId\":\"ws-test\",\"BatchSize\":1}]}");
        serveJson(instancePath + "/datasources", "{\"Datasources\":[{\"DatasourceId\":\"7\"}]}");
        JsonObject settings = new JsonObject();
        settings.addProperty("fdb_public_address", "http://" + host);
        settings.addProperty("token", "test-token");
        JsonObject datasource = new JsonObject();
        datasource.addProperty("Type", "FeatureDB");
        datasource.addProperty("Config", settings.toString());
        serveJson(instancePath + "/datasources/7", datasource.toString());

        status = 200;
        response = "{\"code\":\"OK\",\"message\":{\"note\":\"extra metadata\"},"
                + "\"data\":{\"embeddings\":[[0.25,-0.5],[0.5,0.75]]}}";
        Configuration configuration = new Configuration("cn-beijing", "test-access-id", "test-access-key", "");
        configuration.setDomain(host);
        configuration.getConfig().setProtocol("http");
        configuration.setUsername("test-user");
        configuration.setPassword("test-password");
        FeatureStoreClient client = FeatureStoreClient.forLLMConfigs(new ApiClient(configuration), true);
        List<List<Float>> result;
        try {
            result = client.getLLMConfig("text_embedding_demo").createTextEmbeddings(Arrays.asList("第一条", "第二条"));
        } finally {
            client.close();
        }

        assertEquals(1, embeddingRequests.get());
        assertEquals("POST", requestMethod);
        assertEquals("/api/v1/llm_configs/fs-test/42/text_embeddings", requestPath);
        assertEquals("test-token", authorization);
        assertEquals("dGVzdC11c2VyOnRlc3QtcGFzc3dvcmQ=", auth);
        assertEquals(Arrays.asList("第一条", "第二条"), inputs);
        assertEquals(Arrays.asList(Arrays.asList(0.25f, -0.5f), Arrays.asList(0.5f, 0.75f)), result);
    }

    private void serveJson(String path, String json) {
        server.createContext(path, exchange -> {
            byte[] body = json.getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().set("Content-Type", "application/json");
            exchange.sendResponseHeaders(200, body.length);
            exchange.getResponseBody().write(body);
            exchange.close();
        });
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
    public void rejectsNullBeforeSendingRequest() throws IOException {
        try {
            config.createTextEmbeddings(Arrays.asList("文本", null));
            fail("Expected an IllegalArgumentException");
        } catch (IllegalArgumentException e) {
            assertEquals("Input text at index 1 is null", e.getMessage());
            assertEquals(Collections.emptyList(), inputs);
        }
    }

    @Test
    public void reportsHttpErrorWithRequestIdAndMessage() {
        status = 403;
        response = "{\"code\":\"ERROR\",\"request_id\":\"test-42\",\"message\":\"Provider detail: access denied.\"}";
        IOException error = embeddingError(Collections.singletonList("文本"));

        assertEquals("FeatureDB embedding request failed (HTTP 403, code ERROR, request ID test-42)"
                + ": Provider detail: access denied.", error.getMessage());
    }

    @Test
    public void reportsBusinessFailureInSuccessfulHttpResponse() {
        status = 200;
        response = "{\"code\":\"RATE_LIMITED\",\"request_id\":\"test-43\",\"message\":\"请稍后重试。\"}";
        IOException error = embeddingError(Collections.singletonList("文本"));

        assertEquals("FeatureDB embedding request failed (HTTP 200, code RATE_LIMITED, request ID test-43)"
                + ": 请稍后重试。", error.getMessage());
    }

    @Test
    public void reportsNonJsonGatewayError() {
        status = 502;
        response = "<html>\n<h1>502 Bad Gateway</h1></html>";
        IOException error = embeddingError(Collections.singletonList("文本"));

        assertEquals("FeatureDB embedding request failed (HTTP 502, code unavailable, request ID unavailable)"
                + ": <html> <h1>502 Bad Gateway</h1></html>", error.getMessage());
    }

    @Test
    public void reportsHtmlReturnedWithSuccessfulHttpStatus() {
        status = 200;
        response = "<html><h1>Gateway unavailable</h1></html>";
        IOException error = embeddingError(Collections.singletonList("文本"));

        assertEquals("Unable to decode FeatureDB embedding response (HTTP 200)"
                + ": <html><h1>Gateway unavailable</h1></html>", error.getMessage());
    }

    @Test
    public void reportsBracketPrefixedPlainTextError() {
        status = 200;
        for (String contentType : Arrays.asList(null, "text/plain; charset=utf-8")) {
            responseType = contentType;
            for (String label : Arrays.asList("[upstream]", "[503]", "[12:30:46]")) {
                response = label + " request timed out";
                IOException error = embeddingError(Collections.singletonList("文本"));

                assertEquals("Unable to decode FeatureDB embedding response (HTTP 200)"
                        + ": " + response, error.getMessage());
            }
        }
    }

    @Test
    public void doesNotIncludeAJsonStringAsRawDiagnostic() {
        status = 502;
        responseType = "text/plain";
        response = "\"unrelated provider payload "
                + String.join("", Collections.nCopies(5000, "x")) + "\"";
        IOException error = embeddingError(Collections.singletonList("文本"));

        assertEquals("FeatureDB embedding request failed (HTTP 502, code unavailable, request ID unavailable)",
                error.getMessage());
    }

    @Test
    public void keepsStructuredDiagnosticsFromAnOversizedError() {
        response = "{\"code\":\"UPSTREAM_ERROR\",\"request_id\":\"test-44\",\"message\":\"Gateway timed out.\","
                + "\"unrelated\":\"private diagnostic "
                + String.join("", Collections.nCopies(5000, "x")) + "\"}";
        for (int responseStatus : Arrays.asList(200, 502)) {
            status = responseStatus;
            IOException error = embeddingError(Collections.singletonList("文本"));

            assertEquals("FeatureDB embedding request failed (HTTP " + responseStatus
                    + ", code UPSTREAM_ERROR, request ID test-44): Gateway timed out.", error.getMessage());
        }
    }

    @Test
    public void keepsMetadataWhenABusinessMessageExceedsThePreview() {
        status = 200;
        response = "{\"code\":\"UPSTREAM_ERROR\",\"request_id\":\"test-46\",\"message\":\""
                + String.join("", Collections.nCopies(5000, "x")) + "\"}";
        IOException error = embeddingError(Collections.singletonList("文本"));

        assertEquals("FeatureDB embedding request failed (HTTP 200, code UPSTREAM_ERROR, request ID test-46)",
                error.getMessage());
    }

    @Test
    public void stopsBeforeParsingErrorDataWhenCodeFollowsThePreview() {
        status = 200;
        response = "{\"request_id\":\"test-47\",\"message\":\""
                + String.join("", Collections.nCopies(5000, "x"))
                + "\",\"code\":\"RATE_LIMITED\",\"data\":\"unavailable\"}";
        IOException error = embeddingError(Collections.singletonList("文本"));

        assertEquals("FeatureDB embedding request failed (HTTP 200, code RATE_LIMITED, request ID test-47)",
                error.getMessage());
    }

    @Test
    public void keepsIOExceptionForBadUnicodeInErrorBody() {
        response = "{\"code\":\"ERROR\",\"request_id\":\"test-45\",\"message\":\"invalid escape "
                + '\\' + "uZZZZ\"}";
        for (int responseStatus : Arrays.asList(200, 502)) {
            status = responseStatus;
            IOException error = embeddingError(Collections.singletonList("文本"));

            assertEquals("FeatureDB embedding request failed (HTTP " + responseStatus
                    + ", code ERROR, request ID test-45)", error.getMessage());
        }
    }

    @Test
    public void clearsCredentialsAndLimitsErrorDetail() {
        status = 502;
        char[] padding = new char[6000];
        Arrays.fill(padding, 'x');
        response = "Gateway failure.\r\nAuthorization: Token header-secret, signature=header-signature\r\n"
                + "auth=test-signature; "
                + "api_key=\"model key with spaces\"; client_secret=scratch-client; "
                + "refresh_token=scratch-refresh; id_token=scratch-id; "
                + "OPENAI_API_KEY=scratch-provider; AWS_SESSION_TOKEN=scratch-session; "
                + "AWS_SECRET_ACCESS_KEY=scratch-secret-access; "
                + "token echoed as test-token. "
                + new String(padding) + " unbounded-tail";
        String message = embeddingError(Collections.singletonList("文本")).getMessage();

        assertTrue(message.contains("Gateway failure. Authorization: [redacted] auth=[redacted]; "
                + "api_key=[redacted]; client_secret=[redacted]; refresh_token=[redacted]; "
                + "id_token=[redacted]; OPENAI_API_KEY=[redacted]; AWS_SESSION_TOKEN=[redacted]; "
                + "AWS_SECRET_ACCESS_KEY=[redacted]; "
                + "token echoed as [redacted]."));
        assertTrue(message.endsWith("... (truncated)"));
        assertFalse(message.contains("header-secret"));
        assertFalse(message.contains("header-signature"));
        assertFalse(message.contains("test-signature"));
        assertFalse(message.contains("model key with spaces"));
        assertFalse(message.contains("test-token"));
        assertFalse(message.contains("scratch-client") || message.contains("scratch-refresh") || message.contains("scratch-id"));
        assertFalse(message.contains("scratch-provider") || message.contains("scratch-session"));
        assertFalse(message.contains("scratch-secret-access"));
        assertFalse(message.contains("unbounded-tail"));
        assertFalse(message.contains("\r") || message.contains("\n"));
    }

    @Test
    public void redactsHtmlQuotedCredentialsWithoutChangingTheSurroundingText() {
        status = 502;
        response = "<p>api_key=&quot;placeholder one&#34;; password=&#x27;placeholder two&apos;</p>"
                + "<p>client_secret=\"placeholder three &quot; still private\"</p>";
        IOException error = embeddingError(Collections.singletonList("文本"));

        assertEquals("FeatureDB embedding request failed (HTTP 502, code unavailable, request ID unavailable)"
                + ": <p>api_key=[redacted]; password=[redacted]</p><p>client_secret=[redacted]</p>", error.getMessage());
    }

    @Test
    public void redactsUnterminatedQuotedCredentialWithEscapes() {
        status = 502;
        response = "Gateway failure. api_key=\"private placeholder "
                + String.join("", Collections.nCopies(1800, "\\x")) + '\\';
        IOException error = embeddingError(Collections.singletonList("文本"));

        assertEquals("FeatureDB embedding request failed (HTTP 502, code unavailable, request ID unavailable)"
                + ": Gateway failure. api_key=[redacted]", error.getMessage());
    }

    @Test
    public void rejectsVectorsWithInconsistentDimensions() {
        status = 200;
        response = "{\"code\":\"OK\",\"data\":{\"embeddings\":[[0.1,0.2],[0.3]]}}";
        IOException error = embeddingError(Arrays.asList("第一条", "第二条"));

        assertEquals("FeatureDB embedding 2 has dimension 1, expected 2", error.getMessage());
    }

    private IOException embeddingError(List<String> texts) {
        try {
            config.createTextEmbeddings(texts);
        } catch (IOException e) {
            return e;
        }
        throw new AssertionError("Expected an IOException");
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
