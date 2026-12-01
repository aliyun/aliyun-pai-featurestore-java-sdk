package com.aliyun.openservices.paifeaturestore.domain;

import com.google.gson.Gson;
import com.google.gson.JsonParseException;
import com.google.gson.annotations.SerializedName;
import okhttp3.HttpUrl;
import okhttp3.MediaType;
import okhttp3.OkHttpClient;
import okhttp3.Protocol;
import okhttp3.Request;
import okhttp3.RequestBody;
import okhttp3.Response;
import okhttp3.ResponseBody;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.TimeUnit;

/** A registered FeatureStore model configuration that can generate embeddings through FeatureDB. */
public final class LLMConfig {
    private static final Gson GSON = new Gson();
    private static final MediaType JSON = MediaType.get("application/json; charset=utf-8");
    private static final OkHttpClient HTTP = new OkHttpClient.Builder()
            // Avoid the non-daemon HTTP/2 reader in OkHttp 3.14 keeping command-line callers alive.
            .protocols(Collections.singletonList(Protocol.HTTP_1_1))
            .callTimeout(60, TimeUnit.SECONDS)
            .readTimeout(60, TimeUnit.SECONDS)
            .followRedirects(false)
            .followSslRedirects(false)
            .retryOnConnectionFailure(false)
            .build();

    private final String llmConfigId;
    private final String name;
    private final String model;
    private final String modelType;
    private final Integer batchSize;
    private final HttpUrl textEmbeddingsUrl;
    private final String token;
    private final String signature;

    public LLMConfig(String llmConfigId, String name, String model, String modelType, Integer batchSize,
                     String instanceId, String address, String token, String signature, boolean usePublicAddress) {
        HttpUrl baseUrl = address == null ? null : HttpUrl.parse(address);
        if (baseUrl == null || token == null || token.isEmpty() || "null".equals(token)) {
            throw new IllegalStateException("FeatureDB endpoint or token is missing for LLM configuration " + name);
        }
        if (instanceId == null || instanceId.isEmpty() || llmConfigId == null || llmConfigId.isEmpty()) {
            throw new IllegalStateException("FeatureStore instance or LLM configuration ID is missing for " + name);
        }
        if (signature == null || signature.isEmpty()) {
            throw new IllegalStateException("FeatureDB credentials are required for LLM configuration " + name);
        }
        // Public datasource metadata can advertise HTTP. Use TLS for the authenticated request.
        if (usePublicAddress) {
            baseUrl = baseUrl.newBuilder().scheme("https").build();
        }
        this.llmConfigId = llmConfigId;
        this.name = name;
        this.model = model;
        this.modelType = modelType;
        this.batchSize = batchSize;
        this.textEmbeddingsUrl = baseUrl.newBuilder()
                .addPathSegments("api/v1/llm_configs")
                .addPathSegment(instanceId)
                .addPathSegment(llmConfigId)
                .addPathSegment("text_embeddings")
                .build();
        this.token = token;
        this.signature = signature;
    }

    public String getLLMConfigId() {
        return llmConfigId;
    }

    public String getName() {
        return name;
    }

    public String getModel() {
        return model;
    }

    public String getModelType() {
        return modelType;
    }

    /** Returns one vector per input text, in input order. */
    public List<List<Float>> createTextEmbeddings(List<String> input) throws IOException {
        if (!"TEXT_EMBEDDING".equals(modelType)) {
            throw new IllegalStateException("LLM configuration " + name + " must be of type TEXT_EMBEDDING");
        }
        if (input == null || input.isEmpty()) {
            throw new IllegalArgumentException("At least one input text is required");
        }
        List<String> texts = new ArrayList<>(input);
        int index = texts.indexOf(null);
        if (index >= 0) {
            throw new IllegalArgumentException("Input text at index " + index + " is null");
        }
        if (batchSize == null || batchSize <= 0 || texts.size() <= batchSize) {
            return requestEmbeddings(texts);
        }
        List<List<Float>> embeddings = new ArrayList<>(texts.size());
        for (int start = 0; start < texts.size(); ) {
            int end = start + Math.min(batchSize, texts.size() - start);
            embeddings.addAll(requestEmbeddings(texts.subList(start, end)));
            start = end;
        }
        return embeddings;
    }

    private List<List<Float>> requestEmbeddings(List<String> texts) throws IOException {
        String json = GSON.toJson(Collections.singletonMap("input", texts));
        Request request = new Request.Builder()
                .url(textEmbeddingsUrl)
                .header("Authorization", token)
                .header("Auth", signature)
                .post(RequestBody.create(JSON, json))
                .build();
        try (Response response = HTTP.newCall(request).execute()) {
            ResponseBody body = response.body();
            EmbeddingResponse result;
            try {
                result = body == null ? null : GSON.fromJson(body.charStream(), EmbeddingResponse.class);
            } catch (JsonParseException | NumberFormatException e) {
                throw new IOException("Unable to decode FeatureDB embedding response (HTTP " + response.code() + ")");
            }
            if (!response.isSuccessful() || result == null || !"OK".equals(result.code)) {
                throw new IOException("FeatureDB embedding request failed (HTTP " + response.code()
                        + ", code " + diagnosticId(result == null ? null : result.code)
                        + ", request ID " + diagnosticId(result == null ? null : result.requestId) + ")");
            }
            if (result.data == null || result.data.embeddings == null || result.data.embeddings.size() != texts.size()) {
                throw new IOException("FeatureDB returned an unexpected number of embeddings");
            }
            for (List<Float> vector : result.data.embeddings) {
                if (vector == null || vector.isEmpty()) {
                    throw new IOException("FeatureDB returned an empty embedding");
                }
                if (vector.stream().anyMatch(value -> value == null || !Float.isFinite(value))) {
                    throw new IOException("FeatureDB returned an invalid embedding coordinate");
                }
            }
            return result.data.embeddings;
        }
    }

    private static String diagnosticId(String value) {
        return value != null && value.matches("[a-zA-Z0-9_-]{1,80}") ? value : "unavailable";
    }

    private static class EmbeddingResponse {
        String code;
        @SerializedName("request_id")
        String requestId;
        EmbeddingData data;
    }

    private static class EmbeddingData {
        List<List<Float>> embeddings;
    }
}
