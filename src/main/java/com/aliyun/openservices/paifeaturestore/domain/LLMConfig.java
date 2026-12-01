package com.aliyun.openservices.paifeaturestore.domain;

import com.google.gson.Gson;
import com.google.gson.JsonParseException;
import com.google.gson.stream.JsonReader;
import com.google.gson.stream.JsonToken;
import com.google.gson.stream.MalformedJsonException;
import okhttp3.HttpUrl;
import okhttp3.MediaType;
import okhttp3.OkHttpClient;
import okhttp3.Protocol;
import okhttp3.Request;
import okhttp3.RequestBody;
import okhttp3.Response;
import okhttp3.ResponseBody;

import java.io.EOFException;
import java.io.IOException;
import java.io.StringReader;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/** A registered FeatureStore model configuration that can generate embeddings through FeatureDB. */
public final class LLMConfig {
    private static final Gson GSON = new Gson();
    private static final MediaType JSON = MediaType.get("application/json; charset=utf-8");
    private static final int ERROR_PREVIEW_LIMIT = 4096;
    private static final int ERROR_DETAIL_LIMIT = 512;
    private static final Pattern CREDENTIAL_FIELD = Pattern.compile(
            "(?i)(?<![a-z0-9])(authorization|auth|api[ _-]?key|access[-_]?key[-_]?secret|"
                    + "secret[-_]?access[-_]?key|client[-_]?secret|(?:(?:access|security|refresh|id|session)[-_]?)?token|"
                    + "password|secret)[\"']?\\s*[:=]\\s*");
    private static final Pattern UNQUOTED_CREDENTIAL = Pattern.compile(
            "(?i)(?:(?:bearer|basic)\\s+)?[^\\s,;}&<>\"']+");
    private static final Pattern HTML_QUOTE = Pattern.compile(
            "(?i)&(?:amp;)*(?:(quot|#0*34|#x0*22)|apos|#0*39|#x0*27);");
    private static final Pattern CONTROL_CHARACTERS = Pattern.compile("[\\p{Cc}\\p{Zl}\\p{Zp}]+");
    private static final Pattern TEXT_LABEL = Pattern.compile("^\\[[^\\[\\]\"{},\\p{Cntrl}]+\\]\\s+\\S");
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
    private final HttpUrl textEmbeddingsUrl;
    private final String token;
    private final String signature;

    public LLMConfig(String llmConfigId, String name, String model, String modelType,
                     String instanceId, String address, String token, String signature) {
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
        this.llmConfigId = llmConfigId;
        this.name = name;
        this.model = model;
        this.modelType = modelType;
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

    /** Sends all input texts in one request and returns their vectors in input order. */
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

        String json = GSON.toJson(Collections.singletonMap("input", texts));
        Request request = new Request.Builder()
                .url(textEmbeddingsUrl)
                .header("Authorization", token)
                .header("Auth", signature)
                .post(RequestBody.create(JSON, json))
                .build();
        try (Response response = HTTP.newCall(request).execute()) {
            ResponseBody body = response.body();
            String preview = body == null ? "" : response.peekBody(ERROR_PREVIEW_LIMIT).string();
            MediaType responseType = body == null ? null : body.contentType();
            EmbeddingError error = parseError(preview, response.isSuccessful());
            if (!response.isSuccessful() || (error.code != null && !"OK".equals(error.code))) {
                throw embeddingFailure(response.code(), error, rawDiagnostic(responseType, preview));
            }

            EmbeddingData data;
            try {
                data = body == null ? null : readEmbeddingData(body, error);
            } catch (JsonParseException | IllegalStateException | NumberFormatException
                     | MalformedJsonException | EOFException e) {
                throw new IOException(withDetail("Unable to decode FeatureDB embedding response (HTTP "
                        + response.code() + ")", rawDiagnostic(responseType, preview)));
            }
            if (!"OK".equals(error.code)) {
                throw embeddingFailure(response.code(), error, rawDiagnostic(responseType, preview));
            }
            if (data == null || data.embeddings == null || data.embeddings.size() != texts.size()) {
                throw new IOException("FeatureDB returned an unexpected number of embeddings");
            }
            int expectedDimension = 0;
            for (int i = 0; i < data.embeddings.size(); i++) {
                List<Float> vector = data.embeddings.get(i);
                if (vector == null || vector.isEmpty()) {
                    throw new IOException("FeatureDB returned an empty embedding");
                }
                if (i == 0) {
                    expectedDimension = vector.size();
                } else if (vector.size() != expectedDimension) {
                    throw new IOException("FeatureDB embedding " + (i + 1) + " has dimension " + vector.size()
                            + ", expected " + expectedDimension);
                }
                if (vector.stream().anyMatch(value -> value == null || !Float.isFinite(value))) {
                    throw new IOException("FeatureDB returned an invalid embedding coordinate");
                }
            }
            return data.embeddings;
        }
    }

    private static EmbeddingData readEmbeddingData(ResponseBody body, EmbeddingError error) throws IOException {
        JsonReader reader = new JsonReader(body.charStream());
        JsonToken root = reader.peek();
        if (root == JsonToken.NULL || root == JsonToken.END_DOCUMENT) {
            return null;
        }
        if (root != JsonToken.BEGIN_OBJECT) {
            throw new JsonParseException("Expected an embedding response object");
        }
        EmbeddingData data = null;
        reader.beginObject();
        while (reader.hasNext()) {
            String field = reader.nextName();
            if ("code".equals(field) && (reader.peek() == JsonToken.STRING || reader.peek() == JsonToken.NUMBER)) {
                error.code = reader.nextString();
                if (!"OK".equals(error.code)) {
                    return null;
                }
            } else if ("data".equals(field)) {
                data = GSON.fromJson(reader, EmbeddingData.class);
            } else {
                reader.skipValue();
            }
        }
        reader.endObject();
        if (reader.peek() != JsonToken.END_DOCUMENT) {
            throw new JsonParseException("Unexpected content after the embedding response");
        }
        return data;
    }

    private static EmbeddingError parseError(String preview, boolean successfulHttp) {
        EmbeddingError error = new EmbeddingError();
        try (JsonReader reader = new JsonReader(new StringReader(preview))) {
            if (reader.peek() != JsonToken.BEGIN_OBJECT) {
                return error;
            }
            reader.beginObject();
            while (reader.hasNext()) {
                String field = reader.nextName();
                JsonToken valueType = reader.peek();
                if (valueType != JsonToken.STRING && valueType != JsonToken.NUMBER) {
                    reader.skipValue();
                    continue;
                }
                switch (field) {
                    case "code":
                        error.code = reader.nextString();
                        if (successfulHttp && "OK".equals(error.code)) {
                            return error;
                        }
                        break;
                    case "request_id":
                        error.requestId = reader.nextString();
                        break;
                    case "message":
                        error.message = reader.nextString();
                        break;
                    default:
                        reader.skipValue();
                }
            }
        } catch (IOException | IllegalStateException | NumberFormatException ignored) {
            // The preview can end mid-object. Keep the diagnostic fields already read.
        }
        return error;
    }

    private static String rawDiagnostic(MediaType contentType, String preview) {
        String text = preview.trim();
        boolean declaredJson = contentType != null
                && ("json".equals(contentType.subtype()) || contentType.subtype().endsWith("+json"));
        if (declaredJson || text.startsWith("{") || text.startsWith("\"")) {
            return "";
        }
        if (text.startsWith("[") && ((contentType != null && !"text".equals(contentType.type()))
                || !TEXT_LABEL.matcher(text).find())) {
            return "";
        }
        return text;
    }

    private IOException embeddingFailure(int status, EmbeddingError error, String rawError) {
        String summary = "FeatureDB embedding request failed (HTTP " + status
                + ", code " + diagnosticId(error.code)
                + ", request ID " + diagnosticId(error.requestId) + ")";
        String detail = error.message == null || error.message.trim().isEmpty() ? rawError : error.message;
        return new IOException(withDetail(summary, detail));
    }

    private String withDetail(String summary, String detail) {
        if (detail == null) {
            return summary;
        }
        String preview = detail.length() > ERROR_PREVIEW_LIMIT ? detail.substring(0, ERROR_PREVIEW_LIMIT) : detail;
        String cleaned = redactCredentialFields(preview);
        cleaned = cleaned.replace(token, "[redacted]").replace(signature, "[redacted]");
        cleaned = CONTROL_CHARACTERS.matcher(cleaned).replaceAll(" ").trim();
        if (cleaned.codePointCount(0, cleaned.length()) > ERROR_DETAIL_LIMIT) {
            cleaned = cleaned.substring(0, cleaned.offsetByCodePoints(0, ERROR_DETAIL_LIMIT)) + "... (truncated)";
        }
        return cleaned.isEmpty() ? summary : summary + ": " + cleaned;
    }

    private static String redactCredentialFields(String text) {
        Matcher field = CREDENTIAL_FIELD.matcher(text);
        Matcher unquoted = UNQUOTED_CREDENTIAL.matcher(text);
        Matcher htmlQuote = HTML_QUOTE.matcher(text);
        StringBuilder redacted = new StringBuilder(text.length());
        int offset = 0;
        while (field.find(offset) && field.end() < text.length()) {
            int start = field.end();
            redacted.append(text, offset, start);
            offset = start;
            char quote = text.charAt(start);
            if (quote == '"' || quote == '\'') {
                offset++;
                while (offset < text.length()) {
                    char character = text.charAt(offset++);
                    if (character == quote) {
                        break;
                    }
                    if (character == '\\' && offset < text.length()) {
                        offset++;
                    }
                }
            } else if (htmlQuote.region(start, text.length()).lookingAt()) {
                boolean doubleQuote = htmlQuote.group(1) != null;
                offset = text.length();
                while (htmlQuote.find()) {
                    if ((htmlQuote.group(1) != null) == doubleQuote) {
                        offset = htmlQuote.end();
                        break;
                    }
                }
            } else if ("authorization".equalsIgnoreCase(field.group(1)) || quote == '&' || quote == '<') {
                while (offset < text.length() && text.charAt(offset) != '\r' && text.charAt(offset) != '\n') {
                    offset++;
                }
            } else if (unquoted.region(start, text.length()).lookingAt()) {
                offset = unquoted.end();
            }
            if (offset > start) {
                redacted.append("[redacted]");
            }
        }
        return redacted.append(text, offset, text.length()).toString();
    }

    private String diagnosticId(String value) {
        if (value == null || value.equals(token) || value.equals(signature) || !value.matches("[a-zA-Z0-9_-]{1,80}")) {
            return "unavailable";
        }
        return value;
    }

    private static class EmbeddingError {
        String code;
        String requestId;
        String message;
    }

    private static class EmbeddingData {
        List<List<Float>> embeddings;
    }
}
