package com.zifang.z.olap.client;

import com.zifang.z.olap.Olap;
import com.zifang.util.core.lang.StringUtil;
import com.zifang.z.olap.OlapDb;
import com.zifang.z.olap.OlapException;
import com.zifang.z.olap.OlapStats;
import com.zifang.z.olap.TableSchema;
import com.zifang.z.olap.protocol.Json;
import com.zifang.z.olap.protocol.OlapWire;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.HttpURLConnection;
import java.net.URI;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * z-olap 远程客户端：经 HTTP JSON 调用独立服务端。
 *
 * <p>实现 {@link Olap}，与嵌入式 {@link OlapDb} 的方法面一致，调用方无需区分本地/远程。
 */
public final class OlapClient implements Olap {
    private static final int DEFAULT_CONNECT_TIMEOUT_MS = 5000;
    private static final int DEFAULT_READ_TIMEOUT_MS = 60000;

    private final String baseUrl;
    private final int connectTimeoutMs;
    private final int readTimeoutMs;
    private final String authToken;
    private volatile boolean closed;

    public OlapClient(String baseUrl) {
        this(baseUrl, DEFAULT_CONNECT_TIMEOUT_MS, DEFAULT_READ_TIMEOUT_MS, null);
    }

    public OlapClient(String baseUrl, int connectTimeoutMs, int readTimeoutMs) {
        this(baseUrl, connectTimeoutMs, readTimeoutMs, null);
    }

    public OlapClient(String baseUrl, int connectTimeoutMs, int readTimeoutMs, String authToken) {
        if (baseUrl == null || baseUrl.trim().isEmpty()) {
            throw new IllegalArgumentException("baseUrl 不能为空");
        }
        String url = baseUrl.trim();
        this.baseUrl = url.endsWith("/") ? url.substring(0, url.length() - 1) : url;
        this.connectTimeoutMs = connectTimeoutMs;
        this.readTimeoutMs = readTimeoutMs;
        String token = StringUtil.trimToEmpty(authToken);
        this.authToken = token.isEmpty() ? null : token;
    }

    /** 工厂：返回指向 {@code http://host:port} 的客户端。 */
    public static OlapClient connect(String baseUrl) {
        return new OlapClient(baseUrl);
    }

    /** 探活。 */
    public Map<String, Object> health() {
        return getJson("/health", Map.class);
    }

    /** 实例自省。 */
    public Map<String, Object> instance() {
        return getJson("/__instance", Map.class);
    }

    // ------------------------------------------------------------ Olap

    @Override
    public void createTable(TableSchema schema) {
        ensureOpen();
        postJson("/tables", OlapWire.schemaToMap(schema));
    }

    @Override
    public void createTableIfNotExists(TableSchema schema) {
        ensureOpen();
        if (schema != null && !hasTable(schema.name())) {
            createTable(schema);
        }
    }

    @Override
    public void dropTable(String table) {
        ensureOpen();
        request("DELETE", "/tables/" + enc(table), null);
    }

    @Override
    @SuppressWarnings("unchecked")
    public List<String> tables() {
        ensureOpen();
        Map<String, Object> resp = getJson("/tables", Map.class);
        Object t = resp.get("tables");
        List<String> out = new ArrayList<>();
        if (t instanceof List<?> list) {
            for (Object o : list) out.add(String.valueOf(o));
        }
        return out;
    }

    @Override
    @SuppressWarnings("unchecked")
    public TableSchema tableSchema(String table) {
        ensureOpen();
        Map<String, Object> resp = getJson("/tables/" + enc(table), Map.class);
        Object schemaObj = resp.get("schema");
        if (!(schemaObj instanceof Map)) throw new OlapException("服务端响应缺少 schema");
        return OlapWire.schemaFromMap((Map<String, Object>) schemaObj);
    }

    @Override
    public boolean hasTable(String table) {
        ensureOpen();
        return tables().stream().anyMatch(t -> t.equalsIgnoreCase(StringUtil.trimToEmpty(table)));
    }

    @Override
    @SuppressWarnings("unchecked")
    public long count(String table) {
        ensureOpen();
        Map<String, Object> resp = getJson("/tables/" + enc(table), Map.class);
        Object v = resp.get("count");
        return v instanceof Number n ? n.longValue() : 0L;
    }

    @Override
    @SuppressWarnings("unchecked")
    public List<Long> partitions(String table) {
        ensureOpen();
        Map<String, Object> resp = getJson("/tables/" + enc(table), Map.class);
        List<Long> out = new ArrayList<>();
        Object p = resp.get("partitions");
        if (p instanceof List<?> list) {
            for (Object o : list) {
                if (o instanceof Number n) out.add(n.longValue());
            }
        }
        return out;
    }

    @Override
    public int append(String table, Map<String, Object> row) {
        if (row == null) throw new OlapException("行数据不能为空");
        return appendBatch(table, List.of(row));
    }

    @Override
    @SuppressWarnings("unchecked")
    public int appendBatch(String table, List<Map<String, Object>> rows) {
        ensureOpen();
        if (rows == null) throw new OlapException("行列表不能为空");
        if (rows.isEmpty()) return 0;
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("rows", new ArrayList<>(rows));
        Map<String, Object> resp = postJson("/tables/" + enc(table) + "/rows", body);
        Object v = resp.get("appended");
        return v instanceof Number n ? n.intValue() : 0;
    }

    @Override
    public void flush() {
        ensureOpen();
        postJson("/flush", new LinkedHashMap<>());
    }

    @Override
    public void compact(String table) {
        ensureOpen();
        postJson("/tables/" + enc(table) + "/compact", new LinkedHashMap<>());
    }

    @Override
    @SuppressWarnings("unchecked")
    public int deletePartitionsBefore(String table, long cutoffMillis) {
        ensureOpen();
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("cutoff_millis", cutoffMillis);
        Map<String, Object> resp = postJson("/tables/" + enc(table) + "/retention", body);
        Object v = resp.get("removed_partitions");
        return v instanceof Number n ? n.intValue() : 0;
    }

    @Override
    @SuppressWarnings("unchecked")
    public List<Map<String, Object>> query(String sql) {
        ensureOpen();
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("sql", sql);
        Map<String, Object> resp = postJson("/query", body);
        return OlapWire.rowsFromQueryResult(resp);
    }

    @Override
    @SuppressWarnings("unchecked")
    public OlapStats stats() {
        ensureOpen();
        return OlapWire.statsFromMap(getJson("/stats", Map.class));
    }

    @Override
    public void close() {
        closed = true;
    }

    private void ensureOpen() {
        if (closed) throw new OlapException("OlapClient 已关闭");
    }

    // ------------------------------------------------------------ HTTP

    private Map<String, Object> postJson(String path, Object body) {
        return requestForMap("POST", path, Json.encode(body));
    }

    @SuppressWarnings("unchecked")
    private <T> T getJson(String path, Class<T> type) {
        Object resp = request("GET", path, null);
        if (resp == null) return null;
        if (!type.isInstance(resp)) {
            throw new OlapException("服务端响应类型不符: 期望 " + type.getSimpleName());
        }
        return (T) resp;
    }

    @SuppressWarnings("unchecked")
    private Map<String, Object> requestForMap(String method, String path, String jsonBody) {
        Object resp = request(method, path, jsonBody);
        if (!(resp instanceof Map)) throw new OlapException("服务端响应必须是 JSON 对象");
        return (Map<String, Object>) resp;
    }

    private Object request(String method, String path, String jsonBody) {
        HttpURLConnection conn = null;
        try {
            URI uri = URI.create(baseUrl + path);
            conn = (HttpURLConnection) uri.toURL().openConnection();
            conn.setRequestMethod(method);
            conn.setConnectTimeout(connectTimeoutMs);
            conn.setReadTimeout(readTimeoutMs);
            conn.setRequestProperty("Accept", "application/json");
            if (authToken != null) {
                conn.setRequestProperty("Authorization", "Bearer " + authToken);
            }
            if (jsonBody != null) {
                byte[] bytes = jsonBody.getBytes(StandardCharsets.UTF_8);
                conn.setDoOutput(true);
                conn.setRequestProperty("Content-Type", "application/json; charset=utf-8");
                conn.setFixedLengthStreamingMode(bytes.length);
                try (OutputStream os = conn.getOutputStream()) {
                    os.write(bytes);
                }
            }
            int code = conn.getResponseCode();
            InputStream in = code >= 400 ? conn.getErrorStream() : conn.getInputStream();
            String text = in == null ? "" : new String(in.readAllBytes(), StandardCharsets.UTF_8);
            if (in != null) in.close();
            if (code >= 400) {
                throw new OlapException(errorMessage(code, text));
            }
            if (text.trim().isEmpty()) return null;
            return Json.parse(text);
        } catch (OlapException e) {
            throw e;
        } catch (IOException e) {
            throw new OlapException("z-olap 服务端调用失败: " + method + " " + path + " -> " + e.getMessage(), e);
        } finally {
            if (conn != null) conn.disconnect();
        }
    }

    @SuppressWarnings("unchecked")
    private static String errorMessage(int code, String body) {
        if (body != null && !body.trim().isEmpty()) {
            try {
                Object parsed = Json.parse(body);
                if (parsed instanceof Map) {
                    Object err = ((Map<String, Object>) parsed).get("error");
                    if (err != null) return "HTTP " + code + ": " + err;
                }
            } catch (RuntimeException ignored) {
            }
            return "HTTP " + code + ": " + body;
        }
        return "HTTP " + code;
    }

    private static String enc(String s) {
        if (s == null) return "";
        return URLEncoder.encode(s, StandardCharsets.UTF_8).replace("+", "%20");
    }
}
