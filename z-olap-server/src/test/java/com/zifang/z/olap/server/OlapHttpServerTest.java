package com.zifang.z.olap.server;

import com.zifang.z.olap.Olap;
import com.zifang.z.olap.OlapDb;
import com.zifang.z.olap.protocol.Json;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.InputStream;
import java.io.OutputStream;
import java.net.HttpURLConnection;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class OlapHttpServerTest {

    private Olap db;
    private com.sun.net.httpserver.HttpServer server;
    private String base;

    @BeforeEach
    void setUp() throws Exception {
        db = OlapDb.inMemory();
        OlapHttpServer http = new OlapHttpServer(db, "/tmp/zolap-test", "1.0.0", System.currentTimeMillis() - 1000);
        server = http.start("127.0.0.1", 0);
        base = "http://127.0.0.1:" + http.port();
    }

    @AfterEach
    void tearDown() {
        if (server != null) server.stop(0);
        if (db != null) db.close();
    }

    @Test
    void health_and_instance_report_live_stats() throws Exception {
        Map<String, Object> health = call("GET", "/health", null);
        assertEquals("ok", health.get("status"));
        assertEquals("1.0.0", health.get("version"));

        Map<String, Object> inst = call("GET", "/__instance", null);
        assertEquals("ok", inst.get("status"));
        assertEquals("/tmp/zolap-test", inst.get("data_dir"));
        assertTrue(((Number) inst.get("port")).intValue() > 0);
        assertTrue(((Number) inst.get("uptime_ms")).longValue() >= 500);
    }

    @Test
    void metrics_endpoint_exposes_prometheus_text() throws Exception {
        HttpURLConnection c = (HttpURLConnection) new URL(base + "/metrics").openConnection();
        assertEquals(200, c.getResponseCode());
        assertTrue(c.getContentType().startsWith("text/plain"));
        String text = new String(c.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
        c.disconnect();
        assertTrue(text.contains("# TYPE z_olap_tables gauge"), text);
        assertTrue(text.contains("# TYPE z_olap_queries_total counter"), text);
        assertTrue(text.contains("z_olap_queries_total 0"), text);
        assertEquals(405, status("PUT", "/metrics", null));
        // 405 也计入 HTTP 指标，且按方法/状态码分桶
        HttpURLConnection again = (HttpURLConnection) new URL(base + "/metrics").openConnection();
        assertEquals(200, again.getResponseCode());
        String updated = new String(again.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
        again.disconnect();
        assertTrue(updated.contains("z_olap_http_requests_by_method_status_total{method=\"PUT\",code=\"405\"} 1"),
                updated);
        assertTrue(updated.contains("z_olap_http_errors_total 1"), updated);
    }

    @Test
    void bearer_token_auth_guards_everything_but_health() throws Exception {
        Olap authDb = OlapDb.inMemory();
        OlapHttpServer http = new OlapHttpServer(authDb, "/tmp/zolap-auth", "1.0.0",
                System.currentTimeMillis(), "s3cret", OlapHttpServer.DEFAULT_MAX_BODY_BYTES);
        com.sun.net.httpserver.HttpServer authServer = http.start("127.0.0.1", 0);
        String authBase = "http://127.0.0.1:" + http.port();
        try {
            HttpURLConnection health = (HttpURLConnection) new URL(authBase + "/health").openConnection();
            assertEquals(200, health.getResponseCode());
            health.disconnect();

            HttpURLConnection noToken = (HttpURLConnection) new URL(authBase + "/tables").openConnection();
            assertEquals(401, noToken.getResponseCode());
            assertEquals("Bearer", noToken.getHeaderField("WWW-Authenticate"));
            noToken.disconnect();

            HttpURLConnection badToken = (HttpURLConnection) new URL(authBase + "/tables").openConnection();
            badToken.setRequestProperty("Authorization", "Bearer wrong");
            assertEquals(401, badToken.getResponseCode());
            badToken.disconnect();

            HttpURLConnection good = (HttpURLConnection) new URL(authBase + "/tables").openConnection();
            good.setRequestProperty("Authorization", "Bearer s3cret");
            assertEquals(200, good.getResponseCode());
            good.disconnect();
        } finally {
            authServer.stop(0);
            authDb.close();
        }
    }

    @Test
    void oversized_request_body_is_rejected_with_413() throws Exception {
        Olap smallDb = OlapDb.inMemory();
        OlapHttpServer http = new OlapHttpServer(smallDb, "/tmp/zolap-small", "1.0.0",
                System.currentTimeMillis(), null, 32);
        com.sun.net.httpserver.HttpServer smallServer = http.start("127.0.0.1", 0);
        try {
            HttpURLConnection c = (HttpURLConnection) new URL("http://127.0.0.1:" + http.port() + "/query")
                    .openConnection();
            c.setRequestMethod("POST");
            c.setDoOutput(true);
            byte[] body = ("{\"sql\":\"" + "x".repeat(200) + "\"}").getBytes(StandardCharsets.UTF_8);
            c.setFixedLengthStreamingMode(body.length);
            try (OutputStream os = c.getOutputStream()) {
                os.write(body);
            }
            assertEquals(413, c.getResponseCode());
            c.disconnect();
        } finally {
            smallServer.stop(0);
            smallDb.close();
        }
    }

    @Test
    void table_names_with_special_characters_are_single_decoded() throws Exception {
        Map<String, Object> schema = new LinkedHashMap<>();
        schema.put("name", "a+b%20c");
        schema.put("columns", List.of(Map.of("name", "k", "type", "STRING", "nullable", false)));
        call("POST", "/tables", schema);
        Map<String, Object> got = call("GET", "/tables/a%2Bb%2520c", null);
        assertEquals("a+b%20c", ((Map<?, ?>) got.get("schema")).get("name"));
    }

    @Test
    void create_table_write_query_and_stats() throws Exception {
        Map<String, Object> schema = new LinkedHashMap<>();
        schema.put("name", "kv");
        schema.put("columns", List.of(
                Map.of("name", "k", "type", "STRING", "nullable", false),
                Map.of("name", "v", "type", "LONG")));
        call("POST", "/tables", schema);

        Map<String, Object> append = call("POST", "/tables/kv/rows",
                Map.of("rows", List.of(Map.of("k", "a", "v", 1L), Map.of("k", "b", "v", 2L))));
        assertEquals(2, ((Number) append.get("appended")).intValue());

        Map<String, Object> query = call("POST", "/query", Map.of("sql", "SELECT k, v FROM kv ORDER BY v DESC"));
        assertEquals(List.of("k", "v"), query.get("columns"));
        assertEquals(2, ((Number) query.get("row_count")).intValue());
        List<?> rows = (List<?>) query.get("rows");
        assertEquals(List.of("b", 2L), rows.get(0));

        Map<String, Object> stats = call("GET", "/stats", null);
        assertEquals(1, ((Number) stats.get("tables")).intValue());
        assertEquals(2, ((Number) stats.get("rows")).longValue());

        call("POST", "/flush", Map.of());
        Map<String, Object> compact = call("POST", "/tables/kv/compact", Map.of());
        assertEquals(Boolean.TRUE, compact.get("compacted"));

        Map<String, Object> retention = call("POST", "/tables/kv/retention", Map.of("cutoff_millis", 10L));
        assertEquals(1, ((Number) retention.get("removed_partitions")).intValue());

        call("DELETE", "/tables/kv", null);
        Map<String, Object> list = call("GET", "/tables", null);
        assertEquals(List.of(), list.get("tables"));
    }

    @Test
    void errors_map_to_expected_status_codes() throws Exception {
        assertEquals(404, status("GET", "/tables/missing", null));
        assertEquals(404, status("GET", "/nope", null));
        assertEquals(405, status("PUT", "/health", null));
        Map<String, Object> err = call("POST", "/query", Map.of("sql", "SELECT * FROM missing"));
        assertTrue(String.valueOf(err.get("error")).contains("表不存在"));
    }

    @SuppressWarnings("unchecked")
    private Map<String, Object> call(String method, String path, Object body) throws Exception {
        HttpURLConnection c = (HttpURLConnection) new URL(base + path).openConnection();
        c.setRequestMethod(method);
        if (body != null) {
            c.setDoOutput(true);
            c.setRequestProperty("Content-Type", "application/json; charset=utf-8");
            try (OutputStream os = c.getOutputStream()) {
                os.write(Json.encode(body).getBytes(StandardCharsets.UTF_8));
            }
        }
        int code = c.getResponseCode();
        InputStream in = code >= 400 ? c.getErrorStream() : c.getInputStream();
        String text = in == null ? "" : new String(in.readAllBytes(), StandardCharsets.UTF_8);
        c.disconnect();
        if (code >= 400) {
            Map<String, Object> err = new LinkedHashMap<>();
            err.put("status", code);
            if (!text.isEmpty()) err.putAll(Json.parseObject(text));
            return err;
        }
        return text.isEmpty() ? new LinkedHashMap<>() : Json.parseObject(text);
    }

    private int status(String method, String path, Object body) throws Exception {
        HttpURLConnection c = (HttpURLConnection) new URL(base + path).openConnection();
        c.setRequestMethod(method);
        if (body != null) {
            c.setDoOutput(true);
            try (OutputStream os = c.getOutputStream()) {
                os.write(Json.encode(body).getBytes(StandardCharsets.UTF_8));
            }
        }
        int code = c.getResponseCode();
        c.disconnect();
        return code;
    }
}
