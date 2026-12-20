package com.zifang.z.olap.server;

import com.sun.net.httpserver.HttpExchange;
import com.zifang.util.core.lang.StringUtil;
import com.sun.net.httpserver.HttpHandler;
import com.sun.net.httpserver.HttpServer;
import com.zifang.z.olap.Olap;
import com.zifang.z.olap.OlapException;
import com.zifang.z.olap.OlapStats;
import com.zifang.z.olap.TableSchema;
import com.zifang.z.olap.protocol.Json;
import com.zifang.z.olap.protocol.OlapWire;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

/**
 * z-olap HTTP JSON 服务端：把 {@link Olap} 暴露为 REST 面。
 *
 * <p>路由：
 * <ul>
 *   <li>{@code GET  /health}                    —— 存活探针</li>
 *   <li>{@code GET  /__instance}                —— 实例自省（version/port/uptime/data_dir/stats/内存）</li>
 *   <li>{@code GET  /tables}                    —— 表名列表</li>
 *   <li>{@code POST /tables}                    —— 建表（body = 表结构 JSON）</li>
 *   <li>{@code GET  /tables/{name}}             —— 表结构 / 行数 / 分区</li>
 *   <li>{@code DELETE /tables/{name}}           —— 删表</li>
 *   <li>{@code POST /tables/{name}/rows}        —— 写入（body = {"rows":[...]} 或单行对象）</li>
 *   <li>{@code POST /tables/{name}/compact}     —— 合并分区内多段</li>
 *   <li>{@code POST /tables/{name}/retention}   —— 删除分区（body = {"cutoff_millis": n}）</li>
 *   <li>{@code POST /flush}                     —— 全库落盘</li>
 *   <li>{@code POST /query}                     —— SQL 查询（body = {"sql": "..."}）</li>
 *   <li>{@code GET  /stats}                     —— 运行统计</li>
 *   <li>{@code GET  /metrics}                   —— Prometheus 文本格式指标</li>
 * </ul>
 * <p>配置了 {@code authToken} 时除 {@code /health} 外所有请求需带 {@code Authorization: Bearer <token>}。
 */
public final class OlapHttpServer {

    public static final long DEFAULT_MAX_BODY_BYTES = 32L * 1024 * 1024;
    public static final int DEFAULT_HTTP_THREADS = 8;
    private static final ThreadLocal<Integer> RESPONSE_STATUS = new ThreadLocal<>();

    private final Olap db;
    private final String dataDir;
    private final String version;
    private final long startedAtMillis;
    private final String authToken;
    private final long maxBodyBytes;
    private final int httpThreads;
    private final HttpMetrics httpMetrics = new HttpMetrics();
    private volatile ExecutorService executor;
    private volatile int boundPort = -1;

    public OlapHttpServer(Olap db, String dataDir, String version, long startedAtMillis) {
        this(db, dataDir, version, startedAtMillis, null, DEFAULT_MAX_BODY_BYTES, DEFAULT_HTTP_THREADS);
    }

    public OlapHttpServer(Olap db, String dataDir, String version, long startedAtMillis,
                          String authToken, long maxBodyBytes) {
        this(db, dataDir, version, startedAtMillis, authToken, maxBodyBytes, DEFAULT_HTTP_THREADS);
    }

    public OlapHttpServer(Olap db, String dataDir, String version, long startedAtMillis,
                          String authToken, long maxBodyBytes, int httpThreads) {
        if (db == null) throw new IllegalArgumentException("db 不能为空");
        if (maxBodyBytes <= 0) throw new IllegalArgumentException("maxBodyBytes 必须为正数");
        if (httpThreads <= 0) throw new IllegalArgumentException("httpThreads 必须为正数");
        this.db = db;
        this.dataDir = dataDir;
        this.version = version;
        this.startedAtMillis = startedAtMillis;
        String token = StringUtil.trimToEmpty(authToken);
        this.authToken = token.isEmpty() ? null : token;
        this.maxBodyBytes = maxBodyBytes;
        this.httpThreads = httpThreads;
    }

    /** 是否启用了 Bearer 鉴权。 */
    public boolean authEnabled() {
        return authToken != null;
    }

    /** 实际绑定的端口（0 让内核挑时也能报回来）。 */
    public int port() {
        return boundPort;
    }

    public HttpServer start(String host, int port) throws IOException {
        HttpServer server = HttpServer.create(new InetSocketAddress(host, port), 0);
        ExecutorService pool = Executors.newFixedThreadPool(httpThreads, r -> {
            Thread t = new Thread(r, "z-olap-http");
            t.setDaemon(true);
            return t;
        });
        this.executor = pool;
        server.setExecutor(pool);
        server.createContext("/", this::handle);
        server.start();
        this.boundPort = server.getAddress().getPort();
        return server;
    }

    /** 停止服务并释放 HTTP 工作线程池。 */
    public void stop(HttpServer server, int delaySeconds) {
        server.stop(delaySeconds);
        ExecutorService pool = executor;
        executor = null;
        if (pool != null) pool.shutdownNow();
    }

    private void handle(HttpExchange ex) throws IOException {
        long startNanos = System.nanoTime();
        httpMetrics.begin();
        String method = ex.getRequestMethod().toUpperCase(Locale.ROOT);
        RESPONSE_STATUS.remove();
        try {
            String path = ex.getRequestURI().getRawPath();
            if (path == null || path.isEmpty()) path = "/";
            if (path.length() > 1 && path.endsWith("/")) path = path.substring(0, path.length() - 1);
            if (!path.equals("/health") && !authorized(ex)) {
                ex.getResponseHeaders().set("WWW-Authenticate", "Bearer");
                sendError(ex, 401, "unauthorized");
                return;
            }
            route(ex, method, path);
        } catch (MethodNotAllowed e) {
            sendError(ex, 405, e.getMessage());
        } catch (PayloadTooLarge e) {
            sendError(ex, 413, e.getMessage());
        } catch (OlapException e) {
            sendError(ex, statusOf(e), e.getMessage());
        } catch (IllegalArgumentException e) {
            sendError(ex, 400, e.getMessage());
        } catch (Exception e) {
            sendError(ex, 500, "内部错误: " + e.getMessage());
        } finally {
            Integer status = RESPONSE_STATUS.get();
            RESPONSE_STATUS.remove();
            httpMetrics.end(method, status == null ? 500 : status, System.nanoTime() - startNanos);
            ex.close();
        }
    }

    private boolean authorized(HttpExchange ex) {
        if (authToken == null) return true;
        String header = ex.getRequestHeaders().getFirst("Authorization");
        if (header == null) return false;
        String prefix = "Bearer ";
        if (!header.regionMatches(true, 0, prefix, 0, prefix.length())) return false;
        String presented = header.substring(prefix.length()).trim();
        return java.security.MessageDigest.isEqual(
                presented.getBytes(StandardCharsets.UTF_8),
                authToken.getBytes(StandardCharsets.UTF_8));
    }

    private static int statusOf(OlapException e) {
        String m = e.getMessage();
        if (m != null && (m.contains("表不存在") || m.contains("表已存在"))) {
            return m.contains("表不存在") ? 404 : 409;
        }
        return 400;
    }

    private void route(HttpExchange ex, String method, String path) throws IOException {
        if (path.equals("/health")) {
            requireMethod(method, "GET");
            Map<String, Object> out = new LinkedHashMap<>();
            out.put("status", "ok");
            out.put("version", version);
            json(ex, 200, out);
            return;
        }
        if (path.equals("/__instance")) {
            requireMethod(method, "GET");
            json(ex, 200, instanceInfo());
            return;
        }
        if (path.equals("/stats")) {
            requireMethod(method, "GET");
            json(ex, 200, OlapWire.statsToMap(db.stats()));
            return;
        }
        if (path.equals("/metrics")) {
            requireMethod(method, "GET");
            text(ex, 200, "text/plain; version=0.0.4; charset=utf-8",
                    PrometheusMetrics.render(db.stats(), httpMetrics.snapshot()));
            return;
        }
        if (path.equals("/flush")) {
            requireMethod(method, "POST");
            db.flush();
            json(ex, 200, mapOf("flushed", true));
            return;
        }
        if (path.equals("/query")) {
            requireMethod(method, "POST");
            Map<String, Object> body = readBody(ex);
            Object sql = body.get("sql");
            if (sql == null) throw new IllegalArgumentException("请求体缺少 sql");
            List<Map<String, Object>> rows = db.query(String.valueOf(sql));
            json(ex, 200, OlapWire.queryResult(rows));
            return;
        }
        if (path.equals("/tables")) {
            if (method.equals("GET")) {
                json(ex, 200, mapOf("tables", db.tables()));
                return;
            }
            if (method.equals("POST")) {
                TableSchema schema = OlapWire.schemaFromMap(readBody(ex));
                db.createTable(schema);
                json(ex, 200, OlapWire.schemaToMap(db.tableSchema(schema.name())));
                return;
            }
            throw new MethodNotAllowed(method);
        }
        if (path.startsWith("/tables/")) {
            String rest = path.substring("/tables/".length());
            int slash = rest.indexOf('/');
            String tablePart = slash < 0 ? rest : rest.substring(0, slash);
            String action = slash < 0 ? "" : rest.substring(slash + 1);
            String table = decode(tablePart);
            if (table.isEmpty()) throw new IllegalArgumentException("表名不能为空");
            routeTable(ex, method, table, action);
            return;
        }
        sendError(ex, 404, "未知路径: " + path);
    }

    private void routeTable(HttpExchange ex, String method, String table, String action) throws IOException {
        switch (action) {
            case "" -> {
                if (method.equals("GET")) {
                    Map<String, Object> out = new LinkedHashMap<>();
                    out.put("schema", OlapWire.schemaToMap(db.tableSchema(table)));
                    out.put("count", db.count(table));
                    out.put("partitions", db.partitions(table));
                    json(ex, 200, out);
                    return;
                }
                if (method.equals("DELETE")) {
                    db.dropTable(table);
                    json(ex, 200, mapOf("dropped", table));
                    return;
                }
                throw new MethodNotAllowed(method);
            }
            case "rows" -> {
                requireMethod(method, "POST");
                Map<String, Object> body = readBody(ex);
                List<Map<String, Object>> rows;
                Object rowsObj = body.get("rows");
                if (rowsObj != null) {
                    rows = OlapWire.rowsFromJson(rowsObj);
                } else {
                    rows = List.of(body);
                }
                int n = db.appendBatch(table, rows);
                json(ex, 200, mapOf("appended", n));
            }
            case "compact" -> {
                requireMethod(method, "POST");
                db.compact(table);
                json(ex, 200, mapOf("compacted", true));
            }
            case "retention" -> {
                requireMethod(method, "POST");
                Map<String, Object> body = readBody(ex);
                Object cutoff = body.get("cutoff_millis");
                if (!(cutoff instanceof Number n)) {
                    throw new IllegalArgumentException("请求体缺少数字字段 cutoff_millis");
                }
                int removed = db.deletePartitionsBefore(table, n.longValue());
                json(ex, 200, mapOf("removed_partitions", removed));
            }
            default -> sendError(ex, 404, "未知表级动作: " + action);
        }
    }

    private Map<String, Object> instanceInfo() {
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("status", "ok");
        out.put("version", version);
        out.put("port", boundPort);
        out.put("uptime_ms", Math.max(0L, System.currentTimeMillis() - startedAtMillis));
        out.put("data_dir", dataDir);
        out.put("java", System.getProperty("java.version", "unknown"));
        OlapStats stats = db.stats();
        out.put("tables", stats.tables());
        out.put("rows", stats.rows());
        out.put("stats", OlapWire.statsToMap(stats));
        Runtime rt = Runtime.getRuntime();
        Map<String, Object> mem = new LinkedHashMap<>();
        mem.put("heap_used", rt.totalMemory() - rt.freeMemory());
        mem.put("heap_max", rt.maxMemory());
        mem.put("free", rt.freeMemory());
        out.put("memory", mem);
        return out;
    }

    // ------------------------------------------------------------ 工具

    @SuppressWarnings("unchecked")
    private Map<String, Object> readBody(HttpExchange ex) throws IOException {
        byte[] bytes = readLimited(ex);
        if (bytes.length == 0) return new LinkedHashMap<>();
        String text = new String(bytes, StandardCharsets.UTF_8).trim();
        if (text.isEmpty()) return new LinkedHashMap<>();
        Object parsed = Json.parse(text);
        if (!(parsed instanceof Map)) throw new IllegalArgumentException("请求体必须是 JSON 对象");
        return (Map<String, Object>) parsed;
    }

    private byte[] readLimited(HttpExchange ex) throws IOException {
        String declared = ex.getRequestHeaders().getFirst("Content-Length");
        if (declared != null) {
            try {
                if (Long.parseLong(declared.trim()) > maxBodyBytes) {
                    throw new PayloadTooLarge("请求体超过上限 " + maxBodyBytes + " 字节");
                }
            } catch (NumberFormatException ignored) {
            }
        }
        try (InputStream in = ex.getRequestBody()) {
            byte[] buf = in.readNBytes((int) Math.min(maxBodyBytes + 1, Integer.MAX_VALUE));
            if (buf.length > maxBodyBytes) {
                throw new PayloadTooLarge("请求体超过上限 " + maxBodyBytes + " 字节");
            }
            return buf;
        }
    }

    private static void requireMethod(String method, String expected) {
        if (!expected.equalsIgnoreCase(method)) throw new MethodNotAllowed(method);
    }

    /** 单次百分号解码（保留 '+' 字面量，避免把表名里的 '+' 当成空格）。 */
    private static String decode(String s) {
        if (s == null || s.isEmpty()) return "";
        try {
            return URLDecoder.decode(s.replace("+", "%2B"), StandardCharsets.UTF_8);
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException("路径编码非法: " + s);
        }
    }

    private static Map<String, Object> mapOf(String key, Object value) {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put(key, value);
        return m;
    }

    private static void json(HttpExchange ex, int status, Object body) throws IOException {
        RESPONSE_STATUS.set(status);
        byte[] bytes = Json.encode(body).getBytes(StandardCharsets.UTF_8);
        ex.getResponseHeaders().set("Content-Type", "application/json; charset=utf-8");
        ex.sendResponseHeaders(status, bytes.length);
        try (OutputStream os = ex.getResponseBody()) {
            os.write(bytes);
        }
    }

    private static void text(HttpExchange ex, int status, String contentType, String body) throws IOException {
        RESPONSE_STATUS.set(status);
        byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
        ex.getResponseHeaders().set("Content-Type", contentType);
        ex.sendResponseHeaders(status, bytes.length);
        try (OutputStream os = ex.getResponseBody()) {
            os.write(bytes);
        }
    }

    private static void sendError(HttpExchange ex, int status, String message) throws IOException {
        json(ex, status, mapOf("error", message == null ? "error" : message));
    }

    /** 不是路由层的 405 短路：交给统一异常处理写响应。 */
    private static final class MethodNotAllowed extends OlapException {
        MethodNotAllowed(String method) {
            super("Method not allowed: " + method);
        }
    }

    /** 请求体超限。 */
    private static final class PayloadTooLarge extends RuntimeException {
        PayloadTooLarge(String message) {
            super(message);
        }
    }

    /** 供测试：把路径切成表名与动作（不做 IO）。 */
    public static List<String> parseTablePath(String path) {
        List<String> out = new ArrayList<>();
        String prefix = "/tables/";
        if (path == null || !path.startsWith(prefix)) return out;
        String rest = path.substring(prefix.length());
        int slash = rest.indexOf('/');
        if (slash < 0) {
            out.add(decode(rest));
        } else {
            out.add(decode(rest.substring(0, slash)));
            out.add(rest.substring(slash + 1));
        }
        return out;
    }
}
