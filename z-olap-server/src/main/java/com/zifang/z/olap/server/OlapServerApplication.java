package com.zifang.z.olap.server;

import com.sun.net.httpserver.HttpServer;
import com.zifang.z.olap.Olap;
import com.zifang.z.olap.OlapDb;

import java.io.IOException;
import java.nio.file.Path;
import java.util.Map;
import java.util.Properties;
import java.util.logging.Logger;

/**
 * z-olap 独立服务端入口。
 *
 * <p>环境变量：
 * <ul>
 *   <li>{@code ZOLAP_HOST}（默认 {@code 127.0.0.1}，显式声明 {@code 0.0.0.0} 才对外暴露）</li>
 *   <li>{@code ZOLAP_PORT}（默认 {@code 9200}，{@code 0} = 内核随机）</li>
 *   <li>{@code ZOLAP_DATA_DIR}（默认 {@code /data/z-olap}）</li>
 *   <li>{@code ZOLAP_SYNC}（默认 {@code true}：WAL 与段写入 fsync；显式 {@code false} 可关闭换取吞吐）</li>
 *   <li>{@code ZOLAP_AUTH_TOKEN}（非空时除 /health 外需 {@code Authorization: Bearer <token>}）</li>
 *   <li>{@code ZOLAP_MAX_BODY_BYTES}（请求体上限，默认 32 MiB）</li>
 *   <li>{@code ZOLAP_HTTP_THREADS}（HTTP 工作线程数，默认 8）</li>
 *   <li>{@code ZOLAP_AUTO_FLUSH_MS}（后台定时 flush 间隔毫秒，0/未设 = 关闭）</li>
 *   <li>{@code ZOLAP_MAX_QUERY_ROWS}（查询结果行数上限，-1/未设 = 不限）</li>
 *   <li>{@code ZOLAP_MAX_QUERY_MS}（单次查询超时毫秒，-1/未设 = 不限）</li>
 * </ul>
 */
public final class OlapServerApplication {

    private static final Logger LOG = Logger.getLogger(OlapServerApplication.class.getName());

    public static final int DEFAULT_PORT = 9200;
    public static final String DEFAULT_HOST = "127.0.0.1";
    public static final String DEFAULT_DATA_DIR = "/data/z-olap";

    private OlapServerApplication() {
    }

    public static void main(String[] args) throws Exception {
        boot(System.getenv());
    }

    public static Boot boot(Map<String, String> env) throws Exception {
        int port = parsePort(env.get("ZOLAP_PORT"));
        String host = normalizeHost(env.get("ZOLAP_HOST"));
        String dataDir = valueOr(env.get("ZOLAP_DATA_DIR"), DEFAULT_DATA_DIR).trim();
        if (dataDir.isEmpty()) dataDir = DEFAULT_DATA_DIR;
        boolean sync = !"false".equalsIgnoreCase(valueOr(env.get("ZOLAP_SYNC"), "true").trim());
        String authToken = env.get("ZOLAP_AUTH_TOKEN");
        long maxBodyBytes = parseMaxBody(env.get("ZOLAP_MAX_BODY_BYTES"));
        int httpThreads = parseHttpThreads(env.get("ZOLAP_HTTP_THREADS"));
        long autoFlushMs = parseAutoFlush(env.get("ZOLAP_AUTO_FLUSH_MS"));
        int maxQueryRows = parseMaxQueryRows(env.get("ZOLAP_MAX_QUERY_ROWS"));
        long maxQueryMillis = parseMaxQueryMillis(env.get("ZOLAP_MAX_QUERY_MS"));
        String version = readVersion();

        OlapDb db = OlapDb.open(Path.of(dataDir), sync);
        if (maxQueryRows > 0) db.setMaxQueryResultRows(maxQueryRows);
        if (maxQueryMillis > 0) db.setMaxQueryMillis(maxQueryMillis);
        if (autoFlushMs > 0) db.startAutoFlush(autoFlushMs);
        OlapHttpServer http = new OlapHttpServer(db, dataDir, version, System.currentTimeMillis(),
                authToken, maxBodyBytes, httpThreads);
        HttpServer server;
        try {
            server = http.start(host, port);
        } catch (IOException | RuntimeException e) {
            try {
                db.close();
            } catch (RuntimeException ignored) {
            }
            throw e;
        }
        int bound = http.port();

        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            http.stop(server, 2);
            try {
                db.close();
            } catch (RuntimeException ignored) {
            }
        }, "z-olap-shutdown"));

        LOG.info("z-olap server started on " + host + ":" + bound + " dataDir=" + dataDir);
        return new Boot(server, http, db, bound, dataDir);
    }

    /** 一次装配的产物。 */
    public static final class Boot implements AutoCloseable {
        public final HttpServer server;
        public final OlapHttpServer http;
        public final Olap db;
        public final int port;
        public final String dataDir;

        Boot(HttpServer server, OlapHttpServer http, Olap db, int port, String dataDir) {
            this.server = server;
            this.http = http;
            this.db = db;
            this.port = port;
            this.dataDir = dataDir;
        }

        @Override
        public void close() {
            http.stop(server, 0);
            db.close();
        }
    }

    static int parsePort(String raw) {        String v = valueOr(raw, String.valueOf(DEFAULT_PORT)).trim();
        int port;
        try {
            port = Integer.parseInt(v);
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("ZOLAP_PORT 不是整数: \"" + raw + "\"");
        }
        if (port < 0 || port > 65535) {
            throw new IllegalArgumentException("ZOLAP_PORT 越界(0-65535): " + port);
        }
        return port;
    }

    static long parseMaxBody(String raw) {
        if (raw == null || raw.trim().isEmpty()) return OlapHttpServer.DEFAULT_MAX_BODY_BYTES;
        long v;
        try {
            v = Long.parseLong(raw.trim());
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("ZOLAP_MAX_BODY_BYTES 不是整数: \"" + raw + "\"");
        }
        if (v <= 0) throw new IllegalArgumentException("ZOLAP_MAX_BODY_BYTES 必须为正数: " + v);
        return v;
    }

    static int parseHttpThreads(String raw) {
        if (raw == null || raw.trim().isEmpty()) return OlapHttpServer.DEFAULT_HTTP_THREADS;
        int v;
        try {
            v = Integer.parseInt(raw.trim());
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("ZOLAP_HTTP_THREADS 不是整数: \"" + raw + "\"");
        }
        if (v <= 0) throw new IllegalArgumentException("ZOLAP_HTTP_THREADS 必须为正数: " + v);
        return v;
    }

    static long parseAutoFlush(String raw) {
        if (raw == null || raw.trim().isEmpty()) return 0L;
        long v;
        try {
            v = Long.parseLong(raw.trim());
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("ZOLAP_AUTO_FLUSH_MS 不是整数: \"" + raw + "\"");
        }
        if (v < 0) throw new IllegalArgumentException("ZOLAP_AUTO_FLUSH_MS 不能为负: " + v);
        return v;
    }

    static int parseMaxQueryRows(String raw) {
        if (raw == null || raw.trim().isEmpty()) return -1;
        int v;
        try {
            v = Integer.parseInt(raw.trim());
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("ZOLAP_MAX_QUERY_ROWS 不是整数: \"" + raw + "\"");
        }
        if (v != -1 && v <= 0) throw new IllegalArgumentException("ZOLAP_MAX_QUERY_ROWS 必须为正数或 -1: " + v);
        return v;
    }

    static long parseMaxQueryMillis(String raw) {
        if (raw == null || raw.trim().isEmpty()) return -1L;
        long v;
        try {
            v = Long.parseLong(raw.trim());
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("ZOLAP_MAX_QUERY_MS 不是整数: \"" + raw + "\"");
        }
        if (v != -1 && v <= 0) throw new IllegalArgumentException("ZOLAP_MAX_QUERY_MS 必须为正数或 -1: " + v);
        return v;
    }

    static String normalizeHost(String host) {
        if (host == null) return DEFAULT_HOST;
        String h = host.trim();
        return h.isEmpty() ? DEFAULT_HOST : h;
    }

    private static String readVersion() {
        try (java.io.InputStream in =
                     OlapServerApplication.class.getResourceAsStream("/build-info.properties")) {
            if (in == null) return "1.0.0";
            Properties p = new Properties();
            p.load(in);
            String v = p.getProperty("version", "").trim();
            return v.isEmpty() ? "1.0.0" : v;
        } catch (IOException e) {
            return "1.0.0";
        }
    }

    private static String valueOr(String v, String fallback) {
        return v == null ? fallback : v;
    }
}
