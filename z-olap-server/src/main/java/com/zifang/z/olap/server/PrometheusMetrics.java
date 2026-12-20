package com.zifang.z.olap.server;

import com.zifang.z.olap.OlapStats;

import java.util.Map;

/**
 * 把 {@link OlapStats} 渲染为 Prometheus 文本格式（text format 0.0.4）。
 */
public final class PrometheusMetrics {

    private PrometheusMetrics() {
    }

    public static String render(OlapStats s) {
        return render(s, null);
    }

    public static String render(OlapStats s, HttpMetrics.Snapshot http) {
        StringBuilder out = new StringBuilder(1024);
        gauge(out, "z_olap_tables", "当前表数量", s.tables());
        gauge(out, "z_olap_rows", "总行数（内存 + 段）", s.rows());
        gauge(out, "z_olap_memory_rows", "内存中尚未落盘的行数", s.memoryRows());
        gauge(out, "z_olap_segments", "列式段数量", s.segments());
        gauge(out, "z_olap_segment_bytes", "列式段文件总字节数", s.segmentBytes());
        gauge(out, "z_olap_wal_bytes", "WAL 文件字节数", s.walBytes());
        counter(out, "z_olap_flushes_total", "flush 次数", s.flushes());
        counter(out, "z_olap_queries_total", "查询次数", s.queries());
        counter(out, "z_olap_ingested_rows_total", "累计写入行数", s.ingestedRows());
        counter(out, "z_olap_scanned_segments_total", "累计扫描段数", s.scannedSegments());
        counter(out, "z_olap_pruned_segments_total", "累计裁剪跳过段数", s.prunedSegments());
        if (http != null) {
            gauge(out, "z_olap_http_in_flight", "当前在途 HTTP 请求数", http.inFlight());
            counter(out, "z_olap_http_requests_total", "HTTP 请求总数", http.total());
            counter(out, "z_olap_http_errors_total", "HTTP 4xx/5xx 响应数", http.errors());
            counter(out, "z_olap_http_request_duration_seconds_sum", "HTTP 请求耗时总和（秒）",
                    http.durationNanos() / 1e9);
            counter(out, "z_olap_http_request_duration_seconds_count", "HTTP 请求耗时可观测次数", http.total());
            out.append("# HELP z_olap_http_requests_by_method_status_total 按方法与状态码的 HTTP 请求数\n");
            out.append("# TYPE z_olap_http_requests_by_method_status_total counter\n");
            for (Map.Entry<String, Long> e : http.byMethodCode().entrySet()) {
                String[] parts = e.getKey().split(" ", 2);
                String method = escapeLabel(parts.length > 0 ? parts[0] : "?");
                String code = escapeLabel(parts.length > 1 ? parts[1] : "?");
                out.append("z_olap_http_requests_by_method_status_total{method=\"").append(method)
                        .append("\",code=\"").append(code).append("\"} ")
                        .append(e.getValue()).append('\n');
            }
        }
        return out.toString();
    }

    private static String escapeLabel(String v) {
        if (v == null) return "";
        return v.replace("\\", "\\\\").replace("\"", "\\\"").replace("\n", "\\n");
    }

    private static void counter(StringBuilder out, String name, String help, double value) {
        header(out, name, help, "counter", value);
    }

    private static void gauge(StringBuilder out, String name, String help, double value) {
        header(out, name, help, "gauge", value);
    }

    private static void header(StringBuilder out, String name, String help, String type, double value) {
        out.append("# HELP ").append(name).append(' ').append(help).append('\n');
        out.append("# TYPE ").append(name).append(' ').append(type).append('\n');
        out.append(name).append(' ').append(format(value)).append('\n');
    }

    private static String format(double v) {
        if (Double.isNaN(v)) return "NaN";
        if (v == Double.POSITIVE_INFINITY) return "+Inf";
        if (v == Double.NEGATIVE_INFINITY) return "-Inf";
        if (v == Math.rint(v) && Math.abs(v) < 1e15) return Long.toString((long) v);
        return Double.toString(v);
    }
}
