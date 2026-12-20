package com.zifang.z.olap.server;

import com.zifang.z.olap.OlapStats;

/**
 * 把 {@link OlapStats} 渲染为 Prometheus 文本格式（text format 0.0.4）。
 */
public final class PrometheusMetrics {

    private PrometheusMetrics() {
    }

    public static String render(OlapStats s) {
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
        return out.toString();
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
