package com.zifang.z.olap.server;

import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

/**
 * 服务端 HTTP 请求观测：总数、按方法/状态码分布、错误数、在途数、耗时总和。
 */
final class HttpMetrics {

    private final AtomicLong total = new AtomicLong();
    private final AtomicLong errors = new AtomicLong();
    private final AtomicLong inFlight = new AtomicLong();
    private final AtomicLong durationNanos = new AtomicLong();
    private final ConcurrentHashMap<String, AtomicLong> byMethodCode = new ConcurrentHashMap<>();

    void begin() {
        inFlight.incrementAndGet();
    }

    void end(String method, int status, long elapsedNanos) {
        inFlight.decrementAndGet();
        total.incrementAndGet();
        if (status >= 400) errors.incrementAndGet();
        if (elapsedNanos > 0) durationNanos.addAndGet(elapsedNanos);
        String key = (method == null ? "?" : method) + " " + status;
        byMethodCode.computeIfAbsent(key, k -> new AtomicLong()).incrementAndGet();
    }

    Snapshot snapshot() {
        Map<String, Long> byKey = new TreeMap<>();
        for (Map.Entry<String, AtomicLong> e : byMethodCode.entrySet()) {
            byKey.put(e.getKey(), e.getValue().get());
        }
        return new Snapshot(total.get(), errors.get(), inFlight.get(), durationNanos.get(), Map.copyOf(byKey));
    }

    record Snapshot(long total, long errors, long inFlight, long durationNanos, Map<String, Long> byMethodCode) {
    }
}
