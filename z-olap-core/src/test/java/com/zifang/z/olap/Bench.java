package com.zifang.z.olap;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

/**
 * 真实规模基准（不参与单元测试）。运行：
 * java -Xmx4g -cp z-olap-core/target/classes:z-olap-core/target/test-classes com.zifang.z.olap.Bench [dataDir]
 */
public final class Bench {

    private static final long BASE_TS = 1_700_000_000_000L;
    private static final long HOUR = 3_600_000L;
    /** 每小时行数：决定时间分区密度（7M 行 ≈ 70 个小时分区，符合顺序写入的日志形态）。 */
    private static final long ROWS_PER_HOUR = 100_000L;
    private static final String[] LEVELS = {"INFO", "WARN", "ERROR", "DEBUG"};
    private static final String[] SERVICES = {
            "api", "auth", "billing", "cart", "search", "notify", "worker", "gateway",
            "report", "media", "sync", "push", "vault", "ledger", "trace", "gate",
            "render", "quota", "index", "bus"};
    private static final long[] STATUSES = {200, 201, 404, 500, 503};

    private Bench() {
    }

    public static void main(String[] args) throws Exception {
        Path dir = args.length > 0 ? Path.of(args[0]) : Files.createTempDirectory("zolap-bench");
        System.out.println("z-olap bench  dataDir=" + dir
                + "  heapMax=" + (Runtime.getRuntime().maxMemory() >> 20) + "MB");
        Files.deleteIfExists(dir.resolve("LOCK"));
        boolean sync = true;
        TableSchema schema = TableSchema.builder("bench")
                .column("ts", ColumnType.TIMESTAMP, false)
                .column("level", ColumnType.STRING)
                .column("service", ColumnType.STRING)
                .column("latency", ColumnType.DOUBLE)
                .column("status", ColumnType.LONG)
                .column("ok", ColumnType.BOOLEAN)
                .partitionBy("ts", 3_600_000L)
                .build();

        try (OlapDb db = OlapDb.open(dir, sync)) {
            db.createTable(schema);

            // 1) 单线程顺序写入（sync=true，每批等待组提交 fsync），每 50 万行 flush 一次
            int total = 5_000_000;
            int batch = 1_000;
            long maxBatchNanos = 0;
            long flushNanos = 0;
            int flushCount = 0;
            long t0 = System.nanoTime();
            int flushedAt = 0;
            for (int b = 0; b < total / batch; b++) {
                long s0 = System.nanoTime();
                db.appendBatch("bench", genRows((long) b * batch, batch));
                long dt = System.nanoTime() - s0;
                if (dt > maxBatchNanos) maxBatchNanos = dt;
                if ((b + 1) * batch - flushedAt >= 500_000) {
                    long fs0 = System.nanoTime();
                    db.flush();
                    flushNanos += System.nanoTime() - fs0;
                    flushCount++;
                    flushedAt = (b + 1) * batch;
                }
            }
            report("write 1thr sync=true batch=" + batch, total,
                    System.nanoTime() - t0, maxBatchNanos);
            System.out.printf(Locale.ROOT, "  flush × %d 合计 %,d ms%n",
                    flushCount, flushNanos / 1_000_000);

            // 2) 8 线程小批次并发写入（组提交：共享 fsync），auto-flush 兜底
            int concurrentTarget = 2_000_000;
            int threads = 8;
            int smallBatch = 100;
            db.startAutoFlush(1_000);
            AtomicInteger written = new AtomicInteger();
            AtomicReference<Throwable> failure = new AtomicReference<>();
            ExecutorService pool = Executors.newFixedThreadPool(threads);
            long c0 = System.nanoTime();
            java.util.concurrent.atomic.AtomicLong cMax = new java.util.concurrent.atomic.AtomicLong();
            CountDownLatch start = new CountDownLatch(1);
            List<Future<?>> futures = new ArrayList<>();
            for (int t = 0; t < threads; t++) {
                final int id = t;
                futures.add(pool.submit(() -> {
                    try {
                        start.await();
                        int n = 0;
                        while (written.get() < concurrentTarget) {
                            long startIdx = 5_000_000L + id * 300_000L + n * (long) smallBatch;
                            List<Map<String, Object>> rows = genRows(startIdx, smallBatch);
                            long s0 = System.nanoTime();
                            db.appendBatch("bench", rows);
                            long dt = System.nanoTime() - s0;
                            cMax.accumulateAndGet(dt, Math::max);
                            written.addAndGet(smallBatch);
                            n++;
                        }
                    } catch (Throwable e) {
                        failure.compareAndSet(null, e);
                    }
                    return null;
                }));
            }
            start.countDown();
            for (Future<?> f : futures) f.get();
            pool.shutdown();
            db.stopAutoFlush();
            if (failure.get() != null) throw new RuntimeException("并发写入失败", failure.get());
            report("write " + threads + "thr sync=true group-commit batch=" + smallBatch, written.get(),
                    System.nanoTime() - c0, cMax.get());

            // 3) flush 与 compact
            long f0 = System.nanoTime();
            db.flush();
            long flushMillis = (System.nanoTime() - f0) / 1_000_000;
            long p0 = System.nanoTime();
            db.compact("bench");
            long compactMillis = (System.nanoTime() - p0) / 1_000_000;
            OlapStats st = db.stats();
            System.out.printf(Locale.ROOT,
                    "flush: %,d ms   compact: %,d ms   rows=%,d segments=%,d segmentBytes=%,dMB%n",
                    flushMillis, compactMillis, st.rows(), st.segments(), st.segmentBytes() >> 20);

            // 4) 查询（各 3 次取中位）
            query(db, "全表聚合 GROUP BY level",
                    "SELECT level, COUNT(*) AS c, AVG(latency) AS a FROM bench GROUP BY level");
            query(db, "过滤聚合 status=200 (~20% 选择率)",
                    "SELECT COUNT(*) AS c, AVG(latency) AS a FROM bench WHERE status = 200");
            query(db, "时间桶 BUCKET 1h 全扫描",
                    "SELECT BUCKET(ts, 3600000) AS b, COUNT(*) AS c FROM bench GROUP BY BUCKET(ts, 3600000) ORDER BY b LIMIT 20");
            long from = BASE_TS + 10 * 3_600_000L;
            query(db, "分区裁剪 ts 窗口 1h",
                    "SELECT COUNT(*) AS c FROM bench WHERE ts >= " + from + " AND ts < " + (from + 3_600_000L));
            OlapStats qst = db.stats();
            System.out.printf(Locale.ROOT, "裁剪累计: scanned=%,d pruned=%,d%n",
                    qst.scannedSegments(), qst.prunedSegments());

            // 5) 8 线程并发查询
            int qThreads = 8;
            int qPerThread = 20;
            ExecutorService qpool = Executors.newFixedThreadPool(qThreads);
            String sql = "SELECT COUNT(*) AS c, AVG(latency) AS a FROM bench WHERE status = 200";
            long qq0 = System.nanoTime();
            CountDownLatch qstart = new CountDownLatch(1);
            List<Future<?>> qfutures = new ArrayList<>();
            AtomicReference<Throwable> qfailure = new AtomicReference<>();
            for (int t = 0; t < qThreads; t++) {
                qfutures.add(qpool.submit(() -> {
                    try {
                        qstart.await();
                        for (int i = 0; i < qPerThread; i++) db.query(sql);
                    } catch (Throwable e) {
                        qfailure.compareAndSet(null, e);
                    }
                    return null;
                }));
            }
            qstart.countDown();
            for (Future<?> f : qfutures) f.get();
            qpool.shutdown();
            if (qfailure.get() != null) throw new RuntimeException("并发查询失败", qfailure.get());
            long qn = (long) qThreads * qPerThread;
            double qMillis = (System.nanoTime() - qq0) / 1_000_000.0;
            System.out.printf(Locale.ROOT,
                    "query %dthr × %d: %,d queries in %,.0f ms => %.0f qps%n",
                    qThreads, qPerThread, qn, qMillis, qn * 1000.0 / qMillis);

            // 6) 重启（加载 catalog + 段元数据）
            long openStart = System.nanoTime();
            db.close();
            try (OlapDb reopened = OlapDb.open(dir, sync)) {
                long openMillis = (System.nanoTime() - openStart) / 1_000_000;
                assertEquals(st.rows(), reopened.stats().rows());
                System.out.printf(Locale.ROOT, "reopen: %,d ms, rows=%,d 一致%n",
                        openMillis, reopened.stats().rows());
            }
        }
        System.out.println("bench done");
    }

    private static void query(OlapDb db, String label, String sql) {
        long best = Long.MAX_VALUE;
        long worst = 0;
        Object sample = null;
        for (int i = 0; i < 3; i++) {
            long t0 = System.nanoTime();
            List<Map<String, Object>> out = db.query(sql);
            long dt = System.nanoTime() - t0;
            if (dt < best) best = dt;
            if (dt > worst) worst = dt;
            sample = out.isEmpty() ? null : out.get(0);
        }
        System.out.printf(Locale.ROOT, "query %-28s best %,6d ms  worst %,6d ms  %s%n",
                label, best / 1_000_000, worst / 1_000_000, sample);
    }

    private static void report(String label, long rows, long nanos, long maxBatchNanos) {
        double secs = nanos / 1e9;
        System.out.printf(Locale.ROOT,
                "%-46s %,d rows in %,.1f s => %,.0f rows/s  (%,.2f µs/row, max batch %.0f ms)%n",
                label, rows, secs, rows / secs, nanos / (double) rows / 1000.0, maxBatchNanos / 1e6);
    }

    /** 按写入顺序生成时间有序数据：连续 batch 落在同一小时分区，跨 partition 时自然推进。 */
    private static List<Map<String, Object>> genRows(long startIdx, int count) {
        List<Map<String, Object>> out = new ArrayList<>(count);
        long seed = startIdx * 6_364_136_223_846_793_005L + 1_442_695_040_888_963_407L;
        long perRowMillis = HOUR / ROWS_PER_HOUR;
        for (int i = 0; i < count; i++) {
            seed ^= seed << 13;
            seed ^= seed >>> 7;
            seed ^= seed << 17;
            int r = (int) (seed >>> 33);
            long idx = startIdx + i;
            long ts = BASE_TS + (idx / ROWS_PER_HOUR) * HOUR + (idx % ROWS_PER_HOUR) * perRowMillis;
            Map<String, Object> row = new LinkedHashMap<>();
            row.put("ts", ts);
            row.put("level", LEVELS[r & 3]);
            row.put("service", SERVICES[(r >>> 2) % SERVICES.length]);
            row.put("latency", 1.0 + (r >>> 4) % 5000 / 10.0);
            row.put("status", STATUSES[(r >>> 6) % STATUSES.length]);
            row.put("ok", ((r >>> 8) & 1) == 0);
            out.add(row);
        }
        return out;
    }

    private static void assertEquals(long expected, long actual) {
        if (expected != actual) throw new IllegalStateException("行数不一致: " + expected + " != " + actual);
    }
}
