package com.zifang.z.olap;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class OlapDbTest {

    private static TableSchema logsSchema() {
        return TableSchema.builder("logs")
                .column("ts", ColumnType.TIMESTAMP, false)
                .column("level", ColumnType.STRING)
                .column("service", ColumnType.STRING)
                .column("latency", ColumnType.DOUBLE)
                .column("status", ColumnType.LONG)
                .column("ok", ColumnType.BOOLEAN)
                .partitionBy("ts", 3_600_000L)
                .build();
    }

    private static Map<String, Object> log(long ts, String level, String service, Double latency,
                                           Long status, Boolean ok) {
        Map<String, Object> row = new LinkedHashMap<>();
        row.put("ts", ts);
        row.put("level", level);
        row.put("service", service);
        row.put("latency", latency);
        row.put("status", status);
        row.put("ok", ok);
        return row;
    }

    private static TableSchema kvSchema() {
        return TableSchema.builder("kv")
                .column("k", ColumnType.STRING, false)
                .column("v", ColumnType.LONG)
                .build();
    }

    @Test
    void creates_and_manages_tables() {
        try (OlapDb db = OlapDb.inMemory()) {
            db.createTable(kvSchema());
            assertTrue(db.hasTable("kv"));
            assertFalse(db.hasTable("missing"));
            assertEquals(List.of("kv"), db.tables());
            assertEquals(2, db.tableSchema("kv").columns().size());
            assertThrows(OlapException.class, () -> db.createTable(kvSchema()));
            db.createTableIfNotExists(kvSchema());
            db.dropTable("KV");
            assertFalse(db.hasTable("kv"));
            assertThrows(OlapException.class, () -> db.dropTable("kv"));
        }
    }

    @Test
    void schema_validation_rejects_bad_definitions() {
        assertThrows(OlapException.class, () -> TableSchema.builder(" ").column("a", ColumnType.LONG).build());
        assertThrows(OlapException.class, () -> TableSchema.builder("t").build());
        assertThrows(OlapException.class, () -> TableSchema.builder("t")
                .column("a", ColumnType.LONG).column("A", ColumnType.STRING).build());
        assertThrows(OlapException.class, () -> TableSchema.builder("t")
                .column("a", ColumnType.STRING).partitionBy("a", 1000).build());
        assertThrows(OlapException.class, () -> TableSchema.builder("t")
                .column("a", ColumnType.LONG).partitionBy("missing", 1000).build());
        assertThrows(OlapException.class, () -> TableSchema.builder("t")
                .column("a", ColumnType.LONG).partitionBy("a", 0).build());
        assertNotNull(ColumnType.parse("varchar"));
        assertEquals(ColumnType.LONG, ColumnType.parse("BIGINT"));
        assertEquals(ColumnType.DOUBLE, ColumnType.parse("float"));
        assertEquals(ColumnType.TIMESTAMP, ColumnType.parse("datetime"));
        assertThrows(OlapException.class, () -> ColumnType.parse("blob"));
    }

    @Test
    void append_coerces_types_and_enforces_constraints() {
        try (OlapDb db = OlapDb.inMemory()) {
            db.createTable(logsSchema());
            int n = db.appendBatch("logs", List.of(
                    log(1_700_000_000_000L, "INFO", "api", 12.5d, 200L, true),
                    log(1_700_000_100_000L, "ERROR", "api", 99.0d, 500L, false)));
            assertEquals(2, n);
            assertEquals(2, db.count("logs"));
            assertEquals(1, db.partitions("logs").size());

            Map<String, Object> missingNonNull = new LinkedHashMap<>();
            missingNonNull.put("level", "INFO");
            assertThrows(OlapException.class, () -> db.append("logs", missingNonNull));

            Map<String, Object> unknown = new LinkedHashMap<>();
            unknown.put("ts", 1_700_000_000_000L);
            unknown.put("nope", 1);
            assertThrows(OlapException.class, () -> db.append("logs", unknown));

            Map<String, Object> wrongType = new LinkedHashMap<>();
            wrongType.put("ts", 1_700_000_000_000L);
            wrongType.put("level", 42);
            assertThrows(OlapException.class, () -> db.append("logs", wrongType));

            Map<String, Object> nullPartition = new LinkedHashMap<>();
            nullPartition.put("level", "INFO");
            assertThrows(OlapException.class, () -> db.append("logs", nullPartition));

            Map<String, Object> dupKey = new LinkedHashMap<>();
            dupKey.put("ts", 1_700_000_000_000L);
            dupKey.put("ts ", 1_700_000_000_000L);
            assertThrows(OlapException.class, () -> db.append("logs", dupKey));

            assertThrows(OlapException.class, () -> db.append("missing", Map.of("k", "a")));
            assertThrows(OlapException.class, () -> db.append("logs", null));
            assertThrows(OlapException.class, () -> db.appendBatch("logs", null));
            assertEquals(0, db.appendBatch("logs", List.of()));
            assertEquals(2, db.count("logs"));
        }
    }

    @Test
    void in_memory_flush_is_noop_and_stats_track_writes() {
        try (OlapDb db = OlapDb.inMemory()) {
            db.createTable(kvSchema());
            db.appendBatch("kv", List.of(row("a", 1L), row("b", 2L)));
            db.flush();
            assertEquals(2, db.count("kv"));
            List<Map<String, Object>> rows = db.query("SELECT k, v FROM kv");
            assertEquals(2, rows.size());
            OlapStats stats = db.stats();
            assertEquals(1, stats.tables());
            assertEquals(2, stats.rows());
            assertEquals(2, stats.memoryRows());
            assertEquals(1, stats.queries());
            assertEquals(2, stats.ingestedRows());
            db.compact("kv");
            assertEquals(2, db.count("kv"));
            assertThrows(OlapException.class, () -> db.query(" "));
        }
    }

    private static Map<String, Object> row(String k, long v) {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("k", k);
        m.put("v", v);
        return m;
    }

    @Test
    void flush_writes_columnar_segments_and_reopen_reads_them(@TempDir Path dir) {
        TableSchema schema = logsSchema();
        try (OlapDb db = OlapDb.open(dir)) {
            db.createTable(schema);
            List<Map<String, Object>> rows = new ArrayList<>();
            for (int i = 0; i < 200; i++) {
                rows.add(log(1_700_000_000_000L + i * 1000L,
                        i % 3 == 0 ? "ERROR" : "INFO", "svc-" + (i % 2),
                        i * 0.5, i % 2 == 0 ? 200L : 500L, i % 2 == 0));
            }
            db.appendBatch("logs", rows);
            db.flush();
            OlapStats stats = db.stats();
            assertEquals(1, stats.segments());
            assertEquals(200, stats.rows());
            assertEquals(0, stats.memoryRows());
            assertEquals(1, stats.flushes());
            assertTrue(stats.segmentBytes() > 0);
        }
        try (OlapDb db = OlapDb.open(dir)) {
            assertEquals(1, db.tables().size());
            assertEquals(200, db.count("logs"));
            assertEquals(1, db.partitions("logs").size());
            List<Map<String, Object>> out = db.query(
                    "SELECT level, COUNT(*) AS cnt, SUM(latency) AS total, MIN(latency) AS lo, MAX(latency) AS hi, "
                            + "AVG(latency) AS avg FROM logs GROUP BY level ORDER BY level");
            assertEquals(2, out.size());
            assertEquals("ERROR", out.get(0).get("level"));
            assertEquals(67L, out.get(0).get("cnt"));
            assertEquals("INFO", out.get(1).get("level"));
            assertEquals(133L, out.get(1).get("cnt"));
            assertEquals(99.5, ((Number) out.get(1).get("hi")).doubleValue(), 0.001);
            assertEquals(0.5, ((Number) out.get(1).get("lo")).doubleValue(), 0.001);
        }
    }

    @Test
    void wal_replays_unflushed_rows_and_truncates_corrupt_tail(@TempDir Path dir) throws Exception {
        // 模拟进程崩溃时只有 WAL 落盘、内存未 flush（不 flush、释放锁后重开）
        OlapDb crashed = OlapDb.open(dir);
        crashed.createTable(kvSchema());
        crashed.appendBatch("kv", List.of(row("a", 1L), row("b", 2L)));
        Path wal = dir.resolve("wal.log");
        assertTrue(Files.exists(wal));
        Files.write(wal, "garbage-tail".getBytes(StandardCharsets.UTF_8), StandardOpenOption.APPEND);
        crashed.simulateCrash();

        try (OlapDb recovered = OlapDb.open(dir)) {
            assertEquals(2, recovered.count("kv"));
            List<Map<String, Object>> rows = recovered.query("SELECT k, v FROM kv ORDER BY k");
            assertEquals("a", rows.get(0).get("k"));
            assertEquals(1L, rows.get(0).get("v"));
            assertEquals("b", rows.get(1).get("k"));
            // 重新追加仍可写入并重放
            recovered.append("kv", row("c", 3L));
            assertEquals(3, recovered.count("kv"));
        }
        try (OlapDb db = OlapDb.open(dir)) {
            assertEquals(3, db.count("kv"));
            assertEquals(3L, db.query("SELECT COUNT(*) AS cnt FROM kv").get(0).get("cnt"));
        }
    }

    @Test
    void compact_merges_segments_without_losing_rows(@TempDir Path dir) {
        try (OlapDb db = OlapDb.open(dir)) {
            db.createTable(logsSchema());
            db.appendBatch("logs", List.of(
                    log(1_700_000_000_000L, "INFO", "api", 1.0, 200L, true),
                    log(1_700_000_010_000L, "INFO", "api", 2.0, 200L, true)));
            db.flush();
            db.appendBatch("logs", List.of(
                    log(1_700_000_020_000L, "ERROR", "api", 3.0, 500L, false),
                    log(1_700_000_030_000L, "INFO", "web", 4.0, 200L, true)));
            db.flush();
            int before = db.stats().segments();
            assertTrue(before >= 2);
            db.compact("logs");
            assertEquals(1, db.stats().segments());
            assertEquals(4, db.count("logs"));
            assertEquals(4, db.query("SELECT * FROM logs").size());
        }
    }

    @Test
    void retention_removes_old_partitions_across_memory_and_segments(@TempDir Path dir) {
        long hour = 3_600_000L;
        long h1 = 1_700_000_000_000L / hour * hour;
        long h2 = h1 + hour;
        long h3 = h2 + hour;
        try (OlapDb db = OlapDb.open(dir)) {
            db.createTable(logsSchema());
            db.append("logs", log(h1 + 1000, "INFO", "api", 1.0, 200L, true));
            db.append("logs", log(h2 + 1000, "INFO", "api", 2.0, 200L, true));
            db.flush();
            db.append("logs", log(h3 + 1000, "INFO", "api", 3.0, 200L, true));
            assertEquals(3, db.partitions("logs").size());
            int removed = db.deletePartitionsBefore("logs", h2);
            assertEquals(1, removed);
            assertEquals(2, db.count("logs"));
            assertEquals(2, db.partitions("logs").size());
            assertEquals(2, db.query("SELECT * FROM logs").size());
        }
        try (OlapDb db = OlapDb.open(dir)) {
            assertEquals(2, db.count("logs"), "deleted partition must not resurrect from WAL/segments");
            List<Map<String, Object>> rows = db.query("SELECT ts FROM logs ORDER BY ts");
            assertEquals(h2 + 1000, rows.get(0).get("ts"));
            assertEquals(h3 + 1000, rows.get(1).get("ts"));
        }
    }

    @Test
    void stats_prune_segments_using_min_max_and_partition_statistics(@TempDir Path dir) {
        try (OlapDb db = OlapDb.open(dir)) {
            db.createTable(logsSchema());
            db.appendBatch("logs", List.of(
                    log(1_700_000_000_000L, "INFO", "api", 1.0, 200L, true),
                    log(1_700_000_001_000L, "INFO", "api", 2.0, 200L, true),
                    log(1_700_000_002_000L, "INFO", "api", 3.0, 200L, true)));
            db.flush();
            db.appendBatch("logs", List.of(
                    log(1_700_010_000_000L, "ERROR", "api", 500.0, 500L, false),
                    log(1_700_010_001_000L, "ERROR", "api", 600.0, 500L, false)));
            db.flush();
            assertEquals(2, db.stats().segments());

            OlapStats before = db.stats();
            List<Map<String, Object>> onlyBig = db.query("SELECT level FROM logs WHERE latency > 100");
            assertEquals(2, onlyBig.size());
            OlapStats after = db.stats();
            assertTrue(after.scannedSegments() - before.scannedSegments() >= 1);
            assertTrue(after.prunedSegments() - before.prunedSegments() >= 1,
                    "segment with latency max 3 must be pruned for latency > 100");

            long pruned = db.stats().prunedSegments();
            List<Map<String, Object>> none = db.query("SELECT level FROM logs WHERE latency > 10000");
            assertTrue(none.isEmpty());
            assertTrue(db.stats().prunedSegments() - pruned >= 2);

            List<Map<String, Object>> timeFiltered = db.query(
                    "SELECT level FROM logs WHERE ts BETWEEN 1700000000000 AND 1700000002000");
            assertEquals(3, timeFiltered.size());
        }
    }

    @Test
    void closing_twice_and_operations_after_close_throw() {
        OlapDb db = OlapDb.inMemory();
        db.createTable(kvSchema());
        db.close();
        db.close();
        assertThrows(OlapException.class, () -> db.append("kv", row("x", 1L)));
        assertThrows(OlapException.class, () -> db.query("SELECT * FROM kv"));
    }

    @Test
    void unknown_table_and_column_operations_fail() {
        try (OlapDb db = OlapDb.inMemory()) {
            assertThrows(OlapException.class, () -> db.count("nope"));
            assertThrows(OlapException.class, () -> db.partitions("nope"));
            assertThrows(OlapException.class, () -> db.tableSchema("nope"));
            assertThrows(OlapException.class, () -> db.compact("nope"));
            assertThrows(OlapException.class, () -> db.deletePartitionsBefore("nope", 0));
            db.createTable(kvSchema());
            assertThrows(OlapException.class, () -> db.append("kv", Map.of("k", "a", "v", "bad")));
        }
    }

    @Test
    void second_open_of_same_dir_is_rejected_and_close_releases_lock(@TempDir Path dir) {
        try (OlapDb first = OlapDb.open(dir)) {
            first.createTable(kvSchema());
            first.append("kv", row("a", 1L));
            OlapException busy = assertThrows(OlapException.class, () -> OlapDb.open(dir));
            assertTrue(busy.getMessage().contains("占用"), busy.getMessage());
        }
        try (OlapDb reopened = OlapDb.open(dir)) {
            assertEquals(1, reopened.count("kv"));
        }
    }

    @Test
    void crash_between_segment_write_and_wal_truncate_does_not_duplicate_rows(@TempDir Path dir) throws Exception {
        OlapDb db = OlapDb.open(dir);
        db.createTable(kvSchema());
        db.appendBatch("kv", List.of(row("a", 1L), row("b", 2L)));
        Path wal = dir.resolve("wal.log");
        byte[] walWithFrame = Files.readAllBytes(wal);
        db.flush();
        db.simulateCrash();
        // 模拟 flush 写完段后、截断 WAL 前崩溃：WAL 仍含已落盘帧
        Files.write(wal, walWithFrame);
        try (OlapDb recovered = OlapDb.open(dir)) {
            assertEquals(2, recovered.count("kv"));
            assertEquals(2L, recovered.query("SELECT COUNT(*) AS n FROM kv").get(0).get("n"));
        }
    }

    @Test
    void crash_after_compact_write_before_old_segment_delete_does_not_double_rows(@TempDir Path dir) throws Exception {
       OlapDb db = OlapDb.open(dir);
        db.createTable(kvSchema());
        db.appendBatch("kv", List.of(row("a", 1L), row("b", 2L)));
        db.flush();
        db.appendBatch("kv", List.of(row("c", 3L)));
        db.flush();
        Path tableDir = dir.resolve("tables").resolve("t-" + hex("kv"));
        List<Path> oldSegments = Files.list(tableDir)
                .filter(p -> p.getFileName().toString().endsWith(".zol")).toList();
        assertEquals(2, oldSegments.size());
        Path copyOld1 = dir.resolve("old1.copy");
        Path copyOld2 = dir.resolve("old2.copy");
        Files.copy(oldSegments.get(0), copyOld1);
        Files.copy(oldSegments.get(1), copyOld2);
        db.compact("kv");
        db.simulateCrash();
        // 模拟压缩后旧段未删：把旧段放回去
        Files.copy(copyOld1, tableDir.resolve(oldSegments.get(0).getFileName()));
        Files.copy(copyOld2, tableDir.resolve(oldSegments.get(1).getFileName()));
        try (OlapDb recovered = OlapDb.open(dir)) {
            assertEquals(3, recovered.count("kv"));
            assertEquals(1, recovered.stats().segments());
        }
    }

    @Test
    void deleted_table_wal_frames_do_not_truncate_later_frames(@TempDir Path dir) {
        OlapDb db = OlapDb.open(dir);
        TableSchema other = TableSchema.builder("other").column("k", ColumnType.STRING, false).build();
        db.createTable(kvSchema());
        db.createTable(other);
        db.append("kv", row("gone", 1L));
        db.dropTable("kv");
        db.append("other", Map.of("k", "kept"));
        db.simulateCrash();
        try (OlapDb recovered = OlapDb.open(dir)) {
            assertFalse(recovered.hasTable("kv"));
            assertEquals(1, recovered.count("other"));
        }
    }

    @Test
    void drop_then_recreate_table_does_not_resurrect_old_rows_from_wal(@TempDir Path dir) {
        OlapDb db = OlapDb.open(dir);
        db.createTable(kvSchema());
        db.append("kv", row("old", 1L));
        db.dropTable("kv");
        db.createTable(kvSchema());
        db.append("kv", row("new", 2L));
        db.simulateCrash();
        try (OlapDb recovered = OlapDb.open(dir)) {
            assertEquals(1, recovered.count("kv"));
            assertEquals("new", recovered.query("SELECT k FROM kv").get(0).get("k"));
        }
    }

    @Test
    void auto_flush_persists_wal_and_writes_segments_in_background(@TempDir Path dir) throws Exception {
        try (OlapDb db = OlapDb.open(dir)) {
            db.createTable(kvSchema());
            db.startAutoFlush(50L);
            db.appendBatch("kv", List.of(row("a", 1L), row("b", 2L)));
            long deadline = System.currentTimeMillis() + 5000;
            while (System.currentTimeMillis() < deadline && db.stats().segments() == 0) {
                Thread.sleep(20);
            }
            assertTrue(db.stats().segments() >= 1, "background flush should write a segment");
            assertEquals(0, db.stats().memoryRows());
            assertEquals(0, db.stats().walBytes());
        }
    }

    @Test
    void max_query_result_rows_rejects_oversized_output() {
        try (OlapDb db = OlapDb.inMemory()) {
            db.createTable(kvSchema());
            db.appendBatch("kv", List.of(row("a", 1L), row("b", 2L), row("c", 3L)));
            db.setMaxQueryResultRows(2);
            assertThrows(OlapException.class, () -> db.query("SELECT * FROM kv"));
            assertEquals(2, db.query("SELECT * FROM kv LIMIT 2").size());
            db.setMaxQueryResultRows(-1);
            assertEquals(3, db.query("SELECT * FROM kv").size());
            assertThrows(IllegalArgumentException.class, () -> db.setMaxQueryResultRows(0));
        }
    }

    @Test
    void max_query_millis_aborts_slow_scan() {
        try (OlapDb db = OlapDb.inMemory()) {
            db.createTable(TableSchema.builder("big")
                    .column("id", ColumnType.LONG, false)
                    .column("name", ColumnType.STRING)
                    .build());
            List<Map<String, Object>> batch = new ArrayList<>();
            for (long i = 0; i < 200_000; i++) {
                Map<String, Object> r = new LinkedHashMap<>();
                r.put("id", i);
                r.put("name", "row-" + i + "-abcdefghijklmnopqrstuvwxyz");
                batch.add(r);
            }
            db.appendBatch("big", batch);
            assertThrows(IllegalArgumentException.class, () -> db.setMaxQueryMillis(0));
            assertEquals(1, db.query("SELECT COUNT(*) AS c FROM big WHERE name LIKE '%xyz'").size());
            db.setMaxQueryMillis(1);
            OlapException ex = assertThrows(OlapException.class,
                    () -> db.query("SELECT COUNT(*) AS c FROM big WHERE name LIKE '%a%b%c%'"));
            assertTrue(ex.getMessage().contains("超时"), ex.getMessage());
            db.setMaxQueryMillis(-1);
            assertEquals(200_000L, ((Number) db.query("SELECT COUNT(*) AS c FROM big").get(0).get("c")).longValue());
        }
    }

    @Test
    void concurrent_queries_and_writes_are_safe(@TempDir Path dir) throws Exception {
        int writers = 4;
        int rowsPerWriter = 250;
        ExecutorService pool = Executors.newFixedThreadPool(8);
        AtomicReference<Throwable> failure = new AtomicReference<>();
        try (OlapDb db = OlapDb.open(dir, false)) {
            db.createTable(kvSchema());
            db.appendBatch("kv", List.of(row("seed", 0L)));
            db.flush();
            CountDownLatch start = new CountDownLatch(1);
            List<Future<?>> futures = new ArrayList<>();
            for (int w = 0; w < writers; w++) {
                final int writerId = w;
                futures.add(pool.submit(() -> {
                    try {
                        start.await();
                        for (int i = 0; i < rowsPerWriter; i++) {
                            db.append("kv", row("w" + writerId + "-" + i, (long) i));
                        }
                    } catch (Throwable t) {
                        failure.compareAndSet(null, t);
                    }
                    return null;
                }));
            }
            for (int r = 0; r < 4; r++) {
                futures.add(pool.submit(() -> {
                    try {
                        start.await();
                        for (int i = 0; i < 300; i++) {
                            List<Map<String, Object>> out = db.query("SELECT COUNT(*) AS c FROM kv");
                            assertEquals(1, out.size());
                            long c = ((Number) out.get(0).get("c")).longValue();
                            assertTrue(c >= 1);
                            db.query("SELECT k, SUM(v) AS s FROM kv GROUP BY k LIMIT 5");
                            db.stats();
                        }
                    } catch (Throwable t) {
                        failure.compareAndSet(null, t);
                    }
                    return null;
                }));
            }
            start.countDown();
            for (Future<?> f : futures) f.get(30, TimeUnit.SECONDS);
            assertNull(failure.get(), () -> "并发执行失败: " + failure.get());
            assertEquals(1L + (long) writers * rowsPerWriter, db.count("kv"));
            db.flush();
            assertEquals(1L + (long) writers * rowsPerWriter, db.count("kv"));
            assertEquals(1L + (long) writers * rowsPerWriter,
                    ((Number) db.query("SELECT COUNT(*) AS c FROM kv").get(0).get("c")).longValue());
        } finally {
            pool.shutdownNow();
        }
    }

    @Test
    void projection_pushdown_reads_only_needed_columns(@TempDir Path dir) {
        try (OlapDb db = OlapDb.open(dir)) {
            db.createTable(TableSchema.builder("wide")
                    .column("c0", ColumnType.LONG, false)
                    .column("c1", ColumnType.STRING)
                    .column("c2", ColumnType.DOUBLE)
                    .column("c3", ColumnType.BOOLEAN)
                    .column("c4", ColumnType.STRING)
                    .column("c5", ColumnType.LONG)
                    .build());
            List<Map<String, Object>> rows = new ArrayList<>();
            for (long i = 0; i < 500; i++) {
                Map<String, Object> r = new LinkedHashMap<>();
                r.put("c0", i);
                r.put("c1", "s" + i);
                r.put("c2", i * 1.5);
                r.put("c3", i % 2 == 0);
                r.put("c4", i % 3 == 0 ? "hit" : "miss");
                r.put("c5", i * 10);
                rows.add(r);
            }
            db.appendBatch("wide", rows);
            db.flush();

            List<Map<String, Object>> out = db.query(
                    "SELECT c0, c4 FROM wide WHERE c4 = 'hit' ORDER BY c0 LIMIT 3");
            assertEquals(3, out.size());
            assertEquals(0L, ((Number) out.get(0).get("c0")).longValue());
            assertEquals("hit", out.get(0).get("c4"));
            assertEquals(3L, ((Number) out.get(1).get("c0")).longValue());
            assertEquals(6L, ((Number) out.get(2).get("c0")).longValue());

            List<Map<String, Object>> agg = db.query(
                    "SELECT COUNT(*) AS n, SUM(c5) AS total, MIN(c2) AS lo FROM wide WHERE c3 = TRUE");
            assertEquals(1, agg.size());
            assertEquals(250L, ((Number) agg.get(0).get("n")).longValue());
            assertEquals(622_500L, ((Number) agg.get(0).get("total")).longValue());
            assertEquals(0.0, (Double) agg.get(0).get("lo"));
        }
    }

    @Test
    void group_commit_concurrent_sync_writes_are_all_durable(@TempDir Path dir) throws Exception {
        int threads = 6;
        int batchesPerThread = 200;
        int rowsPerBatch = 50;
        long expected = (long) threads * batchesPerThread * rowsPerBatch;
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        AtomicReference<Throwable> failure = new AtomicReference<>();
        try (OlapDb db = OlapDb.open(dir, true)) {
            db.createTable(kvSchema());
            CountDownLatch start = new CountDownLatch(1);
            List<Future<?>> futures = new ArrayList<>();
            for (int t = 0; t < threads; t++) {
                final int threadId = t;
                futures.add(pool.submit(() -> {
                    try {
                        start.await();
                        for (int b = 0; b < batchesPerThread; b++) {
                            List<Map<String, Object>> batch = new ArrayList<>(rowsPerBatch);
                            for (int r = 0; r < rowsPerBatch; r++) {
                                batch.add(row("t" + threadId + "-" + b + "-" + r, (long) r));
                            }
                            db.appendBatch("kv", batch);
                        }
                    } catch (Throwable t2) {
                        failure.compareAndSet(null, t2);
                    }
                    return null;
                }));
            }
            start.countDown();
            for (Future<?> f : futures) f.get(60, TimeUnit.SECONDS);
            assertNull(failure.get(), () -> "并发组提交失败: " + failure.get());
            assertEquals(expected, db.count("kv"));
            db.flush();
            assertEquals(expected, db.count("kv"));
        }
        try (OlapDb recovered = OlapDb.open(dir, true)) {
            assertEquals(expected, recovered.count("kv"));
            assertEquals(expected,
                    ((Number) recovered.query("SELECT COUNT(*) AS c FROM kv").get(0).get("c")).longValue());
        }
    }

    private static String hex(String s) {
        byte[] bytes = s.getBytes(StandardCharsets.UTF_8);
        StringBuilder sb = new StringBuilder();
        for (byte b : bytes) sb.append(String.format("%02x", b & 0xFF));
        return sb.toString();
    }
}
