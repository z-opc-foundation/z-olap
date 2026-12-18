package com.zifang.z.olap;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class SqlEngineTest {

    private OlapDb db;

    private static Map<String, Object> log(long ts, String level, String service, Double latency, Long status) {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("ts", ts);
        m.put("level", level);
        m.put("service", service);
        m.put("latency", latency);
        m.put("status", status);
        return m;
    }

    @BeforeEach
    void setUp() {
        db = OlapDb.inMemory();
        db.createTable(TableSchema.builder("logs")
                .column("ts", ColumnType.TIMESTAMP, false)
                .column("level", ColumnType.STRING)
                .column("service", ColumnType.STRING)
                .column("latency", ColumnType.DOUBLE)
                .column("status", ColumnType.LONG)
                .partitionBy("ts", 60_000L)
                .build());
        db.appendBatch("logs", List.of(
                log(1000, "INFO", "api", 12.0, 200L),
                log(1500, "ERROR", "api", 99.5, 500L),
                log(70_000, "INFO", "web", 50.0, 200L),
                log(70_100, "ERROR", "web", null, 500L),
                log(70_200, "WARN", "api", 30.0, 201L),
                log(130_000, "INFO", "api", 5.0, 200L)));
    }

    @BeforeEach
    void tearDown() {
        if (db != null) db.close();
    }

    @Test
    void select_columns_star_alias_and_order_limit() {
        List<Map<String, Object>> rows = db.query(
                "SELECT service, latency AS lat FROM logs ORDER BY lat DESC LIMIT 3 OFFSET 1");
        assertEquals(3, rows.size());
        assertEquals(List.of("service", "lat"), List.copyOf(rows.get(0).keySet()));
        assertEquals("web", rows.get(0).get("service"));
        assertEquals(50.0, rows.get(0).get("lat"));
        assertEquals("api", rows.get(1).get("service"));
        assertEquals(30.0, rows.get(1).get("lat"));
        assertEquals("api", rows.get(2).get("service"));
        assertEquals(12.0, rows.get(2).get("lat"));

        List<Map<String, Object>> all = db.query("SELECT * FROM logs;");
        assertEquals(6, all.size());
        assertEquals(5, all.get(0).size());
        assertTrue(all.get(0).containsKey("ts"));
        assertEquals(130_000L, all.get(5).get("ts"));
    }

    @Test
    void distinct_and_ordinal_order() {
        List<Map<String, Object>> levels = db.query("SELECT DISTINCT level FROM logs ORDER BY 1");
        assertEquals(3, levels.size());
        assertEquals("ERROR", levels.get(0).get("level"));
        assertEquals("INFO", levels.get(1).get("level"));
        assertEquals("WARN", levels.get(2).get("level"));
    }

    @Test
    void filtering_comparisons_logic_and_null() {
        assertEquals(2, db.query("SELECT level FROM logs WHERE level = 'ERROR'").size());
        assertEquals(3, db.query("SELECT level FROM logs WHERE status <> 200").size());
        assertEquals(3, db.query("SELECT level FROM logs WHERE status != 200").size());
        assertEquals(3, db.query("SELECT level FROM logs WHERE latency >= 30").size());
        assertEquals(2, db.query("SELECT level FROM logs WHERE latency < 20").size());
        assertEquals(1, db.query("SELECT level FROM logs WHERE latency <= 5").size());
        assertEquals(1, db.query("SELECT level FROM logs WHERE latency IS NULL").size());
        assertEquals(5, db.query("SELECT level FROM logs WHERE latency IS NOT NULL").size());
        assertEquals(4, db.query("SELECT level FROM logs WHERE NOT (level = 'ERROR')").size());
        assertEquals(3, db.query("SELECT level FROM logs WHERE level = 'ERROR' OR service = 'web' AND status = 200").size());
        assertEquals(1, db.query("SELECT level FROM logs WHERE service = 'api' AND status = 201").size());
        assertEquals(5, db.query("SELECT level FROM logs WHERE status = 200 OR status = 500").size());
        assertEquals(5, db.query("SELECT level FROM logs WHERE status IN (200, 500)").size());
        assertEquals(1, db.query("SELECT level FROM logs WHERE status NOT IN (200, 500)").size());
        assertEquals(2, db.query("SELECT level FROM logs WHERE latency BETWEEN 10 AND 40").size());
        assertEquals(3, db.query("SELECT level FROM logs WHERE latency NOT BETWEEN 10 AND 40").size());
        assertEquals(4, db.query("SELECT level FROM logs WHERE service LIKE 'a%'").size());
        assertEquals(4, db.query("SELECT level FROM logs WHERE service LIKE '_pi'").size());
        assertEquals(2, db.query("SELECT level FROM logs WHERE service NOT LIKE 'a%'").size());
        assertEquals(2, db.query("SELECT level FROM logs WHERE level = 'error' OR level = 'ERROR'").size());
        assertEquals(1, db.query("SELECT level FROM logs WHERE latency > -1 AND latency < 6").size());
    }

    @Test
    void aggregates_without_group_by() {
        Map<String, Object> row = db.query(
                "SELECT COUNT(*) AS cnt, COUNT(latency) AS lat_cnt, COUNT(DISTINCT service) AS svc_cnt, "
                        + "SUM(latency) AS sum_lat, AVG(latency) AS avg_lat, MIN(latency) AS min_lat, "
                        + "MAX(latency) AS max_lat, MIN(ts) AS min_ts, MAX(status) AS max_status FROM logs").get(0);
        assertEquals(6L, row.get("cnt"));
        assertEquals(5L, row.get("lat_cnt"));
        assertEquals(2L, row.get("svc_cnt"));
        assertEquals(196.5, ((Number) row.get("sum_lat")).doubleValue(), 0.001);
        assertEquals(39.3, ((Number) row.get("avg_lat")).doubleValue(), 0.001);
        assertEquals(5.0, row.get("min_lat"));
        assertEquals(99.5, row.get("max_lat"));
        assertEquals(1000L, row.get("min_ts"));
        assertEquals(500L, row.get("max_status"));
    }

    @Test
    void group_by_with_alias_order_and_bucket() {
        List<Map<String, Object>> byService = db.query(
                "SELECT service, COUNT(*) AS cnt, SUM(latency) AS total, COUNT(DISTINCT level) AS lvls "
                        + "FROM logs GROUP BY service ORDER BY cnt DESC, service ASC");
        assertEquals(2, byService.size());
        assertEquals("api", byService.get(0).get("service"));
        assertEquals(4L, byService.get(0).get("cnt"));
        assertEquals(3L, byService.get(0).get("lvls"));
        assertEquals(146.5, ((Number) byService.get(0).get("total")).doubleValue(), 0.001);
        assertEquals("web", byService.get(1).get("service"));
        assertEquals(2L, byService.get(1).get("cnt"));
        assertEquals(2L, byService.get(1).get("lvls"));

        List<Map<String, Object>> bucketed = db.query(
                "SELECT BUCKET(ts, 60000) AS bucket, level, COUNT(*) AS cnt FROM logs "
                        + "WHERE level = 'ERROR' OR level = 'WARN' "
                        + "GROUP BY BUCKET(ts, 60000), level ORDER BY bucket, level");
        assertEquals(3, bucketed.size());
        assertEquals(0L, bucketed.get(0).get("bucket"));
        assertEquals("ERROR", bucketed.get(0).get("level"));
        assertEquals(1L, bucketed.get(0).get("cnt"));
        assertEquals(60000L, bucketed.get(1).get("bucket"));
        assertEquals("ERROR", bucketed.get(1).get("level"));
        assertEquals(60000L, bucketed.get(2).get("bucket"));
        assertEquals("WARN", bucketed.get(2).get("level"));
        // 非聚合列顺序与 GROUP BY 顺序不同时仍按表达式匹配
        List<Map<String, Object>> reordered = db.query(
                "SELECT COUNT(*) AS cnt, level FROM logs WHERE level = 'WARN' "
                        + "GROUP BY level, BUCKET(ts, 60000)");
        assertEquals(1, reordered.size());
        assertEquals("WARN", reordered.get(0).get("level"));
        assertEquals(1L, reordered.get(0).get("cnt"));
    }

    @Test
    void aggregate_on_empty_input_returns_single_row() {
        Map<String, Object> row = db.query(
                "SELECT COUNT(*) AS cnt, SUM(latency) AS total, AVG(latency) AS avg_lat, MIN(level) AS lo "
                        + "FROM logs WHERE service = 'none'").get(0);
        assertEquals(0L, row.get("cnt"));
        assertNull(row.get("total"));
        assertNull(row.get("avg_lat"));
        assertNull(row.get("lo"));
        assertEquals(0, db.query(
                "SELECT service, COUNT(*) AS cnt FROM logs WHERE service = 'none' GROUP BY service").size());
    }

    @Test
    void queries_persisted_segments_with_bucket_and_distinct(@TempDir Path dir) {
        TableSchema schema = TableSchema.builder("events")
                .column("ts", ColumnType.TIMESTAMP, false)
                .column("kind", ColumnType.STRING)
                .column("value", ColumnType.LONG)
                .partitionBy("ts", 60_000L)
                .build();
        try (OlapDb disk = OlapDb.open(dir)) {
            disk.createTable(schema);
            disk.appendBatch("events", List.of(
                    event(1000, "a", 10L), event(2000, "a", 20L), event(3000, "b", 30L),
                    event(70_000, "a", 40L), event(130_000, "b", 50L)));
            disk.flush();
            disk.appendBatch("events", List.of(event(130_000, "c", 60L)));
            List<Map<String, Object>> rows = disk.query(
                    "SELECT kind, COUNT(*) AS cnt, SUM(value) AS total, COUNT(DISTINCT value) AS dv "
                            + "FROM events WHERE ts >= 1000 GROUP BY kind ORDER BY total DESC");
            assertEquals(3, rows.size());
            assertEquals("b", rows.get(0).get("kind"));
            assertEquals(2L, rows.get(0).get("cnt"));
            assertEquals(80L, rows.get(0).get("total"));
            assertEquals(2L, rows.get(0).get("dv"));
            assertEquals("a", rows.get(1).get("kind"));
            assertEquals(3L, rows.get(1).get("cnt"));
            assertEquals(70L, rows.get(1).get("total"));
            assertEquals(3L, rows.get(1).get("dv"));
            assertEquals("c", rows.get(2).get("kind"));
            assertEquals(1L, rows.get(2).get("cnt"));
            assertEquals(60L, rows.get(2).get("total"));

            List<Map<String, Object>> buckets = disk.query(
                    "SELECT BUCKET(ts, 60000) AS bucket, COUNT(*) AS cnt FROM events GROUP BY BUCKET(ts, 60000) ORDER BY bucket");
            assertEquals(List.of(0L, 60000L, 120000L),
                    buckets.stream().map(r -> r.get("bucket")).toList());
            assertEquals(List.of(3L, 1L, 2L), buckets.stream().map(r -> r.get("cnt")).toList());
        }
    }

    private static Map<String, Object> event(long ts, String kind, long value) {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("ts", ts);
        m.put("kind", kind);
        m.put("value", value);
        return m;
    }

    @Test
    void rejects_invalid_sql_and_unknown_columns() {
        assertThrows(OlapException.class, () -> db.query(null));
        assertThrows(OlapException.class, () -> db.query("   "));
        assertThrows(OlapException.class, () -> db.query("DELETE FROM logs"));
        assertThrows(OlapException.class, () -> db.query("SELECT * FROM missing"));
        assertThrows(OlapException.class, () -> db.query("SELECT nope FROM logs"));
        assertThrows(OlapException.class, () -> db.query("SELECT * FROM logs WHERE nope = 1"));
        assertThrows(OlapException.class, () -> db.query("SELECT COUNT FROM logs"));
        assertThrows(OlapException.class, () -> db.query("SELECT FOO(x) FROM logs"));
        assertThrows(OlapException.class, () -> db.query("SELECT * FROM logs WHERE level = "));
        assertThrows(OlapException.class, () -> db.query("SELECT * FROM logs WHERE level = 'abc"));
        assertThrows(OlapException.class, () -> db.query("SELECT * FROM logs LIMIT -1"));
        assertThrows(OlapException.class, () -> db.query("SELECT * FROM logs LIMIT 1 trailing"));
        assertThrows(OlapException.class, () -> db.query("SELECT * FROM logs WHERE service LIKE 123"));
        assertThrows(OlapException.class, () -> db.query("SELECT BUCKET(level, 1000) FROM logs"));
        assertThrows(OlapException.class, () -> db.query("SELECT BUCKET(ts, 0) FROM logs"));
        assertThrows(OlapException.class, () -> db.query("SELECT SUM(level) FROM logs"));
        assertThrows(OlapException.class, () -> db.query("SELECT level, COUNT(*) FROM logs"));
        assertThrows(OlapException.class, () -> db.query("SELECT level FROM logs ORDER BY ts"));
        assertThrows(OlapException.class, () -> db.query("SELECT * FROM logs WHERE status = 'bad'"));
        assertThrows(OlapException.class, () -> db.query("SELECT * FROM logs WHERE status IN ()"));
        assertThrows(OlapException.class, () -> db.query("SELECT COUNT(*) FROM logs GROUP BY nope"));
        assertThrows(OlapException.class, () -> db.query("SELECT * FROM logs ORDER BY 9"));
        assertThrows(OlapException.class, () -> db.query("SELECT * FROM logs WHERE ()"));
    }
}
