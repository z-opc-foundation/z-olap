package com.zifang.z.olap.client;

import com.zifang.z.olap.ColumnType;
import com.zifang.z.olap.Olap;
import com.zifang.z.olap.OlapDb;
import com.zifang.z.olap.OlapException;
import com.zifang.z.olap.TableSchema;
import com.zifang.z.olap.server.OlapHttpServer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class OlapClientTest {

    private Olap db;
    private com.sun.net.httpserver.HttpServer server;
    private OlapClient client;

    @BeforeEach
    void setUp() throws Exception {
        db = OlapDb.inMemory();
        OlapHttpServer http = new OlapHttpServer(db, "/tmp/zolap-client-test", "1.0.0", System.currentTimeMillis());
        server = http.start("127.0.0.1", 0);
        client = new OlapClient("http://127.0.0.1:" + http.port());
    }

    @AfterEach
    void tearDown() {
        if (client != null) client.close();
        if (server != null) server.stop(0);
        if (db != null) db.close();
    }

    private static TableSchema logsSchema() {
        return TableSchema.builder("logs")
                .column("ts", ColumnType.TIMESTAMP, false)
                .column("level", ColumnType.STRING)
                .column("latency", ColumnType.DOUBLE)
                .partitionBy("ts", 60_000L)
                .build();
    }

    private static Map<String, Object> row(long ts, String level, double latency) {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("ts", ts);
        m.put("level", level);
        m.put("latency", latency);
        return m;
    }

    @Test
    void embedded_and_remote_share_one_contract() {
        Olap remote = client;
        remote.createTable(logsSchema());
        assertTrue(remote.hasTable("logs"));
        assertFalse(remote.hasTable("missing"));
        assertEquals(List.of("logs"), remote.tables());

        assertEquals(2, remote.appendBatch("logs", List.of(
                row(1000, "INFO", 10.0),
                row(70_000, "ERROR", 25.0))));
        assertEquals(1, remote.append("logs", row(70_500, "INFO", 5.0)));
        assertEquals(3, remote.count("logs"));
        assertEquals(List.of(0L, 60_000L), remote.partitions("logs"));

        List<Map<String, Object>> out = remote.query(
                "SELECT level, COUNT(*) AS cnt, AVG(latency) AS avg_lat FROM logs GROUP BY level ORDER BY level");
        assertEquals(2, out.size());
        assertEquals("ERROR", out.get(0).get("level"));
        assertEquals(1L, out.get(0).get("cnt"));
        assertEquals("INFO", out.get(1).get("level"));
        assertEquals(2L, out.get(1).get("cnt"));

        remote.flush();
        remote.compact("logs");
        assertEquals(3, remote.count("logs"));

        assertEquals(1, remote.deletePartitionsBefore("logs", 60_000L));
        assertEquals(2, remote.count("logs"));
        assertEquals(1, remote.deletePartitionsBefore("logs", 120_000L));
        assertEquals(0, remote.count("logs"));

        assertTrue(remote.stats().tables() == 1);

        remote.dropTable("logs");
        assertFalse(remote.hasTable("logs"));
    }

    @Test
    void schema_round_trips_through_server() {
        client.createTable(logsSchema());
        TableSchema back = client.tableSchema("logs");
        assertEquals("logs", back.name());
        assertEquals("ts", back.partitionColumn());
        assertEquals(60_000L, back.partitionMillis());
        assertEquals(3, back.columns().size());
    }

    @Test
    void server_errors_surface_as_olap_exception_and_closed_client_rejects() {
        OlapException missing = assertThrows(OlapException.class, () -> client.count("missing"));
        assertTrue(missing.getMessage().contains("表不存在"), missing.getMessage());
        assertThrows(OlapException.class, () -> client.query("SELEC broken"));

        client.close();
        assertThrows(OlapException.class, () -> client.tables());
    }

    @Test
    void health_and_instance_are_reachable() {
        assertEquals("ok", client.health().get("status"));
        assertTrue(client.instance().containsKey("uptime_ms"));
    }

    @Test
    void client_sends_bearer_token_when_configured() throws Exception {
        Olap authDb = OlapDb.inMemory();
        OlapHttpServer http = new OlapHttpServer(authDb, "/tmp/zolap-client-auth", "1.0.0",
                System.currentTimeMillis(), "tok-123", OlapHttpServer.DEFAULT_MAX_BODY_BYTES);
        com.sun.net.httpserver.HttpServer authServer = http.start("127.0.0.1", 0);
        String base = "http://127.0.0.1:" + http.port();
        OlapClient noAuth = new OlapClient(base);
        OlapClient withAuth = new OlapClient(base, 5000, 60000, "tok-123");
        try {
            assertThrows(OlapException.class, noAuth::tables);
            assertEquals(List.of(), withAuth.tables());
            assertEquals("ok", noAuth.health().get("status"));
        } finally {
            noAuth.close();
            withAuth.close();
            authServer.stop(0);
            authDb.close();
        }
    }
}
