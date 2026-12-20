package com.zifang.z.olap.server;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class OlapServerApplicationTest {

    @Test
    void boot_parses_env_knobs_and_serves_health(@TempDir Path dir) throws Exception {
        try (OlapServerApplication.Boot boot = OlapServerApplication.boot(Map.of(
                "ZOLAP_PORT", "0",
                "ZOLAP_HOST", "127.0.0.1",
                "ZOLAP_DATA_DIR", dir.toString(),
                "ZOLAP_HTTP_THREADS", "4",
                "ZOLAP_AUTO_FLUSH_MS", "100",
                "ZOLAP_MAX_QUERY_ROWS", "100"))) {
            org.junit.jupiter.api.Assertions.assertTrue(boot.port > 0);
            java.net.HttpURLConnection c = (java.net.HttpURLConnection)
                    new java.net.URL("http://127.0.0.1:" + boot.port + "/health").openConnection();
            assertEquals(200, c.getResponseCode());
            c.disconnect();
        }
    }

    @Test
    void invalid_env_values_fail_fast() {
        assertThrows(IllegalArgumentException.class, () -> OlapServerApplication.parsePort("abc"));
        assertThrows(IllegalArgumentException.class, () -> OlapServerApplication.parsePort("-1"));
        assertThrows(IllegalArgumentException.class, () -> OlapServerApplication.parseMaxBody("0"));
        assertThrows(IllegalArgumentException.class, () -> OlapServerApplication.parseHttpThreads("0"));
        assertThrows(IllegalArgumentException.class, () -> OlapServerApplication.parseAutoFlush("-5"));
        assertThrows(IllegalArgumentException.class, () -> OlapServerApplication.parseMaxQueryRows("0"));
        assertThrows(IllegalArgumentException.class, () -> OlapServerApplication.parseMaxQueryMillis("0"));
        assertThrows(IllegalArgumentException.class, () -> OlapServerApplication.parseMaxQueryMillis("abc"));
        assertEquals(-1L, OlapServerApplication.parseMaxQueryMillis(null));
        assertEquals(-1, OlapServerApplication.parseMaxQueryRows(null));
        assertEquals(0L, OlapServerApplication.parseAutoFlush(null));
        assertEquals(8, OlapServerApplication.parseHttpThreads(" "));
    }
}
