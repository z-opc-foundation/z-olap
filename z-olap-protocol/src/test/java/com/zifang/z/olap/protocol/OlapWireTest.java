package com.zifang.z.olap.protocol;

import com.zifang.z.olap.OlapException;
import com.zifang.z.olap.OlapStats;
import com.zifang.z.olap.TableSchema;
import org.junit.jupiter.api.Test;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class OlapWireTest {

    @Test
    void json_round_trips_scalars_containers_and_escapes() {
        Map<String, Object> in = new LinkedHashMap<>();
        in.put("s", "he said \"hi\"\n\\end");
        in.put("l", 1_700_000_000_000L);
        in.put("d", 12.5);
        in.put("b", true);
        in.put("n", null);
        in.put("list", List.of(1L, "x", false));
        Map<String, Object> nested = new LinkedHashMap<>();
        nested.put("k", "v");
        in.put("obj", nested);

        String json = Json.encode(in);
        Map<String, Object> out = Json.parseObject(json);

        assertEquals(in.get("s"), out.get("s"));
        assertEquals(1_700_000_000_000L, out.get("l"));
        assertEquals(12.5, out.get("d"));
        assertEquals(Boolean.TRUE, out.get("b"));
        assertNull(out.get("n"));
        assertEquals(List.of(1L, "x", false), out.get("list"));
        assertEquals(nested, out.get("obj"));
    }

    @Test
    void json_parses_unicode_escape_and_rejects_malformed() {
        assertEquals("中", Json.parse("\"\\u4e2d\""));
        assertThrows(IllegalArgumentException.class, () -> Json.parse("{\"a\":}"));
        assertThrows(IllegalArgumentException.class, () -> Json.parse("{\"a\":1} tail"));
        assertThrows(IllegalArgumentException.class, () -> Json.parse("\"unterminated"));
    }

    @Test
    void schema_round_trips_with_partition() {
        TableSchema schema = TableSchema.builder("logs")
                .column("ts", com.zifang.z.olap.ColumnType.TIMESTAMP, false)
                .column("level", com.zifang.z.olap.ColumnType.STRING)
                .partitionBy("ts", 60_000L)
                .build();

        Map<String, Object> map = OlapWire.schemaToMap(schema);
        String json = Json.encode(map);
        TableSchema back = OlapWire.schemaFromMap(Json.parseObject(json));

        assertEquals("logs", back.name());
        assertEquals(2, back.columns().size());
        assertEquals("ts", back.partitionColumn());
        assertEquals(60_000L, back.partitionMillis());
        assertTrue(!back.column("ts").nullable());
    }

    @Test
    void query_result_round_trips_rows_in_column_order() {
        Map<String, Object> r1 = new LinkedHashMap<>();
        r1.put("bucket", 60_000L);
        r1.put("level", "INFO");
        r1.put("cnt", 3L);
        Map<String, Object> r2 = new LinkedHashMap<>();
        r2.put("bucket", 120_000L);
        r2.put("level", null);
        r2.put("cnt", 1L);

        Map<String, Object> wire = OlapWire.queryResult(List.of(r1, r2));
        Map<String, Object> parsed = Json.parseObject(Json.encode(wire));
        List<Map<String, Object>> back = OlapWire.rowsFromQueryResult(parsed);

        assertEquals(2, back.size());
        assertEquals(List.of("bucket", "level", "cnt"), List.copyOf(back.get(0).keySet()));
        assertEquals(60_000L, back.get(0).get("bucket"));
        assertNull(back.get(1).get("level"));
        assertEquals(3L, back.get(0).get("cnt"));
    }

    @Test
    void stats_round_trip_all_fields() {
        OlapStats s = new OlapStats(2, 100, 10, 5, 2048, 512, 3, 7, 100, 9, 4);
        OlapStats back = OlapWire.statsFromMap(Json.parseObject(Json.encode(OlapWire.statsToMap(s))));
        assertEquals(s, back);
    }

    @Test
    void rows_from_json_rejects_non_array_and_non_object_items() {
        assertThrows(OlapException.class, () -> OlapWire.rowsFromJson("not-a-list"));
        assertThrows(OlapException.class, () -> OlapWire.rowsFromJson(List.of(1L)));
    }
}
