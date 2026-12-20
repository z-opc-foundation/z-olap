package com.zifang.z.olap.protocol;

import com.zifang.z.olap.ColumnDef;
import com.zifang.z.olap.ColumnType;
import com.zifang.z.olap.OlapException;
import com.zifang.z.olap.OlapStats;
import com.zifang.z.olap.TableSchema;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * z-olap HTTP JSON 线协议：表结构 / 行 / 查询结果 / 统计的 JSON 形状。
 *
 * <p>服务端与客户端共用同一份编解码，保证两侧字段名与类型不会漂移。
 */
public final class OlapWire {
    private OlapWire() {
    }

    // ------------------------------------------------------------ 表结构

    public static Map<String, Object> schemaToMap(TableSchema schema) {
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("name", schema.name());
        List<Object> cols = new ArrayList<>();
        for (ColumnDef c : schema.columns()) {
            Map<String, Object> col = new LinkedHashMap<>();
            col.put("name", c.name());
            col.put("type", c.type().name());
            col.put("nullable", c.nullable());
            cols.add(col);
        }
        out.put("columns", cols);
        if (schema.partitionColumn() != null) {
            Map<String, Object> part = new LinkedHashMap<>();
            part.put("column", schema.partitionColumn());
            part.put("millis", schema.partitionMillis());
            out.put("partition", part);
        }
        return out;
    }

    @SuppressWarnings("unchecked")
    public static TableSchema schemaFromMap(Map<String, Object> map) {
        if (map == null) throw new OlapException("表结构不能为空");
        Object nameObj = map.get("name");
        if (nameObj == null) throw new OlapException("表结构缺少 name");
        TableSchema.Builder b = TableSchema.builder(String.valueOf(nameObj));
        Object colsObj = map.get("columns");
        if (!(colsObj instanceof List<?> cols) || cols.isEmpty()) {
            throw new OlapException("表结构缺少 columns");
        }
        for (Object o : cols) {
            if (!(o instanceof Map)) throw new OlapException("columns 项必须是对象");
            Map<String, Object> col = (Map<String, Object>) o;
            Object colName = col.get("name");
            Object colType = col.get("type");
            if (colName == null || colType == null) {
                throw new OlapException("列定义缺少 name 或 type");
            }
            boolean nullable = !Boolean.FALSE.equals(col.get("nullable"));
            b.column(String.valueOf(colName), ColumnType.parse(String.valueOf(colType)), nullable);
        }
        Object partObj = map.get("partition");
        if (partObj instanceof Map<?, ?> part) {
            Object col = part.get("column");
            Object millis = part.get("millis");
            if (col != null) {
                long ms = millis instanceof Number n ? n.longValue() : TableSchema.DEFAULT_PARTITION_MILLIS;
                b.partitionBy(String.valueOf(col), ms);
            }
        }
        try {
            return b.build();
        } catch (OlapException e) {
            throw e;
        } catch (RuntimeException e) {
            throw new OlapException("表结构不合法: " + e.getMessage(), e);
        }
    }

    // ------------------------------------------------------------ 行

    @SuppressWarnings("unchecked")
    public static List<Map<String, Object>> rowsFromJson(Object rowsObj) {
        if (!(rowsObj instanceof List<?> list)) throw new OlapException("rows 必须是数组");
        List<Map<String, Object>> out = new ArrayList<>(list.size());
        for (Object o : list) {
            if (!(o instanceof Map<?, ?> m)) throw new OlapException("rows 的每一项必须是对象");
            Map<String, Object> row = new LinkedHashMap<>();
            for (Map.Entry<?, ?> e : m.entrySet()) {
                row.put(String.valueOf(e.getKey()), normalizeValue(e.getValue()));
            }
            out.add(row);
        }
        return out;
    }

    /** JSON 解析出的整数字面量一律是 Long，这里保留 Long / Double / Boolean / String / null。 */
    private static Object normalizeValue(Object v) {
        return v;
    }

    // ------------------------------------------------------------ 查询结果

    public static Map<String, Object> queryResult(List<Map<String, Object>> rows) {
        List<String> columns = new ArrayList<>();
        if (!rows.isEmpty()) {
            columns.addAll(rows.get(0).keySet());
        }
        List<Object> data = new ArrayList<>(rows.size());
        for (Map<String, Object> row : rows) {
            List<Object> tuple = new ArrayList<>(cmdColumns(row, columns));
            data.add(tuple);
        }
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("columns", columns);
        out.put("row_count", data.size());
        out.put("rows", data);
        return out;
    }

    private static List<Object> cmdColumns(Map<String, Object> row, List<String> columns) {
        List<Object> tuple = new ArrayList<>(columns.size());
        for (String c : columns) tuple.add(row.get(c));
        return tuple;
    }

    @SuppressWarnings("unchecked")
    public static List<Map<String, Object>> rowsFromQueryResult(Map<String, Object> result) {
        Object colsObj = result.get("columns");
        Object rowsObj = result.get("rows");
        if (!(colsObj instanceof List<?> cols) || !(rowsObj instanceof List<?> rows)) {
            throw new OlapException("查询响应缺少 columns 或 rows");
        }
        List<Map<String, Object>> out = new ArrayList<>(rows.size());
        for (Object r : rows) {
            if (!(r instanceof List<?> tuple)) throw new OlapException("查询响应 rows 项必须是数组");
            if (tuple.size() != cols.size()) {
                throw new OlapException("查询响应行列数不匹配: 期望 " + cols.size() + " 实际 " + tuple.size());
            }
            Map<String, Object> row = new LinkedHashMap<>();
            for (int i = 0; i < cols.size(); i++) {
                row.put(String.valueOf(cols.get(i)), tuple.get(i));
            }
            out.add(row);
        }
        return out;
    }

    // ------------------------------------------------------------ 统计

    public static Map<String, Object> statsToMap(OlapStats s) {
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("tables", s.tables());
        out.put("rows", s.rows());
        out.put("memory_rows", s.memoryRows());
        out.put("segments", s.segments());
        out.put("segment_bytes", s.segmentBytes());
        out.put("wal_bytes", s.walBytes());
        out.put("flushes", s.flushes());
        out.put("queries", s.queries());
        out.put("ingested_rows", s.ingestedRows());
        out.put("scanned_segments", s.scannedSegments());
        out.put("pruned_segments", s.prunedSegments());
        return out;
    }

    public static OlapStats statsFromMap(Map<String, Object> m) {
        return new OlapStats(
                intOf(m.get("tables")),
                longOf(m.get("rows")),
                longOf(m.get("memory_rows")),
                intOf(m.get("segments")),
                longOf(m.get("segment_bytes")),
                longOf(m.get("wal_bytes")),
                longOf(m.get("flushes")),
                longOf(m.get("queries")),
                longOf(m.get("ingested_rows")),
                longOf(m.get("scanned_segments")),
                longOf(m.get("pruned_segments")));
    }

    private static int intOf(Object v) {
        return v instanceof Number n ? n.intValue() : 0;
    }

    private static long longOf(Object v) {
        return v instanceof Number n ? n.longValue() : 0L;
    }
}
