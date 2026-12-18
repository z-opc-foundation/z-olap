package com.zifang.z.olap;

import java.sql.Timestamp;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.Locale;

/**
 * 列类型。
 */
public enum ColumnType {
    STRING,
    LONG,
    DOUBLE,
    BOOLEAN,
    TIMESTAMP;

    public Object coerce(Object value, String column) {
        if (value == null) {
            return null;
        }
        switch (this) {
            case STRING:
                if (value instanceof String s) return s;
                throw new OlapException("列 " + column + " 期望 STRING，实际 " + value.getClass().getSimpleName());
            case LONG:
                if (value instanceof Byte || value instanceof Short || value instanceof Integer || value instanceof Long) {
                    return ((Number) value).longValue();
                }
                throw new OlapException("列 " + column + " 期望 LONG，实际 " + value.getClass().getSimpleName());
            case DOUBLE:
                if (value instanceof Number n) return n.doubleValue();
                throw new OlapException("列 " + column + " 期望 DOUBLE，实际 " + value.getClass().getSimpleName());
            case BOOLEAN:
                if (value instanceof Boolean b) return b;
                throw new OlapException("列 " + column + " 期望 BOOLEAN，实际 " + value.getClass().getSimpleName());
            case TIMESTAMP:
                if (value instanceof Number n) return n.longValue();
                if (value instanceof java.sql.Timestamp ts) return ts.toInstant().toEpochMilli();
                if (value instanceof Instant i) return i.toEpochMilli();
                if (value instanceof LocalDateTime dt) return dt.toInstant(ZoneOffset.UTC).toEpochMilli();
                if (value instanceof java.util.Date d) return d.getTime();
                throw new OlapException("列 " + column + " 期望 TIMESTAMP（毫秒时间戳或时间对象），实际 "
                        + value.getClass().getSimpleName());
            default:
                throw new OlapException("未知列类型 " + this);
        }
    }

    public boolean isNumeric() {
        return this == LONG || this == TIMESTAMP || this == DOUBLE;
    }

    public static ColumnType parse(String text) {
        if (text == null) throw new OlapException("列类型不能为空");
        String t = text.trim().toUpperCase(Locale.ROOT);
        switch (t) {
            case "STRING":
            case "VARCHAR":
            case "TEXT":
                return STRING;
            case "LONG":
            case "BIGINT":
            case "INT":
            case "INTEGER":
                return LONG;
            case "DOUBLE":
            case "FLOAT":
            case "REAL":
                return DOUBLE;
            case "BOOLEAN":
            case "BOOL":
                return BOOLEAN;
            case "TIMESTAMP":
            case "DATETIME":
                return TIMESTAMP;
            default:
                throw new OlapException("不支持的列类型: " + text);
        }
    }

    public static String canonicalTimestamp(Object value) {
        if (value instanceof Timestamp ts) return ts.toLocalDateTime().toString();
        return String.valueOf(value);
    }
}
