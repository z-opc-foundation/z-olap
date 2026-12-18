package com.zifang.z.olap;

import java.util.Objects;

/**
 * 列定义。
 */
public final class ColumnDef {
    private final String name;
    private final ColumnType type;
    private final boolean nullable;

    public ColumnDef(String name, ColumnType type, boolean nullable) {
        if (name == null || name.trim().isEmpty()) {
            throw new OlapException("列名不能为空");
        }
        if (type == null) {
            throw new OlapException("列类型不能为空: " + name);
        }
        this.name = name.trim();
        this.type = type;
        this.nullable = nullable;
    }

    public ColumnDef(String name, ColumnType type) {
        this(name, type, true);
    }

    public String name() {
        return name;
    }

    public ColumnType type() {
        return type;
    }

    public boolean nullable() {
        return nullable;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (!(o instanceof ColumnDef that)) return false;
        return nullable == that.nullable && name.equalsIgnoreCase(that.name) && type == that.type;
    }

    @Override
    public int hashCode() {
        return Objects.hash(name.toLowerCase(), type, nullable);
    }

    @Override
    public String toString() {
        return name + " " + type + (nullable ? "" : " NOT NULL");
    }
}
