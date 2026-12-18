package com.zifang.z.olap;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Set;

/**
 * 表结构：列定义 + 可选时间分区列。
 */
public final class TableSchema {
    public static final long DEFAULT_PARTITION_MILLIS = 3_600_000L;

    private final String name;
    private final List<ColumnDef> columns;
    private final String partitionColumn;
    private final long partitionMillis;

    private TableSchema(String name, List<ColumnDef> columns, String partitionColumn, long partitionMillis) {
        if (name == null || name.trim().isEmpty()) {
            throw new OlapException("表名不能为空");
        }
        if (columns == null || columns.isEmpty()) {
            throw new OlapException("表 " + name + " 至少需要一列");
        }
        if (partitionMillis <= 0) {
            throw new OlapException("partitionMillis 必须大于 0");
        }
        this.name = name.trim();
        this.columns = Collections.unmodifiableList(new ArrayList<>(columns));
        Set<String> seen = new HashSet<>();
        ColumnDef partition = null;
        for (ColumnDef c : this.columns) {
            String key = c.name().toLowerCase(Locale.ROOT);
            if (!seen.add(key)) {
                throw new OlapException("列名重复: " + c.name());
            }
            if (partitionColumn != null && key.equals(partitionColumn.trim().toLowerCase(Locale.ROOT))) {
                partition = c;
            }
        }
        if (partitionColumn != null && !partitionColumn.trim().isEmpty()) {
            if (partition == null) {
                throw new OlapException("分区列不存在: " + partitionColumn);
            }
            if (partition.type() != ColumnType.TIMESTAMP && partition.type() != ColumnType.LONG) {
                throw new OlapException("分区列必须是 TIMESTAMP 或 LONG: " + partitionColumn);
            }
            this.partitionColumn = partition.name();
        } else {
            this.partitionColumn = null;
        }
        this.partitionMillis = partitionMillis;
    }

    public static Builder builder(String name) {
        return new Builder(name);
    }

    public String name() {
        return name;
    }

    public List<ColumnDef> columns() {
        return columns;
    }

    public String partitionColumn() {
        return partitionColumn;
    }

    public long partitionMillis() {
        return partitionMillis;
    }

    public int indexOf(String column) {
        if (column == null) return -1;
        String key = column.trim().toLowerCase(Locale.ROOT);
        for (int i = 0; i < columns.size(); i++) {
            if (columns.get(i).name().toLowerCase(Locale.ROOT).equals(key)) return i;
        }
        return -1;
    }

    public ColumnDef column(String column) {
        int idx = indexOf(column);
        if (idx < 0) throw new OlapException("表 " + name + " 不存在列: " + column);
        return columns.get(idx);
    }

    public static final class Builder {
        private final String name;
        private final List<ColumnDef> columns = new ArrayList<>();
        private String partitionColumn;
        private long partitionMillis = DEFAULT_PARTITION_MILLIS;

        private Builder(String name) {
            this.name = name;
        }

        public Builder column(String name, ColumnType type) {
            columns.add(new ColumnDef(name, type, true));
            return this;
        }

        public Builder column(String name, ColumnType type, boolean nullable) {
            columns.add(new ColumnDef(name, type, nullable));
            return this;
        }

        public Builder column(ColumnDef def) {
            columns.add(def);
            return this;
        }

        public Builder partitionBy(String column, long millis) {
            this.partitionColumn = column;
            this.partitionMillis = millis;
            return this;
        }

        public TableSchema build() {
            return new TableSchema(name, columns, partitionColumn, partitionMillis);
        }
    }
}
