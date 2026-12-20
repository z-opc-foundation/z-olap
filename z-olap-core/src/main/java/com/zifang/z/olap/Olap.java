package com.zifang.z.olap;

import java.nio.file.Path;
import java.util.List;
import java.util.Map;

/**
 * z-olap 统一入口契约：嵌入式 {@link OlapDb} 与远程 {@code z-olap-client} 共用同一套方法。
 *
 * <p>面向 SQL 与数据载入的调用方只依赖本接口，即可在「进程内嵌」与「独立服务端」之间切换。
 */
public interface Olap extends AutoCloseable {

    static Olap embedded(Path dir) {
        return OlapDb.open(dir);
    }

    static Olap embedded(Path dir, boolean sync) {
        return OlapDb.open(dir, sync);
    }

    static Olap inMemory() {
        return OlapDb.inMemory();
    }

    void createTable(TableSchema schema);

    void createTableIfNotExists(TableSchema schema);

    void dropTable(String table);

    List<String> tables();

    TableSchema tableSchema(String table);

    boolean hasTable(String table);

    long count(String table);

    List<Long> partitions(String table);

    int append(String table, Map<String, Object> row);

    int appendBatch(String table, List<Map<String, Object>> rows);

    void flush();

    void compact(String table);

    int deletePartitionsBefore(String table, long cutoffMillis);

    List<Map<String, Object>> query(String sql);

    OlapStats stats();

    @Override
    void close();
}
