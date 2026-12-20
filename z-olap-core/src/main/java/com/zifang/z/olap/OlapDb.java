package com.zifang.z.olap;

import java.io.BufferedInputStream;
import com.zifang.util.core.lang.StringUtil;
import java.io.BufferedOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.channels.OverlappingFileLockException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReentrantLock;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.stream.Stream;

/**
 * z-olap 嵌入式列式分析与日志数仓入口。
 *
 * <p>数据按列写入压缩段文件（字典 / delta / 位图），写入先落 WAL；支持时间分区、段级 min/max 裁剪、
 * SQL 子集分析查询、分区保留清理与按分区合并压缩。
 */
public final class OlapDb implements Olap, AutoCloseable {
    private static final int CATALOG_MAGIC = 0x5A4F4C43; // ZOLC
    private static final int CATALOG_VERSION = 1;

    private final Path dir;
    private final boolean memory;
    private final boolean sync;
    private final Path catalogFile;
    private final Path segmentsRoot;
    private final Path walFile;
    private final Path lockFile;
    private FileChannel lockChannel;
    private FileLock dirLock;
    private final Map<String, TableData> tables = new LinkedHashMap<>();
    private final AtomicLong segmentSeq = new AtomicLong();
    private final OlapStatsRecorder stats = new OlapStatsRecorder();
    /** 公平读写锁：查询共享读锁可并发，写入/落盘/DDL 独占写锁。 */
    private final ReentrantReadWriteLock rwLock = new ReentrantReadWriteLock(true);
    private final Lock readLock = rwLock.readLock();
    private final Lock writeLock = rwLock.writeLock();
    /** WAL 组提交锁：帧写入与 fsync 在主写锁外进行，leader 一次 fsync 覆盖同组所有帧。 */
    private final ReentrantLock walLock = new ReentrantLock();
    private final Condition walSynced = walLock.newCondition();
    private long fsyncedSeq;
    private boolean fsyncInProgress;
    private Wal wal;
    private boolean closed;
    private volatile int maxQueryResultRows = -1;
    private volatile long maxQueryMillis = -1;
    private java.util.concurrent.ScheduledExecutorService flusher;

    static final class TableData {
        final TableSchema schema;
        final Path dir;
        final TreeMap<Long, List<Object[]>> mem = new TreeMap<>();
        final TreeMap<Long, List<SegmentCodec.SegmentMeta>> segments = new TreeMap<>();
        /** 分区 → 已落盘段覆盖的最大 WAL seq（重放时跳过 seq 不大于它的行，避免 flush 中途崩溃重复）。 */
        final Map<Long, Long> persistedSeq = new HashMap<>();
        /** 分区 → 内存行覆盖的最大 WAL seq（flush 写段时记为段 walSeq）。 */
        final Map<Long, Long> memSeq = new HashMap<>();

        TableData(TableSchema schema, Path dir) {
            this.schema = schema;
            this.dir = dir;
        }

        long memoryRows() {
            long n = 0;
            for (List<Object[]> rows : mem.values()) n += rows.size();
            return n;
        }

        long segmentRows() {
            long n = 0;
            for (List<SegmentCodec.SegmentMeta> list : segments.values()) {
                for (SegmentCodec.SegmentMeta m : list) n += m.rowCount;
            }
            return n;
        }

        int segmentCount() {
            int n = 0;
            for (List<SegmentCodec.SegmentMeta> list : segments.values()) n += list.size();
            return n;
        }

        long segmentBytes() {
            long n = 0;
            for (List<SegmentCodec.SegmentMeta> list : segments.values()) {
                for (SegmentCodec.SegmentMeta m : list) n += m.fileBytes;
            }
            return n;
        }
    }

    static final class OlapStatsRecorder {
        long flushes;
        final AtomicLong queries = new AtomicLong();
        long ingestedRows;
        final AtomicLong scannedSegments = new AtomicLong();
        final AtomicLong prunedSegments = new AtomicLong();
        /** 每次查询独立截止时间（纳秒），按线程隔离以支持并发查询。 */
        private final ThreadLocal<Long> deadlineNanos = new ThreadLocal<>();

        void deadlineNanos(long deadline) {
            if (deadline == Long.MAX_VALUE) deadlineNanos.remove();
            else deadlineNanos.set(deadline);
        }

        long deadlineNanos() {
            Long d = deadlineNanos.get();
            return d == null ? Long.MAX_VALUE : d;
        }

        void recordScannedSegment() {
            scannedSegments.incrementAndGet();
        }

        void recordPrunedSegment() {
            prunedSegments.incrementAndGet();
        }
    }

    private OlapDb(Path dir, boolean memory, boolean sync) {
        this.dir = dir;
        this.memory = memory;
        this.sync = sync;
        this.catalogFile = memory ? null : dir.resolve("catalog.dat");
        this.segmentsRoot = memory ? null : dir.resolve("tables");
        this.walFile = memory ? null : dir.resolve("wal.log");
        this.lockFile = memory ? null : dir.resolve("LOCK");
        if (!memory) {
            try {
                Files.createDirectories(dir);
            } catch (IOException e) {
                throw new OlapException("创建库目录失败: " + dir, e);
            }
            acquireDirLock();
        }
        try {
            loadCatalog();
            if (!memory) {
                loadSegments();
                wal = new Wal(walFile, sync, maxPersistedSeq());
                wal.replay(this::tableSchemaOrNull, this::appendReplayed);
            }
        } catch (RuntimeException e) {
            releaseDirLock();
            throw e;
        }
    }

    private void acquireDirLock() {
        try {
            lockChannel = FileChannel.open(lockFile, StandardOpenOption.CREATE, StandardOpenOption.WRITE);
            dirLock = lockChannel.tryLock();
        } catch (OverlappingFileLockException e) {
            closeLockChannel();
            throw new OlapException("数据目录已被占用: " + dir, e);
        } catch (IOException e) {
            closeLockChannel();
            throw new OlapException("锁定库目录失败: " + dir, e);
        }
        if (dirLock == null) {
            closeLockChannel();
            throw new OlapException("数据目录已被其他进程占用: " + dir);
        }
    }

    private void closeLockChannel() {
        if (lockChannel != null) {
            try {
                lockChannel.close();
            } catch (IOException ignored) {
            }
            lockChannel = null;
        }
    }

    private void releaseDirLock() {
        if (dirLock != null) {
            try {
                dirLock.release();
            } catch (IOException ignored) {
            }
            dirLock = null;
        }
        closeLockChannel();
    }

    public static OlapDb open(Path dir) {
        return open(dir, false);
    }

    public static OlapDb open(Path dir, boolean sync) {
        if (dir == null) throw new OlapException("目录不能为空");
        return new OlapDb(dir, false, sync);
    }

    public static OlapDb inMemory() {
        return new OlapDb(null, true, false);
    }

    /** 设置查询结果最大行数上限（-1 表示不限）；超限抛 OlapException，防止大结果集 OOM。 */
    public void setMaxQueryResultRows(int maxRows) {
        if (maxRows != -1 && maxRows <= 0) throw new IllegalArgumentException("maxQueryResultRows 必须为正数或 -1");
        this.maxQueryResultRows = maxRows;
    }

    /** 设置单次查询超时毫秒（-1 表示不限）；超时抛 OlapException，避免慢查询长期占用读锁。 */
    public void setMaxQueryMillis(long maxMillis) {
        if (maxMillis != -1 && maxMillis <= 0) throw new IllegalArgumentException("maxQueryMillis 必须为正数或 -1");
        this.maxQueryMillis = maxMillis;
    }

    /** 启动后台定时 flush（仅磁盘模式）；间隔必须为正数毫秒。 */
    public void startAutoFlush(long intervalMillis) {
        writeLock.lock();
        try {
            ensureOpen();
            if (memory) return;
            if (intervalMillis <= 0) throw new IllegalArgumentException("intervalMillis 必须为正数");
            stopAutoFlush();
            flusher = java.util.concurrent.Executors.newSingleThreadScheduledExecutor(r -> {
                Thread t = new Thread(r, "z-olap-auto-flush");
                t.setDaemon(true);
                return t;
            });
            flusher.scheduleWithFixedDelay(() -> {
                try {
                    flush();
                } catch (RuntimeException ignored) {
                }
            }, intervalMillis, intervalMillis, java.util.concurrent.TimeUnit.MILLISECONDS);
        } finally {
            writeLock.unlock();
        }
    }

    public void stopAutoFlush() {
        writeLock.lock();
        try {
            if (flusher != null) {
                flusher.shutdownNow();
                flusher = null;
            }
        } finally {
            writeLock.unlock();
        }
    }

    // ------------------------------------------------------------ DDL / 表管理

    public void createTable(TableSchema schema) {
        writeLock.lock();
        try {
            ensureOpen();
            if (schema == null) throw new OlapException("表结构不能为空");
            String key = norm(schema.name());
            if (tables.containsKey(key)) {
                throw new OlapException("表已存在: " + schema.name());
            }
            Path tableDir = memory ? null : segmentsRoot.resolve("t-" + hex(key));
            if (!memory) {
                try {
                    Files.createDirectories(tableDir);
                } catch (IOException e) {
                    throw new OlapException("创建表目录失败: " + tableDir, e);
                }
            }
            TableData td = new TableData(schema, tableDir);
            tables.put(key, td);
            if (!memory) {
                try {
                    saveCatalog();
                } catch (RuntimeException e) {
                    tables.remove(key);
                    throw e;
                }
            }
        } finally {
            writeLock.unlock();
        }
    }

    public void createTableIfNotExists(TableSchema schema) {
        writeLock.lock();
        try {
            ensureOpen();
            if (schema != null && !tables.containsKey(norm(schema.name()))) {
                createTable(schema);
            }
        } finally {
            writeLock.unlock();
        }
    }

    public void dropTable(String table) {
        writeLock.lock();
        try {
            ensureOpen();
            String key = norm(table);
            if (!tables.containsKey(key)) throw new OlapException("表不存在: " + table);
            // 先 flush 截断 WAL，避免删表后遗留该表的旧帧在重名重建时被重放
            if (!memory) flush();
            TableData td = tables.remove(key);
            if (!memory) {
                saveCatalog();
                if (td.dir != null) deleteRecursively(td.dir);
            }
        } finally {
            writeLock.unlock();
        }
    }

    public void createTableIfAbsent(String table) {
        readLock.lock();
        try {
            ensureOpen();
            requireTableData(table);
        } finally {
            readLock.unlock();
        }
    }

    public List<String> tables() {
        readLock.lock();
        try {
            List<String> out = new ArrayList<>();
            for (TableData td : tables.values()) out.add(td.schema.name());
            return Collections.unmodifiableList(out);
        } finally {
            readLock.unlock();
        }
    }

    public TableSchema tableSchema(String table) {
        readLock.lock();
        try {
            ensureOpen();
            return requireTableData(table).schema;
        } finally {
            readLock.unlock();
        }
    }

    public boolean hasTable(String table) {
        readLock.lock();
        try {
            return tables.containsKey(norm(table));
        } finally {
            readLock.unlock();
        }
    }

    public long count(String table) {
        readLock.lock();
        try {
            ensureOpen();
            TableData td = requireTableData(table);
            return td.memoryRows() + td.segmentRows();
        } finally {
            readLock.unlock();
        }
    }

    public List<Long> partitions(String table) {
        readLock.lock();
        try {
            ensureOpen();
            TableData td = requireTableData(table);
            TreeMap<Long, Boolean> all = new TreeMap<>();
            for (Long k : td.mem.keySet()) all.put(k, true);
            for (Long k : td.segments.keySet()) all.put(k, true);
            return Collections.unmodifiableList(new ArrayList<>(all.keySet()));
        } finally {
            readLock.unlock();
        }
    }

    // ------------------------------------------------------------ 写入

    public int append(String table, Map<String, Object> row) {
        if (row == null) throw new OlapException("行数据不能为空");
        return appendBatch(table, List.of(row));
    }

    /**
     * 写入一批行。流程：读锁取表结构 → 锁外校验/类型收敛 → WAL 组提交（帧写入 + 并发写者共享一次
     * fsync，全程不持有主写锁，sync=false 时不等待持久化）→ 主写锁内落到内存分区。
     * 表被并发删除/重建时应用阶段按 TableData 身份校验失败并抛错；已写入的 WAL 帧由 schema
     * 指纹在重放时跳过，不会串进重建后的同名新表。
     */
    public int appendBatch(String table, List<Map<String, Object>> rows) {
        if (rows == null) throw new OlapException("行列表不能为空");
        if (rows.isEmpty()) return 0;
        readLock.lock();
        final TableData td;
        try {
            ensureOpen();
            td = requireTableData(table);
        } finally {
            readLock.unlock();
        }
        List<Object[]> converted = new ArrayList<>(rows.size());
        List<Long> partitions = new ArrayList<>(rows.size());
        convertRows(td.schema, rows, converted, partitions);
        if (memory) {
            writeLock.lock();
            try {
                applyRows(table, td, converted, partitions, 0L);
                return converted.size();
            } finally {
                writeLock.unlock();
            }
        }
        long frameSeq = walAppendGroup(td.schema, converted);
        writeLock.lock();
        try {
            applyRows(table, td, converted, partitions, frameSeq);
            return converted.size();
        } finally {
            writeLock.unlock();
        }
    }

    private void applyRows(String table, TableData td, List<Object[]> converted, List<Long> partitions,
                           long frameSeq) {
        ensureOpen();
        if (tables.get(norm(table)) != td) {
            throw new OlapException("表已删除或重建: " + table);
        }
        for (int i = 0; i < converted.size(); i++) {
            long part = partitions.get(i);
            td.mem.computeIfAbsent(part, k -> new ArrayList<>()).add(converted.get(i));
            if (frameSeq > 0) td.memSeq.merge(part, frameSeq, Math::max);
        }
        stats.ingestedRows += converted.size();
    }

    private static void convertRows(TableSchema schema, List<Map<String, Object>> rows,
                                    List<Object[]> converted, List<Long> partitions) {
        for (Map<String, Object> row : rows) {
            if (row == null) throw new OlapException("行数据不能为空");
            Map<String, Object> normalized = new LinkedHashMap<>();
            for (Map.Entry<String, Object> e : row.entrySet()) {
                if (e.getKey() == null) throw new OlapException("行字段名不能为空");
                String k = norm(e.getKey());
                if (normalized.containsKey(k)) {
                    throw new OlapException("行字段重复: " + e.getKey());
                }
                normalized.put(k, e.getValue());
            }
            for (String k : normalized.keySet()) {
                if (schema.indexOf(k) < 0) {
                    throw new OlapException("表 " + schema.name() + " 不存在列: " + k);
                }
            }
            List<ColumnDef> columns = schema.columns();
            Object[] values = new Object[columns.size()];
            for (int c = 0; c < columns.size(); c++) {
                ColumnDef def = columns.get(c);
                String key = norm(def.name());
                Object raw = normalized.get(key);
                if (raw == null) {
                    if (!def.nullable()) {
                        throw new OlapException("列 " + def.name() + " 不允许为 null");
                    }
                    values[c] = null;
                } else {
                    values[c] = def.type().coerce(raw, def.name());
                }
            }
            converted.add(values);
            partitions.add(partitionOf(schema, values));
        }
    }

    /** WAL 组提交：帧写入 + 共享 fsync（仅 sync=true 等待持久化），不持有主写锁。 */
    private long walAppendGroup(TableSchema schema, List<Object[]> converted) {
        walLock.lock();
        try {
            long frameSeq = wal.append(schema, converted);
            if (!sync) return frameSeq;
            while (fsyncedSeq < frameSeq) {
                if (!fsyncInProgress) {
                    fsyncInProgress = true;
                    long target = wal.seq();
                    walLock.unlock();
                    try {
                        wal.fsync();
                    } finally {
                        walLock.lock();
                        fsyncInProgress = false;
                        if (target > fsyncedSeq) fsyncedSeq = target;
                        walSynced.signalAll();
                    }
                } else {
                    try {
                        walSynced.await();
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        throw new OlapException("写入等待被中断", e);
                    }
                }
            }
            return frameSeq;
        } finally {
            walLock.unlock();
        }
    }

    private static long partitionOf(TableSchema schema, Object[] values) {
        if (schema.partitionColumn() == null) return 0L;
        int idx = schema.indexOf(schema.partitionColumn());
        Object value = values[idx];
        if (value == null) {
            throw new OlapException("分区列 " + schema.partitionColumn() + " 不能为 null");
        }
        long ts = ((Number) value).longValue();
        long millis = schema.partitionMillis();
        return Math.floorDiv(ts, millis) * millis;
    }

    // ------------------------------------------------------------ 落盘 / 压缩 / 保留

    public void flush() {
        writeLock.lock();
        try {
            ensureOpen();
            if (memory) return;
            boolean wrote = false;
            for (TableData td : tables.values()) {
                boolean tableWrote = flushTable(td);
                wrote |= tableWrote;
            }
            if (wrote || wal.bytes() > 0) {
                // 截断 WAL 必须与并发写入者的帧写入互斥（写锁 → WAL 锁的固定次序，无死锁环）
                walLock.lock();
                try {
                    wal.truncate();
                } finally {
                    walLock.unlock();
                }
                stats.flushes++;
            }
        } finally {
            writeLock.unlock();
        }
    }

    private boolean flushTable(TableData td) {
        boolean wrote = false;
        for (Map.Entry<Long, List<Object[]>> e : td.mem.entrySet()) {
            List<Object[]> rows = e.getValue();
            if (rows.isEmpty()) continue;
            long part = e.getKey();
            long walSeq = td.memSeq.getOrDefault(part, 0L);
            Path file = nextSegmentFile(td, part);
            SegmentCodec.SegmentMeta meta = SegmentCodec.write(file, part, td.schema, rows, sync, walSeq, List.of());
            td.segments.computeIfAbsent(part, k -> new ArrayList<>()).add(meta);
            td.persistedSeq.merge(part, walSeq, Math::max);
            td.memSeq.remove(part);
            rows.clear();
            wrote = true;
        }
        td.mem.entrySet().removeIf(e -> e.getValue().isEmpty());
        return wrote;
    }

    private Path nextSegmentFile(TableData td, long partitionStart) {
        long seq = segmentSeq.incrementAndGet();
        String name = "seg-" + partitionStart + "-" + seq + "-" + System.nanoTime() + ".zol";
        return td.dir.resolve(name);
    }

    /** 合并每个分区内的多个段为一个段（先 flush 内存数据）。 */
    public void compact(String table) {
        writeLock.lock();
        try {
            ensureOpen();
            if (!memory) flush();
            TableData td = requireTableData(table);
            if (memory) return;
            for (Map.Entry<Long, List<SegmentCodec.SegmentMeta>> e : td.segments.entrySet()) {
                List<SegmentCodec.SegmentMeta> list = e.getValue();
                if (list.size() <= 1) continue;
                List<Object[]> allRows = new ArrayList<>();
                for (SegmentCodec.SegmentMeta meta : list) {
                    Object[][] cols = meta.data(td.schema);
                    for (int r = 0; r < meta.rowCount; r++) {
                        Object[] row = new Object[cols.length];
                        for (int c = 0; c < cols.length; c++) row[c] = cols[c][r];
                        allRows.add(row);
                    }
                }
                List<Path> old = new ArrayList<>();
                List<String> oldNames = new ArrayList<>();
                for (SegmentCodec.SegmentMeta meta : list) {
                    old.add(meta.file);
                    oldNames.add(meta.file.getFileName().toString());
                }
                Path file = nextSegmentFile(td, e.getKey());
                long walSeq = td.persistedSeq.getOrDefault(e.getKey(), 0L);
                SegmentCodec.SegmentMeta merged =
                        SegmentCodec.write(file, e.getKey(), td.schema, allRows, sync, walSeq, oldNames);
                List<SegmentCodec.SegmentMeta> replacement = new ArrayList<>();
                replacement.add(merged);
                e.setValue(replacement);
                for (Path p : old) {
                    try {
                        Files.deleteIfExists(p);
                    } catch (IOException ignored) {
                    }
                }
            }
        } finally {
            writeLock.unlock();
        }
    }

    /** 删除分区起点早于 cutoff 的整个分区（先 flush，保证不会从 WAL 复活）。 */
    public int deletePartitionsBefore(String table, long cutoffMillis) {
        writeLock.lock();
        try {
            ensureOpen();
            if (!memory) flush();
            TableData td = requireTableData(table);
            int removed = 0;
            List<Long> keys = new ArrayList<>();
            for (Long key : td.mem.keySet()) if (key < cutoffMillis) keys.add(key);
            for (Long key : td.segments.keySet()) if (key < cutoffMillis && !keys.contains(key)) keys.add(key);
            for (Long key : keys) {
                List<SegmentCodec.SegmentMeta> metas = td.segments.get(key);
                if (metas != null) {
                    // 先删文件（持久化动作），崩溃后不会因段文件仍在而复活分区
                    for (SegmentCodec.SegmentMeta meta : metas) {
                        try {
                            Files.deleteIfExists(meta.file);
                        } catch (IOException ignored) {
                        }
                    }
                }
                td.mem.remove(key);
                td.memSeq.remove(key);
                td.persistedSeq.remove(key);
                td.segments.remove(key);
                removed++;
            }
            return removed;
        } finally {
            writeLock.unlock();
        }
    }

    // ------------------------------------------------------------ 查询

    public List<Map<String, Object>> query(String sql) {
        readLock.lock();
        try {
            ensureOpen();
            stats.queries.incrementAndGet();
            long timeout = maxQueryMillis;
            stats.deadlineNanos(timeout > 0 ? System.nanoTime() + timeout * 1_000_000L : Long.MAX_VALUE);
            try {
                List<Map<String, Object>> out = SqlEngine.execute(this, sql, stats);
                int limit = maxQueryResultRows;
                if (limit > 0 && out.size() > limit) {
                    throw new OlapException("查询结果行数 " + out.size() + " 超过上限 " + limit);
                }
                return out;
            } finally {
                stats.deadlineNanos(Long.MAX_VALUE);
            }
        } finally {
            readLock.unlock();
        }
    }

    public OlapStats stats() {
        readLock.lock();
        try {
            long rows = 0;
            long memoryRows = 0;
            int segments = 0;
            long segmentBytes = 0;
            for (TableData td : tables.values()) {
                memoryRows += td.memoryRows();
                rows += td.memoryRows() + td.segmentRows();
                segments += td.segmentCount();
                segmentBytes += td.segmentBytes();
            }
            return new OlapStats(tables.size(), rows, memoryRows, segments, segmentBytes,
                    wal == null ? 0 : wal.bytes(), stats.flushes, stats.queries.get(), stats.ingestedRows,
                    stats.scannedSegments.get(), stats.prunedSegments.get());
        } finally {
            readLock.unlock();
        }
    }

    // ------------------------------------------------------------ 内部

    TableData tableData(String table) {
        return requireTableData(table);
    }

    boolean isMemory() {
        return memory;
    }

    private TableSchema tableSchemaOrNull(String table) {
        TableData td = table == null ? null : tables.get(norm(table));
        return td == null ? null : td.schema;
    }

    private void appendReplayed(long frameSeq, TableSchema schema, List<Object[]> rows) {
        TableData td = tables.get(norm(schema.name()));
        if (td == null) return;
        for (Object[] row : rows) {
            long partition = partitionOf(td.schema, row);
            if (frameSeq <= td.persistedSeq.getOrDefault(partition, 0L)) continue;
            td.mem.computeIfAbsent(partition, k -> new ArrayList<>()).add(row);
            td.memSeq.merge(partition, frameSeq, Math::max);
        }
    }

    private long maxPersistedSeq() {
        long max = 0;
        for (TableData td : tables.values()) {
            for (long s : td.persistedSeq.values()) max = Math.max(max, s);
        }
        return max;
    }

    private TableData requireTableData(String table) {
        if (table == null) throw new OlapException("表名不能为空");
        TableData td = tables.get(norm(table));
        if (td == null) throw new OlapException("表不存在: " + table);
        return td;
    }

    private void ensureOpen() {
        if (closed) throw new OlapException("OlapDb 已关闭");
    }

    private static String norm(String s) {
        return StringUtil.trimToEmpty(s).toLowerCase(Locale.ROOT);
    }

    private static String hex(String s) {
        byte[] bytes = s.getBytes(StandardCharsets.UTF_8);
        StringBuilder sb = new StringBuilder(bytes.length * 2);
        for (byte b : bytes) sb.append(String.format("%02x", b & 0xFF));
        return sb.toString();
    }

    private void loadCatalog() {
        if (memory || !Files.exists(catalogFile)) return;
        try (DataInputStream in = new DataInputStream(new BufferedInputStream(Files.newInputStream(catalogFile)))) {
            int magic = in.readInt();
            int version = in.readInt();
            if (magic != CATALOG_MAGIC || version != CATALOG_VERSION) {
                throw new OlapException("catalog 文件不合法: " + catalogFile);
            }
            int tableCount = in.readInt();
            for (int t = 0; t < tableCount; t++) {
                String name = Binary.readString(in);
                int colCount = in.readInt();
                List<ColumnDef> cols = new ArrayList<>(colCount);
                for (int c = 0; c < colCount; c++) {
                    String colName = Binary.readString(in);
                    ColumnType type = ColumnType.values()[in.readByte()];
                    boolean nullable = in.readBoolean();
                    cols.add(new ColumnDef(colName, type, nullable));
                }
                String partitionCol = Binary.readString(in);
                long partitionMillis = in.readLong();
                TableSchema.Builder b = TableSchema.builder(name);
                for (ColumnDef c : cols) b.column(c);
                if (partitionCol != null && !partitionCol.isEmpty()) {
                    b.partitionBy(partitionCol, partitionMillis);
                }
                TableSchema schema = b.build();
                String key = norm(name);
                tables.put(key, new TableData(schema, segmentsRoot.resolve("t-" + hex(key))));
            }
        } catch (IOException e) {
            throw new OlapException("读 catalog 失败: " + catalogFile, e);
        }
    }

    private void saveCatalog() {
        if (memory) return;
        try {
            Files.createDirectories(dir);
            Path tmp = catalogFile.resolveSibling("catalog.dat.tmp");
            try (DataOutputStream out = new DataOutputStream(new BufferedOutputStream(Files.newOutputStream(tmp)))) {
                out.writeInt(CATALOG_MAGIC);
                out.writeInt(CATALOG_VERSION);
                out.writeInt(tables.size());
                for (TableData td : tables.values()) {
                    TableSchema schema = td.schema;
                    Binary.writeString(out, schema.name());
                    out.writeInt(schema.columns().size());
                    for (ColumnDef c : schema.columns()) {
                        Binary.writeString(out, c.name());
                        out.writeByte(c.type().ordinal());
                        out.writeBoolean(c.nullable());
                    }
                    Binary.writeString(out, schema.partitionColumn());
                    out.writeLong(schema.partitionMillis());
                }
            }
            if (sync) {
                try (FileChannel ch = FileChannel.open(tmp, StandardOpenOption.WRITE)) {
                    ch.force(true);
                }
            }
            try {
                Files.move(tmp, catalogFile, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
            } catch (IOException e) {
                Files.move(tmp, catalogFile, StandardCopyOption.REPLACE_EXISTING);
            }
            if (sync) syncDirectory(dir);
        } catch (IOException e) {
            throw new OlapException("写 catalog 失败: " + catalogFile, e);
        }
    }

    private static void syncDirectory(Path dir) {
        if (dir == null) return;
        try (FileChannel ch = FileChannel.open(dir, StandardOpenOption.READ)) {
            ch.force(true);
        } catch (IOException ignored) {
        }
    }

    private void loadSegments() {
        for (TableData td : tables.values()) {
            if (td.dir == null || !Files.isDirectory(td.dir)) continue;
            try (Stream<Path> stream = Files.list(td.dir)) {
                List<Path> entries = stream.toList();
                for (Path p : entries) {
                    if (p.getFileName().toString().endsWith(".zol.tmp")) {
                        try {
                            Files.deleteIfExists(p);
                        } catch (IOException ignored) {
                        }
                    }
                }
                List<Path> files = entries.stream()
                        .filter(p -> p.getFileName().toString().startsWith("seg-")
                                && p.getFileName().toString().endsWith(".zol"))
                        .sorted(Comparator.comparing(p -> p.getFileName().toString()))
                        .toList();
                Map<String, SegmentCodec.SegmentMeta> byName = new HashMap<>();
                List<SegmentCodec.SegmentMeta> all = new ArrayList<>();
                for (Path file : files) {
                    SegmentCodec.SegmentMeta meta = SegmentCodec.readMeta(file, td.schema);
                    all.add(meta);
                    byName.put(file.getFileName().toString(), meta);
                }
                Set<String> superseded = new HashSet<>();
                for (SegmentCodec.SegmentMeta meta : all) superseded.addAll(meta.supersedes);
                // 压缩崩溃遗留：新段已落盘但旧段未删，按 supersedes 关系只保留新段并清理旧段
                for (SegmentCodec.SegmentMeta meta : all) {
                    String name = meta.file.getFileName().toString();
                    if (superseded.contains(name)) continue;
                    td.segments.computeIfAbsent(meta.partitionStart, k -> new ArrayList<>()).add(meta);
                    td.persistedSeq.merge(meta.partitionStart, meta.walSeq, Math::max);
                }
                for (String name : superseded) {
                    SegmentCodec.SegmentMeta old = byName.get(name);
                    if (old != null) {
                        try {
                            Files.deleteIfExists(old.file);
                        } catch (IOException ignored) {
                        }
                    }
                }
            } catch (IOException e) {
                throw new OlapException("扫描段目录失败: " + td.dir, e);
            }
        }
    }

    private static void deleteRecursively(Path dir) {
        if (!Files.exists(dir)) return;
        try (Stream<Path> walk = Files.walk(dir)) {
            walk.sorted(Comparator.reverseOrder()).forEach(p -> {
                try {
                    Files.deleteIfExists(p);
                } catch (IOException ignored) {
                }
            });
        } catch (IOException ignored) {
        }
    }

    @Override
    public void close() {
        writeLock.lock();
        try {
            if (closed) return;
            stopAutoFlush();
            try {
                flush();
            } catch (RuntimeException ignored) {
            }
            if (wal != null) wal.close();
            releaseDirLock();
            closed = true;
        } finally {
            writeLock.unlock();
        }
    }

    /** 测试用：模拟进程崩溃——不 flush，只关闭 WAL 句柄并释放目录锁。 */
    void simulateCrash() {
        writeLock.lock();
        try {
            if (closed) return;
            if (wal != null) wal.close();
            releaseDirLock();
            closed = true;
        } finally {
            writeLock.unlock();
        }
    }
}
