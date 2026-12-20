package com.zifang.z.olap;

import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.zip.CRC32;

/**
 * 列式段文件编解码。
 *
 * <p>文件布局：魔数/版本 → 分区起点/行数/列数 → 每列元数据（编码、空值数、min/max、payload 长度与 CRC）
 * → 各列 payload。列数据按列存储：STRING 走字典 + 变长索引，LONG/TIMESTAMP 走 delta + zigzag varint，
 * DOUBLE 走 IEEE 位串，BOOLEAN 走位图；每列头部先放空值位图。
 */
final class SegmentCodec {
    static final int MAGIC = 0x5A4F4C31; // ZOL1
    static final int VERSION = 2;

    enum Encoding {
        PLAIN(0), DICT(1), DELTA(2), BITMAP(3), DOUBLE(4);

        final int code;

        Encoding(int code) {
            this.code = code;
        }

        static Encoding of(int code) {
            for (Encoding e : values()) {
                if (e.code == code) return e;
            }
            throw new OlapException("未知列编码: " + code);
        }
    }

    static final class ColumnMeta {
        final Encoding encoding;
        final int nullCount;
        final boolean hasStats;
        final Object min;
        final Object max;
        final int payloadLen;
        final int payloadCrc;

        ColumnMeta(Encoding encoding, int nullCount, boolean hasStats, Object min, Object max,
                   int payloadLen, int payloadCrc) {
            this.encoding = encoding;
            this.nullCount = nullCount;
            this.hasStats = hasStats;
            this.min = min;
            this.max = max;
            this.payloadLen = payloadLen;
            this.payloadCrc = payloadCrc;
        }
    }

    static final class SegmentMeta {
        final Path file;
        final long partitionStart;
        final int rowCount;
        final List<ColumnMeta> columns;
        final long fileBytes;
        final long walSeq;
        final List<String> supersedes;

        SegmentMeta(Path file, long partitionStart, int rowCount, List<ColumnMeta> columns, long fileBytes,
                    long walSeq, List<String> supersedes) {
            this.file = file;
            this.partitionStart = partitionStart;
            this.rowCount = rowCount;
            this.columns = columns;
            this.fileBytes = fileBytes;
            this.walSeq = walSeq;
            this.supersedes = supersedes == null ? List.of() : List.copyOf(supersedes);
        }

        Object[][] data(TableSchema schema) {
            return data(schema, null);
        }

        /** 按需解码：needed[c]=false 的列不解码（对应位置为 null），needed 为 null 时解码全部列。 */
        Object[][] data(TableSchema schema, boolean[] needed) {
            return loadData(this, schema, needed);
        }

    }

    private SegmentCodec() {
    }

    static SegmentMeta write(Path file, long partitionStart, TableSchema schema, List<Object[]> rows, boolean sync,
                             long walSeq, List<String> supersedes) {
        int rowCount = rows.size();
        if (rowCount == 0) throw new OlapException("不能写入空段");
        int columnCount = schema.columns().size();
        List<Object[]> columnValues = new ArrayList<>(columnCount);
        for (int c = 0; c < columnCount; c++) {
            columnValues.add(new Object[rowCount]);
        }
        for (int r = 0; r < rowCount; r++) {
            Object[] row = rows.get(r);
            for (int c = 0; c < columnCount; c++) {
                columnValues.get(c)[r] = row[c];
            }
        }
        List<ColumnMeta> metas = new ArrayList<>(columnCount);
        List<byte[]> payloads = new ArrayList<>(columnCount);
        for (int c = 0; c < columnCount; c++) {
            ColumnDef def = schema.columns().get(c);
            Object[] values = columnValues.get(c);
            ColumnMeta stat = stats(values, def.type());
            Encoding enc = encodingOf(def.type());
            byte[] payload = encode(values, def.type(), enc);
            CRC32 crc = new CRC32();
            crc.update(payload);
            metas.add(new ColumnMeta(enc, stat.nullCount, stat.hasStats, stat.min, stat.max,
                    payload.length, (int) crc.getValue()));
            payloads.add(payload);
        }
        try {
            Files.createDirectories(file.getParent());
            Path tmp = file.resolveSibling(file.getFileName() + ".tmp");
            try (DataOutputStream out = new DataOutputStream(new BufferedOutputStream(Files.newOutputStream(tmp)))) {
                out.writeInt(MAGIC);
                out.writeInt(VERSION);
                out.writeLong(partitionStart);
                out.writeInt(rowCount);
                out.writeInt(columnCount);
                out.writeLong(walSeq);
                List<String> sup = supersedes == null ? List.of() : supersedes;
                out.writeInt(sup.size());
                for (String name : sup) Binary.writeString(out, name);
                for (int c = 0; c < columnCount; c++) {
                    ColumnDef def = schema.columns().get(c);
                    ColumnMeta m = metas.get(c);
                    Binary.writeString(out, def.name());
                    out.writeByte(def.type().ordinal());
                    out.writeByte(m.encoding.code);
                    out.writeInt(m.nullCount);
                    out.writeBoolean(m.hasStats);
                    if (m.hasStats) {
                        writeStat(out, def.type(), m.min);
                        writeStat(out, def.type(), m.max);
                    }
                    out.writeInt(m.payloadLen);
                    out.writeInt(m.payloadCrc);
                }
                for (byte[] payload : payloads) {
                    out.write(payload);
                }
            }
            if (sync) {
                try (FileChannel ch = FileChannel.open(tmp, StandardOpenOption.WRITE)) {
                    ch.force(true);
                }
            }
            try {
                Files.move(tmp, file, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
            } catch (IOException e) {
                Files.move(tmp, file, StandardCopyOption.REPLACE_EXISTING);
            }
            if (sync) syncDirectory(file.toAbsolutePath().getParent());
            return new SegmentMeta(file, partitionStart, rowCount, metas, Files.size(file), walSeq, supersedes);
        } catch (IOException e) {
            throw new OlapException("写列式段失败: " + file, e);
        }
    }

    static SegmentMeta readMeta(Path file, TableSchema schema) {
        try (DataInputStream in = new DataInputStream(new BufferedInputStream(Files.newInputStream(file)))) {
            int magic = in.readInt();
            int version = in.readInt();
            if (magic != MAGIC || version != VERSION) {
                throw new OlapException("段文件头不合法: " + file);
            }
            long partitionStart = in.readLong();
            int rowCount = in.readInt();
            int columnCount = in.readInt();
            if (columnCount != schema.columns().size()) {
                throw new OlapException("段列数与表结构不一致: " + file);
            }
            long walSeq = in.readLong();
            int supCount = in.readInt();
            if (supCount < 0) throw new OlapException("段 supersedes 数量非法: " + file);
            List<String> supersedes = new ArrayList<>(supCount);
            for (int i = 0; i < supCount; i++) supersedes.add(Binary.readString(in));
            List<ColumnMeta> metas = new ArrayList<>(columnCount);
            for (int c = 0; c < columnCount; c++) {
                String name = Binary.readString(in);
                int typeOrdinal = in.readByte();
                int encCode = in.readByte();
                ColumnDef def = schema.columns().get(c);
                if (name == null || !name.equalsIgnoreCase(def.name()) || typeOrdinal != def.type().ordinal()) {
                    throw new OlapException("段列元数据与表结构不一致: " + file + " 列=" + name);
                }
                int nullCount = in.readInt();
                boolean hasStats = in.readBoolean();
                Object min = null;
                Object max = null;
                if (hasStats) {
                    min = readStat(in, def.type());
                    max = readStat(in, def.type());
                }
                int payloadLen = in.readInt();
                int payloadCrc = in.readInt();
                if (payloadLen < 0) throw new OlapException("段 payload 长度非法: " + file);
                metas.add(new ColumnMeta(Encoding.of(encCode), nullCount, hasStats, min, max,
                        payloadLen, payloadCrc));
            }
            return new SegmentMeta(file, partitionStart, rowCount, metas, Files.size(file), walSeq, supersedes);
        } catch (IOException e) {
            throw new OlapException("读列式段元数据失败: " + file, e);
        }
    }

    private static void syncDirectory(Path dir) {
        if (dir == null) return;
        try (FileChannel ch = FileChannel.open(dir, StandardOpenOption.READ)) {
            ch.force(true);
        } catch (IOException ignored) {
        }
    }

    private static Object[][] loadData(SegmentMeta meta, TableSchema schema, boolean[] needed) {
        int columnCount = schema.columns().size();
        Object[][] out = new Object[columnCount][meta.rowCount];
        try (DataInputStream in = new DataInputStream(new BufferedInputStream(Files.newInputStream(meta.file)))) {
            int magic = in.readInt();
            int version = in.readInt();
            if (magic != MAGIC || version != VERSION) {
                throw new OlapException("段文件头不合法: " + meta.file);
            }
            in.readLong();
            int rowCount = in.readInt();
            in.readInt();
            if (rowCount != meta.rowCount) throw new OlapException("段行数已变化: " + meta.file);
            in.readLong();
            int supCount = in.readInt();
            for (int i = 0; i < supCount; i++) Binary.readString(in);
            for (int c = 0; c < columnCount; c++) {
                Binary.readString(in);
                in.readByte();
                in.readByte();
                in.readInt();
                if (in.readBoolean()) {
                    ColumnDef def = schema.columns().get(c);
                    readStat(in, def.type());
                    readStat(in, def.type());
                }
                in.readInt();
                in.readInt();
            }
            for (int c = 0; c < columnCount; c++) {
                ColumnMeta cm = meta.columns.get(c);
                if (needed != null && !needed[c]) {
                    in.skipNBytes(cm.payloadLen);
                    continue;
                }
                byte[] payload = new byte[cm.payloadLen];
                in.readFully(payload);
                CRC32 crc = new CRC32();
                crc.update(payload);
                if ((int) crc.getValue() != cm.payloadCrc) {
                    throw new OlapException("段列校验失败: " + meta.file + " 列=" + schema.columns().get(c).name());
                }
                out[c] = decode(payload, rowCount, schema.columns().get(c), cm);
            }
        } catch (IOException e) {
            throw new OlapException("读列式段数据失败: " + meta.file, e);
        }
        return out;
    }

    private static Encoding encodingOf(ColumnType type) {
        switch (type) {
            case STRING:
                return Encoding.DICT;
            case LONG:
            case TIMESTAMP:
                return Encoding.DELTA;
            case DOUBLE:
                return Encoding.DOUBLE;
            case BOOLEAN:
                return Encoding.BITMAP;
            default:
                return Encoding.PLAIN;
        }
    }

    private static ColumnMeta stats(Object[] values, ColumnType type) {
        int nulls = 0;
        Object min = null;
        Object max = null;
        for (Object v : values) {
            if (v == null) {
                nulls++;
                continue;
            }
            if (min == null || compare(v, min) < 0) min = v;
            if (max == null || compare(v, max) > 0) max = v;
        }
        return new ColumnMeta(Encoding.PLAIN, nulls, min != null, min, max, 0, 0);
    }

    @SuppressWarnings({"unchecked", "rawtypes"})
    static int compare(Object a, Object b) {
        if (a == null && b == null) return 0;
        if (a == null) return -1;
        if (b == null) return 1;
        if (a instanceof Number na && b instanceof Number nb) {
            if (a instanceof Double || b instanceof Double || a instanceof Float || b instanceof Float) {
                return Double.compare(na.doubleValue(), nb.doubleValue());
            }
            return Long.compare(na.longValue(), nb.longValue());
        }
        if (a instanceof Boolean ba && b instanceof Boolean bb) {
            return Boolean.compare(ba, bb);
        }
        if (a instanceof Comparable ca && a.getClass().isInstance(b)) {
            return ca.compareTo(b);
        }
        return String.valueOf(a).compareTo(String.valueOf(b));
    }

    private static byte[] encode(Object[] values, ColumnType type, Encoding enc) {
        int n = values.length;
        int bitmapLen = (n + 7) / 8;
        byte[] nullBits = new byte[bitmapLen];
        for (int i = 0; i < n; i++) {
            if (values[i] == null) {
                nullBits[i >> 3] |= (byte) (1 << (i & 7));
            }
        }
        ByteArrayOutputStream out = new ByteArrayOutputStream(Math.max(16, n));
        try {
            out.write(nullBits);
            if (enc == Encoding.DICT) {
                Map<String, Integer> dict = new LinkedHashMap<>();
                List<String> entries = new ArrayList<>();
                ByteArrayOutputStream idx = new ByteArrayOutputStream();
                for (Object v : values) {
                    if (v == null) continue;
                    String s = (String) v;
                    Integer id = dict.get(s);
                    if (id == null) {
                        id = entries.size();
                        dict.put(s, id);
                        entries.add(s);
                    }
                    Binary.writeVarInt(idx, id);
                }
                DataOutputStream d = new DataOutputStream(out);
                d.writeInt(entries.size());
                for (String entry : entries) {
                    Binary.writeString(d, entry);
                }
                d.write(idx.toByteArray());
            }
            else if (enc == Encoding.DELTA) {
                DataOutputStream d = new DataOutputStream(out);
                long prev = 0;
                boolean first = true;
                for (Object v : values) {
                    if (v == null) continue;
                    long cur = ((Number) v).longValue();
                    if (first) {
                        writeLongVar(out, cur);
                        first = false;
                    } else {
                        Binary.writeVarLong(out, cur - prev);
                    }
                    prev = cur;
                }
            } else if (enc == Encoding.DOUBLE) {
                DataOutputStream d = new DataOutputStream(out);
                for (Object v : values) {
                    if (v == null) continue;
                    d.writeLong(Double.doubleToLongBits(((Number) v).doubleValue()));
                }
            } else if (enc == Encoding.BITMAP) {
                byte[] bits = new byte[bitmapLen];
                for (int i = 0; i < n; i++) {
                    if (Boolean.TRUE.equals(values[i])) {
                        bits[i >> 3] |= (byte) (1 << (i & 7));
                    }
                }
                out.write(bits);
            } else {
                throw new OlapException("不支持的列编码: " + enc);
            }
        } catch (IOException e) {
            throw new OlapException("列编码失败", e);
        }
        return out.toByteArray();
    }

    private static Object[] decode(byte[] payload, int rowCount, ColumnDef def, ColumnMeta cm) {
        Object[] out = new Object[rowCount];
        if (rowCount == 0) return out;
        int bitmapLen = (rowCount + 7) / 8;
        if (payload.length < bitmapLen) throw new OlapException("段 payload 过短: 列=" + def.name());
        DataInputStream in = new DataInputStream(new ByteArrayInputStream(payload));
        try {
            byte[] nullBits = new byte[bitmapLen];
            in.readFully(nullBits);
            if (cm.encoding == Encoding.DICT) {
                int dictSize = in.readInt();
                List<String> dict = new ArrayList<>(dictSize);
                for (int i = 0; i < dictSize; i++) {
                    dict.add(Binary.readString(in));
                }
                for (int i = 0; i < rowCount; i++) {
                    if (isNull(nullBits, i)) continue;
                    int id = Binary.readVarInt(in);
                    if (id < 0 || id >= dict.size()) throw new OlapException("字典索引越界: " + id);
                    out[i] = dict.get(id);
                }
            } else if (cm.encoding == Encoding.DELTA) {
                long prev = 0;
                boolean first = true;
                for (int i = 0; i < rowCount; i++) {
                    if (isNull(nullBits, i)) continue;
                    long cur;
                    if (first) {
                        cur = readLongVar(in);
                        first = false;
                    } else {
                        cur = prev + Binary.readVarLong(in);
                    }
                    prev = cur;
                    out[i] = def.type() == ColumnType.TIMESTAMP ? Long.valueOf(cur) : Long.valueOf(cur);
                }
            } else if (cm.encoding == Encoding.DOUBLE) {
                for (int i = 0; i < rowCount; i++) {
                    if (isNull(nullBits, i)) continue;
                    out[i] = Double.longBitsToDouble(in.readLong());
                }
            } else if (cm.encoding == Encoding.BITMAP) {
                byte[] bits = new byte[bitmapLen];
                in.readFully(bits);
                for (int i = 0; i < rowCount; i++) {
                    if (isNull(nullBits, i)) continue;
                    out[i] = (bits[i >> 3] & (1 << (i & 7))) != 0;
                }
            } else {
                throw new OlapException("不支持的列编码: " + cm.encoding);
            }
        } catch (IOException e) {
            throw new OlapException("列解码失败: 列=" + def.name(), e);
        }
        return out;
    }

    private static boolean isNull(byte[] bits, int i) {
        return (bits[i >> 3] & (1 << (i & 7))) != 0;
    }

    private static void writeLongVar(ByteArrayOutputStream out, long value) {
        // 首个值用定长 8 字节，避免 zigzag 编码的边界问题
        byte[] b = new byte[8];
        for (int i = 7; i >= 0; i--) {
            b[i] = (byte) (value & 0xFF);
            value >>>= 8;
        }
        out.write(b, 0, 8);
    }

    private static long readLongVar(DataInputStream in) throws IOException {
        return in.readLong();
    }

    private static void writeStat(DataOutputStream out, ColumnType type, Object value) throws IOException {
        switch (type) {
            case STRING:
                Binary.writeString(out, (String) value);
                break;
            case LONG:
            case TIMESTAMP:
                out.writeLong(((Number) value).longValue());
                break;
            case DOUBLE:
                out.writeDouble(((Number) value).doubleValue());
                break;
            case BOOLEAN:
                out.writeBoolean((Boolean) value);
                break;
            default:
                throw new OlapException("未知列类型: " + type);
        }
    }

    private static Object readStat(DataInputStream in, ColumnType type) throws IOException {
        switch (type) {
            case STRING:
                return Binary.readString(in);
            case LONG:
            case TIMESTAMP:
                return in.readLong();
            case DOUBLE:
                return in.readDouble();
            case BOOLEAN:
                return in.readBoolean();
            default:
                throw new OlapException("未知列类型: " + type);
        }
    }
}
