package com.zifang.z.olap;

import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.Closeable;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.EOFException;
import java.io.FileOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.function.Function;
import java.util.zip.CRC32;

/**
 * 追加写 WAL：帧格式 [magic][seq][payloadLen][crc32][payload]。
 * 帧写入与 fsync 分离：{@link #append} 只写缓冲并刷到 OS 页缓存，调用方按组提交策略决定何时
 * {@link #fsync}（多帧可共享一次 fsync）。打开时重放并截断崩溃产生的半截/损坏尾帧；
 * seq 单调递增，段文件记录已持久化的最大 seq，重放时跳过 seq 不大于段记录值的帧，
 * 保证 flush/compact 中途崩溃不重复计数。payload 携带 schema 指纹（版本 + 列类型序列），
 * 表被删除/重建后旧帧在重放时跳过，不会串进同名新表。
 */
final class Wal implements Closeable {
    static final int MAGIC = 0x5A4F4C58; // ZOLX
    private static final int PAYLOAD_VERSION = 2;
    private static final int MAX_FRAME = 256 * 1024 * 1024;
    private static final int FRAME_HEADER = 20;

    private final Path file;
    private final boolean sync;
    private FileOutputStream rawOut;
    private OutputStream out;
    private long bytes;
    private long seq;

    Wal(Path file, boolean sync, long initialSeq) {
        this.file = file;
        this.sync = sync;
        this.seq = Math.max(0L, initialSeq);
    }

    long bytes() {
        return bytes;
    }

    long seq() {
        return seq;
    }

    /** 写入一帧并刷到 OS 页缓存（不 fsync），返回分配的帧 seq。 */
    long append(TableSchema schema, List<Object[]> rows) {
        if (rows.isEmpty()) return 0;
        byte[] payload = encodePayload(schema, rows);
        CRC32 crc = new CRC32();
        crc.update(payload);
        try {
            if (out == null) {
                Files.createDirectories(file.getParent());
                rawOut = new FileOutputStream(file.toFile(), true);
                out = new BufferedOutputStream(rawOut, 64 * 1024);
            }
            long frameSeq = ++seq;
            DataOutputStream d = new DataOutputStream(out);
            d.writeInt(MAGIC);
            d.writeLong(frameSeq);
            d.writeInt(payload.length);
            d.writeInt((int) crc.getValue());
            d.write(payload);
            d.flush();
            bytes += FRAME_HEADER + payload.length;
            return frameSeq;
        } catch (IOException e) {
            seq--;
            throw new OlapException("写 WAL 失败: " + file, e);
        }
    }

    /** 把已写入的帧持久化到磁盘（含此前所有已刷到页缓存的帧）。 */
    void fsync() {
        if (rawOut == null) return;
        try {
            rawOut.getFD().sync();
        } catch (IOException e) {
            throw new OlapException("WAL fsync 失败: " + file, e);
        }
    }

    private static byte[] encodePayload(TableSchema schema, List<Object[]> rows) {
        ByteArrayOutputStream bos = new ByteArrayOutputStream(256 + rows.size() * 64);
        try (DataOutputStream out = new DataOutputStream(bos)) {
            Binary.writeString(out, schema.name());
            out.writeInt(PAYLOAD_VERSION);
            List<ColumnDef> columns = schema.columns();
            out.writeInt(columns.size());
            for (ColumnDef column : columns) {
                out.writeByte(column.type().ordinal());
            }
            out.writeInt(rows.size());
            for (Object[] row : rows) {
                for (int c = 0; c < columns.size(); c++) {
                    Object value = row[c];
                    if (value == null) {
                        out.writeBoolean(false);
                        continue;
                    }
                    out.writeBoolean(true);
                    ColumnType type = columns.get(c).type();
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
            }
        } catch (IOException e) {
            throw new OlapException("WAL 编码失败", e);
        }
        return bos.toByteArray();
    }

    /** 帧重放回调：seq 单调递增，供上层按「已落盘 seq」去重。 */
    interface FrameSink {
        void accept(long seq, TableSchema schema, List<Object[]> rows);
    }

    /**
     * 重放 WAL 到内存表，返回有效字节数并截断尾部的半截/损坏帧。
     */
    long replay(Function<String, TableSchema> schemas, FrameSink sink) {
        if (!Files.exists(file)) return 0;
        long lastGood = 0;
        try (InputStream raw = Files.newInputStream(file);
             DataInputStream in = new DataInputStream(new BufferedInputStream(raw))) {
            while (true) {
                int magic;
                try {
                    magic = in.readInt();
                } catch (EOFException e) {
                    break;
                }
                long frameSeq;
                int payloadLen;
                int expectedCrc;
                try {
                    frameSeq = in.readLong();
                    payloadLen = in.readInt();
                    expectedCrc = in.readInt();
                } catch (EOFException e) {
                    break;
                }
                if (magic != MAGIC || frameSeq <= 0 || payloadLen < 0 || payloadLen > MAX_FRAME) {
                    break;
                }
                byte[] payload = new byte[payloadLen];
                int read = in.readNBytes(payload, 0, payloadLen);
                if (read < payloadLen) {
                    break;
                }
                CRC32 crc = new CRC32();
                crc.update(payload);
                if ((int) crc.getValue() != expectedCrc) {
                    break;
                }
                Decoded decoded;
                try {
                    decoded = decodePayload(payload, schemas);
                } catch (RuntimeException | IOException e) {
                    break;
                }
                if (decoded != null) {
                    sink.accept(frameSeq, decoded.schema, decoded.rows);
                }
                if (frameSeq > seq) seq = frameSeq;
                lastGood += FRAME_HEADER + payloadLen;
            }
        } catch (IOException e) {
            throw new OlapException("读 WAL 失败: " + file, e);
        }
        try {
            long size = Files.size(file);
            if (size > lastGood) {
                try (FileOutputStream fos = new FileOutputStream(file.toFile(), true)) {
                    fos.getChannel().truncate(lastGood);
                    if (sync) fos.getFD().sync();
                }
            }
            bytes = lastGood;
        } catch (IOException e) {
            throw new OlapException("截断 WAL 失败: " + file, e);
        }
        return lastGood;
    }

    private static final class Decoded {
        final TableSchema schema;
        final List<Object[]> rows;

        Decoded(TableSchema schema, List<Object[]> rows) {
            this.schema = schema;
            this.rows = rows;
        }
    }

    private static Decoded decodePayload(byte[] payload, Function<String, TableSchema> schemas) throws IOException {
        DataInputStream in = new DataInputStream(new ByteArrayInputStream(payload));
        String table = Binary.readString(in);
        TableSchema schema = table == null ? null : schemas.apply(table);
        if (schema == null) {
            // 表已被删除：该帧视作有效但无落点，跳过而不是当作损坏截断后续帧
            return null;
        }
        int payloadVersion = in.readInt();
        if (payloadVersion != PAYLOAD_VERSION) {
            return null;
        }
        int colCount = in.readInt();
        List<ColumnDef> columns = schema.columns();
        if (colCount != columns.size()) {
            // 同名表已按不同结构重建：旧帧不重放进新表
            return null;
        }
        for (int c = 0; c < colCount; c++) {
            if (in.readByte() != columns.get(c).type().ordinal()) {
                return null;
            }
        }
        int rowCount = in.readInt();
        if (rowCount < 0) throw new IOException("WAL 行数非法");
        List<Object[]> rows = new ArrayList<>(rowCount);
        for (int r = 0; r < rowCount; r++) {
            Object[] row = new Object[columns.size()];
            for (int c = 0; c < columns.size(); c++) {
                if (!in.readBoolean()) {
                    row[c] = null;
                    continue;
                }
                ColumnType type = columns.get(c).type();
                switch (type) {
                    case STRING:
                        row[c] = Binary.readString(in);
                        break;
                    case LONG:
                    case TIMESTAMP:
                        row[c] = in.readLong();
                        break;
                    case DOUBLE:
                        row[c] = in.readDouble();
                        break;
                    case BOOLEAN:
                        row[c] = in.readBoolean();
                        break;
                    default:
                        throw new IOException("未知列类型: " + type);
                }
            }
            rows.add(row);
        }
        return new Decoded(schema, rows);
    }

    void truncate() {
        try {
            close();
            if (Files.exists(file)) {
                try (FileOutputStream fos = new FileOutputStream(file.toFile(), false)) {
                    fos.getChannel().truncate(0);
                    if (sync) fos.getFD().sync();
                }
            }
            bytes = 0;
        } catch (IOException e) {
            throw new OlapException("清空 WAL 失败: " + file, e);
        }
    }

    @Override
    public void close() {
        if (out != null) {
            try {
                out.close();
            } catch (IOException ignored) {
            }
            out = null;
            rawOut = null;
        }
    }
}
