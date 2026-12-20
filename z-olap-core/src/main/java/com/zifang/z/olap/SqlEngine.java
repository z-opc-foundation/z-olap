package com.zifang.z.olap;

import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;

/**
 * SQL 子集解析与执行。
 *
 * <p>支持：SELECT [DISTINCT] 列/聚合/表达式 [AS 别名] FROM 表 [WHERE 条件]
 * [GROUP BY 列/BUCKET] [ORDER BY 输出列 ASC|DESC] [LIMIT n [OFFSET m]]。
 * 聚合：COUNT(*), COUNT(col), COUNT(DISTINCT col), SUM, AVG, MIN, MAX；时间桶：BUCKET(col, millis)。
 * 条件：比较 (= != <> < <= > >=)，AND/OR/NOT，IS [NOT] NULL，[NOT] IN，[NOT] BETWEEN，[NOT] LIKE。
 */
final class SqlEngine {

    private SqlEngine() {
    }

    static List<Map<String, Object>> execute(OlapDb db, String sql, OlapDb.OlapStatsRecorder recorder) {
        if (db == null) throw new OlapException("OlapDb 不能为空");
        if (sql == null || sql.trim().isEmpty()) throw new OlapException("SQL 不能为空");
        QuerySpec spec = new Parser(sql).parse();
        OlapDb.TableData td = db.tableData(spec.table);
        BoundQuery q = bind(spec, td.schema);
        return execute(q, td, recorder);
    }

    // ------------------------------------------------------------ AST

    enum AggType { COUNT, SUM, AVG, MIN, MAX }

    sealed interface Expr permits ColumnExpr, BucketExpr, AggExpr, StarExpr {
    }

    record ColumnExpr(String name, String alias) implements Expr {
    }

    record BucketExpr(String column, long millis, String alias) implements Expr {
    }

    record AggExpr(AggType type, String column, boolean distinct, boolean star, String alias) implements Expr {
    }

    record StarExpr() implements Expr {
    }

    record OrderTerm(Expr expr, boolean desc) {
    }

    record QuerySpec(String table, boolean distinct, List<Expr> select, Cond where,
                     List<Expr> groupBy, List<OrderTerm> orderBy, long limit, long offset) {
    }

    sealed interface Cond permits AndCond, OrCond, NotCond, CompareCond, IsNullCond,
            InCond, BetweenCond, LikeCond {
        int col();

        default int[] columns() {
            return new int[]{col()};
        }
    }

    record AndCond(Cond left, Cond right) implements Cond {
        @Override public int col() { return -1; }

        @Override public int[] columns() {
            int[] a = left.columns();
            int[] b = right.columns();
            int[] out = new int[a.length + b.length];
            System.arraycopy(a, 0, out, 0, a.length);
            System.arraycopy(b, 0, out, a.length, b.length);
            return out;
        }
    }

    record OrCond(Cond left, Cond right) implements Cond {
        @Override public int col() { return -1; }

        @Override public int[] columns() {
            int[] a = left.columns();
            int[] b = right.columns();
            int[] out = new int[a.length + b.length];
            System.arraycopy(a, 0, out, 0, a.length);
            System.arraycopy(b, 0, out, a.length, b.length);
            return out;
        }
    }

    record NotCond(Cond inner) implements Cond {
        @Override public int col() { return inner.col(); }

        @Override public int[] columns() {
            return inner.columns();
        }
    }

    record CompareCond(int col, String name, String op, Object literal) implements Cond {
    }

    record IsNullCond(int col, String name, boolean not) implements Cond {
    }

    record InCond(int col, String name, List<Object> values, boolean not) implements Cond {
    }

    record BetweenCond(int col, String name, Object low, Object high, boolean not) implements Cond {
    }

    record LikeCond(int col, String name, String pattern, boolean not) implements Cond {
    }

    private record BoundSelect(String label, Kind kind, int col, long millis, AggType agg,
                               boolean distinct, boolean star) {
        enum Kind { COLUMN, BUCKET, AGG }
    }

    private record BoundOrder(int outputIndex, boolean desc) {
    }

    private record BoundQuery(TableSchema schema, String table, boolean distinct,
                              List<BoundSelect> select, Cond where,
                              List<Expr> groupBy, List<BoundOrder> orderBy,
                              long limit, long offset) {
    }

    // ------------------------------------------------------------ 绑定

    private static BoundQuery bind(QuerySpec spec, TableSchema schema) {
        String table = schema.name();
        List<BoundSelect> select = new ArrayList<>();
        for (Expr e : spec.select) {
            if (e instanceof StarExpr) {
                for (ColumnDef def : schema.columns()) {
                    select.add(new BoundSelect(def.name(), BoundSelect.Kind.COLUMN,
                            schema.indexOf(def.name()), 0, null, false, false));
                }
            } else if (e instanceof ColumnExpr c) {
                int idx = requireColumn(schema, c.name());
                select.add(new BoundSelect(label(c.alias(), schema.columns().get(idx).name()),
                        BoundSelect.Kind.COLUMN, idx, 0, null, false, false));
            } else if (e instanceof BucketExpr b) {
                int idx = requireColumn(schema, b.column());
                ColumnType type = schema.columns().get(idx).type();
                if (type != ColumnType.LONG && type != ColumnType.TIMESTAMP) {
                    throw new OlapException("BUCKET 仅支持 LONG/TIMESTAMP 列: " + b.column());
                }
                if (b.millis() <= 0) throw new OlapException("BUCKET 间隔必须大于 0");
                select.add(new BoundSelect(label(b.alias(), "bucket(" + schema.columns().get(idx).name() + ")"),
                        BoundSelect.Kind.BUCKET, idx, b.millis(), null, false, false));
            } else if (e instanceof AggExpr a) {
                int idx = a.star() ? -1 : requireColumn(schema, a.column());
                if (a.type() != AggType.COUNT && a.star()) {
                    throw new OlapException("仅 COUNT 支持 * 参数");
                }
                if (a.type() == AggType.SUM || a.type() == AggType.AVG) {
                    if (idx < 0) throw new OlapException(a.type() + " 需要列参数");
                    if (!schema.columns().get(idx).type().isNumeric()) {
                        throw new OlapException(a.type() + " 仅支持数值/时间列: " + a.column());
                    }
                }
                String defaultLabel = switch (a.type()) {
                    case COUNT -> a.star() ? "count(*)" : "count(" + schema.columns().get(idx).name() + ")";
                    case SUM -> "sum(" + schema.columns().get(idx).name() + ")";
                    case AVG -> "avg(" + schema.columns().get(idx).name() + ")";
                    case MIN -> "min(" + schema.columns().get(idx).name() + ")";
                    case MAX -> "max(" + schema.columns().get(idx).name() + ")";
                };
                select.add(new BoundSelect(label(a.alias(), defaultLabel), BoundSelect.Kind.AGG,
                        idx, 0, a.type(), a.distinct(), a.star()));
            } else {
                throw new OlapException("不支持的 SELECT 表达式: " + e);
            }
        }
        if (select.isEmpty()) throw new OlapException("SELECT 至少需要一项");

        Cond where = spec.where == null ? null : bindCond(spec.where, schema);

        List<Expr> groupBy = new ArrayList<>();
        for (Expr e : spec.groupBy) {
            if (e instanceof ColumnExpr c) {
                int idx = requireColumn(schema, c.name());
                groupBy.add(new ColumnExpr(schema.columns().get(idx).name(), null));
            } else if (e instanceof BucketExpr b) {
                int idx = requireColumn(schema, b.column());
                ColumnType type = schema.columns().get(idx).type();
                if (type != ColumnType.LONG && type != ColumnType.TIMESTAMP) {
                    throw new OlapException("BUCKET 仅支持 LONG/TIMESTAMP 列: " + b.column());
                }
                if (b.millis() <= 0) throw new OlapException("BUCKET 间隔必须大于 0");
                groupBy.add(new BucketExpr(schema.columns().get(idx).name(), b.millis(), null));
            } else {
                throw new OlapException("GROUP BY 仅支持列或 BUCKET(列, 毫秒)");
            }
        }

        boolean grouped = !groupBy.isEmpty() || select.stream().anyMatch(s -> s.kind() == BoundSelect.Kind.AGG);
        if (grouped) {
            for (Expr e : spec.select) {
                if (e instanceof AggExpr) continue;
                if (e instanceof StarExpr) throw new OlapException("聚合查询不支持 SELECT *");
                Expr normalized = normalizeExpr(e, schema);
                if (!containsExpr(groupBy, normalized)) {
                    throw new OlapException("非聚合列必须出现在 GROUP BY 中: " + describeExpr(e));
                }
            }
        }

        List<BoundOrder> orderBy = new ArrayList<>();
        for (OrderTerm term : spec.orderBy) {
            orderBy.add(new BoundOrder(resolveOrder(term.expr(), select, spec.select, schema), term.desc()));
        }
        return new BoundQuery(schema, table, spec.distinct, select, where, groupBy, orderBy,
                spec.limit, spec.offset);
    }

    private static Cond bindCond(Cond cond, TableSchema schema) {
        if (cond instanceof AndCond a) {
            return new AndCond(bindCond(a.left(), schema), bindCond(a.right(), schema));
        }
        if (cond instanceof OrCond o) {
            return new OrCond(bindCond(o.left(), schema), bindCond(o.right(), schema));
        }
        if (cond instanceof NotCond n) {
            return new NotCond(bindCond(n.inner(), schema));
        }
        if (cond instanceof CompareCond c) {
            int idx = requireColumn(schema, c.name());
            Object lit = literalFor(schema.columns().get(idx).type(), c.literal(), c.name());
            return new CompareCond(idx, schema.columns().get(idx).name(), c.op(), lit);
        }
        if (cond instanceof IsNullCond c) {
            int idx = requireColumn(schema, c.name());
            return new IsNullCond(idx, schema.columns().get(idx).name(), c.not());
        }
        if (cond instanceof InCond c) {
            int idx = requireColumn(schema, c.name());
            ColumnType type = schema.columns().get(idx).type();
            List<Object> vals = new ArrayList<>();
            for (Object v : c.values()) {
                if (v == null) throw new OlapException("IN 列表不支持 NULL");
                vals.add(literalFor(type, v, c.name()));
            }
            if (vals.isEmpty()) throw new OlapException("IN 列表不能为空");
            return new InCond(idx, schema.columns().get(idx).name(), vals, c.not());
        }
        if (cond instanceof BetweenCond c) {
            int idx = requireColumn(schema, c.name());
            ColumnType type = schema.columns().get(idx).type();
            return new BetweenCond(idx, schema.columns().get(idx).name(),
                    literalFor(type, c.low(), c.name()), literalFor(type, c.high(), c.name()), c.not());
        }
        if (cond instanceof LikeCond c) {
            int idx = requireColumn(schema, c.name());
            ColumnType type = schema.columns().get(idx).type();
            if (type != ColumnType.STRING) throw new OlapException("LIKE 仅支持 STRING 列: " + c.name());
            return new LikeCond(idx, schema.columns().get(idx).name(), c.pattern(), c.not());
        }
        throw new OlapException("不支持的条件表达式");
    }

    private static Expr normalizeExpr(Expr e, TableSchema schema) {
        if (e instanceof ColumnExpr c) {
            int idx = requireColumn(schema, c.name());
            return new ColumnExpr(schema.columns().get(idx).name(), null);
        }
        if (e instanceof BucketExpr b) {
            int idx = requireColumn(schema, b.column());
            return new BucketExpr(schema.columns().get(idx).name(), b.millis(), null);
        }
        return e;
    }

    private static boolean containsExpr(List<Expr> list, Expr target) {
        for (Expr e : list) {
            if (e.equals(target)) return true;
        }
        return false;
    }

    private static int resolveOrder(Expr expr, List<BoundSelect> select, List<Expr> rawSelect,
                                    TableSchema schema) {
        if (expr instanceof ColumnExpr c) {
            String name = c.name().trim();
            try {
                int ordinal = Integer.parseInt(name);
                if (ordinal >= 1 && ordinal <= select.size()) return ordinal - 1;
                throw new OlapException("ORDER BY 序号越界: " + name);
            } catch (NumberFormatException ignored) {
            }
            for (int i = 0; i < select.size(); i++) {
                if (select.get(i).label().equalsIgnoreCase(name)) return i;
            }
            int colIdx = requireColumn(schema, name);
            for (int i = 0; i < select.size(); i++) {
                BoundSelect s = select.get(i);
                if (s.kind() == BoundSelect.Kind.COLUMN && s.col() == colIdx) return i;
            }
            throw new OlapException("ORDER BY 列必须出现在 SELECT 输出中: " + name);
        }
        Expr normalized = normalizeExpr(expr, schema);
        if (expr instanceof BucketExpr) {
            for (int i = 0; i < select.size(); i++) {
                BoundSelect s = select.get(i);
                if (s.kind() == BoundSelect.Kind.BUCKET && s.millis() == ((BucketExpr) normalized).millis()
                        && schema.columns().get(s.col()).name().equalsIgnoreCase(((BucketExpr) normalized).column())) {
                    return i;
                }
            }
        }
        if (expr instanceof AggExpr a) {
            for (int i = 0; i < select.size(); i++) {
                BoundSelect s = select.get(i);
                if (s.kind() == BoundSelect.Kind.AGG && s.agg() == a.type()
                        && s.distinct() == a.distinct() && s.star() == a.star()) {
                    if (a.star()) return i;
                    int idx = requireColumn(schema, a.column());
                    if (s.col() == idx) return i;
                }
            }
        }
        throw new OlapException("ORDER BY 表达式必须是输出列/别名或序号: " + describeExpr(expr));
    }

    private static int requireColumn(TableSchema schema, String name) {
        int idx = schema.indexOf(name);
        if (idx < 0) throw new OlapException("表 " + schema.name() + " 不存在列: " + name);
        return idx;
    }

    private static Object literalFor(ColumnType type, Object lit, String column) {
        if (lit == null) return null;
        try {
            return type.coerce(lit, column);
        } catch (OlapException e) {
            throw new OlapException("列 " + column + " 的条件常量类型不匹配: " + lit);
        }
    }

    private static String label(String alias, String fallback) {
        return alias != null && !alias.isBlank() ? alias : fallback;
    }

    private static String describeExpr(Expr e) {
        if (e instanceof ColumnExpr c) return c.name();
        if (e instanceof BucketExpr b) return "bucket(" + b.column() + "," + b.millis() + ")";
        if (e instanceof AggExpr a) return a.type().name().toLowerCase(Locale.ROOT) + "(" + (a.star() ? "*" : a.column()) + ")";
        return e.toString();
    }

    // ------------------------------------------------------------ 执行

    private static List<Map<String, Object>> execute(BoundQuery q, OlapDb.TableData td,
                                                     OlapDb.OlapStatsRecorder recorder) {
        if (recorder == null) recorder = new OlapDb.OlapStatsRecorder();
        TableSchema schema = q.schema();
        boolean grouped = !q.groupBy().isEmpty()
                || q.select().stream().anyMatch(s -> s.kind() == BoundSelect.Kind.AGG);
        List<Map<String, Object>> result;
        if (grouped) {
            result = executeGrouped(q, td, recorder);
        } else {
            result = executeRaw(q, td, recorder);
        }
        if (q.distinct()) {
            LinkedHashMap<List<Object>, Map<String, Object>> seen = new LinkedHashMap<>();
            for (Map<String, Object> row : result) {
                seen.putIfAbsent(new ArrayList<>(row.values()), row);
            }
            result = new ArrayList<>(seen.values());
        }
        if (!q.orderBy().isEmpty()) {
            List<String> labels = q.select().stream().map(BoundSelect::label).toList();
            result.sort((a, b) -> {
                for (BoundOrder o : q.orderBy()) {
                    String label = labels.get(o.outputIndex());
                    Object av = a.get(label);
                    Object bv = b.get(label);
                    int c;
                    if (av == null || bv == null) {
                        c = compareNullable(av, bv);
                    } else {
                        c = SegmentCodec.compare(av, bv);
                        if (o.desc()) c = -c;
                    }
                    if (c != 0) return c;
                }
                return 0;
            });
        }
        if (q.offset() > 0 || q.limit() >= 0) {
            int from = (int) Math.min(result.size(), Math.max(0, q.offset()));
            int to = q.limit() < 0 ? result.size() : (int) Math.min(result.size(), from + q.limit());
            result = new ArrayList<>(result.subList(from, to));
        }
        return result;
    }

    private interface RowConsumer {
        /** 返回 false 表示可以提前终止扫描。 */
        boolean accept(Object[] row, int rowIndex, Object[][] columns);
    }

    private static void scan(BoundQuery q, OlapDb.TableData td, OlapDb.OlapStatsRecorder recorder,
                             RowConsumer consumer) {
        TableSchema schema = q.schema();
        checkDeadline(recorder);
        // 投影下推：段内只解码 SELECT / WHERE / GROUP BY 涉及的列
        boolean[] needed = neededColumns(q);
        // 内存行：按分区顺序
        int checked = 0;
        for (List<Object[]> rows : td.mem.values()) {
            for (Object[] row : rows) {
                if ((++checked & 1023) == 0) checkDeadline(recorder);
                if (q.where() == null || test(q.where(), row)) {
                    if (!consumer.accept(row, -1, null)) return;
                }
            }
        }
        // 列式段：先做段级 min/max 裁剪，命中后再解码列数据
        for (List<SegmentCodec.SegmentMeta> list : td.segments.values()) {
            for (SegmentCodec.SegmentMeta meta : list) {
                checkDeadline(recorder);
                if (q.where() != null && !canMatch(q.where(), meta, schema)) {
                    recorder.recordPrunedSegment();
                    continue;
                }
                recorder.recordScannedSegment();
                Object[][] columns = meta.data(schema, needed);
                for (int r = 0; r < meta.rowCount; r++) {
                    if ((++checked & 1023) == 0) checkDeadline(recorder);
                    if (q.where() == null || test(q.where(), columns, r)) {
                        if (!consumer.accept(null, r, columns)) return;
                    }
                }
            }
        }
    }

    /** 计算本次查询真正需要解码的列（SELECT + WHERE + GROUP BY）。 */
    private static boolean[] neededColumns(BoundQuery q) {
        TableSchema schema = q.schema();
        boolean[] needed = new boolean[schema.columns().size()];
        for (BoundSelect s : q.select()) {
            if (s.kind() == BoundSelect.Kind.COLUMN || s.kind() == BoundSelect.Kind.BUCKET) {
                needed[s.col()] = true;
            } else if (s.kind() == BoundSelect.Kind.AGG && !s.star()) {
                needed[s.col()] = true;
            }
        }
        Cond where = q.where();
        if (where != null) {
            for (int c : where.columns()) needed[c] = true;
        }
        for (Expr g : q.groupBy()) {
            if (g instanceof ColumnExpr c) {
                int idx = schema.indexOf(c.name());
                if (idx >= 0) needed[idx] = true;
            } else if (g instanceof BucketExpr b) {
                int idx = schema.indexOf(b.column());
                if (idx >= 0) needed[idx] = true;
            }
        }
        return needed;
    }

    private static void checkDeadline(OlapDb.OlapStatsRecorder recorder) {
        if (recorder != null && System.nanoTime() > recorder.deadlineNanos()) {
            throw new OlapException("查询超时");
        }
    }

    private static List<Map<String, Object>> executeRaw(BoundQuery q, OlapDb.TableData td,
                                                        OlapDb.OlapStatsRecorder recorder) {
        List<Map<String, Object>> out = new ArrayList<>();
        TableSchema schema = q.schema();
        // 无排序/去重且带 LIMIT 时可提前终止扫描，避免先物化全表
        long cap = q.orderBy().isEmpty() && !q.distinct() && q.limit() >= 0
                ? q.offset() + q.limit() : -1;
        scan(q, td, recorder, (row, rowIndex, columns) -> {
            Map<String, Object> map = new LinkedHashMap<>();
            for (BoundSelect s : q.select()) {
                Object v = valueOf(s, row, rowIndex, columns, schema);
                map.put(s.label(), v);
            }
            out.add(map);
            return cap < 0 || out.size() < cap;
        });
        return out;
    }

    private static List<Map<String, Object>> executeGrouped(BoundQuery q, OlapDb.TableData td,
                                                            OlapDb.OlapStatsRecorder recorder) {
        TableSchema schema = q.schema();
        List<BoundSelect> aggs = new ArrayList<>();
        int[] selectGroupKey = new int[q.select().size()];
        java.util.Arrays.fill(selectGroupKey, -1);
        for (int i = 0; i < q.select().size(); i++) {
            BoundSelect s = q.select().get(i);
            if (s.kind() == BoundSelect.Kind.AGG) {
                aggs.add(s);
            } else {
                int keyIdx = -1;
                for (int g = 0; g < q.groupBy().size(); g++) {
                    Expr ge = q.groupBy().get(g);
                    if (ge instanceof ColumnExpr c && s.kind() == BoundSelect.Kind.COLUMN
                            && schema.columns().get(s.col()).name().equalsIgnoreCase(c.name())) {
                        keyIdx = g;
                        break;
                    }
                    if (ge instanceof BucketExpr b && s.kind() == BoundSelect.Kind.BUCKET
                            && s.millis() == b.millis()
                            && schema.columns().get(s.col()).name().equalsIgnoreCase(b.column())) {
                        keyIdx = g;
                        break;
                    }
                }
                if (keyIdx < 0) {
                    throw new OlapException("非聚合列必须出现在 GROUP BY 中: " + s.label());
                }
                selectGroupKey[i] = keyIdx;
            }
        }
        LinkedHashMap<List<Object>, AggState[]> groups = new LinkedHashMap<>();
        scan(q, td, recorder, (row, rowIndex, columns) -> {
            List<Object> key = new ArrayList<>(q.groupBy().size());
            for (Expr g : q.groupBy()) {
                if (g instanceof ColumnExpr c) {
                    int idx = schema.indexOf(c.name());
                    key.add(columnValue(idx, row, rowIndex, columns));
                } else if (g instanceof BucketExpr b) {
                    int idx = schema.indexOf(b.column());
                    Object v = columnValue(idx, row, rowIndex, columns);
                    key.add(bucketOf(v, b.millis()));
                }
            }
            AggState[] states = groups.computeIfAbsent(key, k -> {
                AggState[] arr = new AggState[aggs.size()];
                for (int i = 0; i < aggs.size(); i++) arr[i] = new AggState(aggs.get(i));
                return arr;
            });
            for (int i = 0; i < aggs.size(); i++) {
                BoundSelect a = aggs.get(i);
                Object v = a.star() ? null : columnValue(a.col(), row, rowIndex, columns);
                states[i].add(v);
            }
            return true;
        });
        List<Map<String, Object>> out = new ArrayList<>();
        if (groups.isEmpty() && q.groupBy().isEmpty()) {
            Map<String, Object> empty = new LinkedHashMap<>();
            for (BoundSelect s : q.select()) {
                empty.put(s.label(), s.kind() == BoundSelect.Kind.AGG ? new AggState(s).result(schema) : null);
            }
            out.add(empty);
            return out;
        }
        int[] selectAggIndex = new int[q.select().size()];
        java.util.Arrays.fill(selectAggIndex, -1);
        for (int i = 0; i < q.select().size(); i++) {
            for (int j = 0; j < aggs.size(); j++) {
                if (q.select().get(i) == aggs.get(j)) {
                    selectAggIndex[i] = j;
                    break;
                }
            }
        }
        for (Map.Entry<List<Object>, AggState[]> e : groups.entrySet()) {
            Map<String, Object> map = new LinkedHashMap<>();
            List<Object> key = e.getKey();
            for (int i = 0; i < q.select().size(); i++) {
                BoundSelect s = q.select().get(i);
                if (selectAggIndex[i] >= 0) {
                    map.put(s.label(), e.getValue()[selectAggIndex[i]].result(schema));
                } else {
                    map.put(s.label(), key.get(selectGroupKey[i]));
                }
            }
            out.add(map);
        }
        return out;
    }

    private static Object valueOf(BoundSelect s, Object[] row, int rowIndex, Object[][] columns,
                                  TableSchema schema) {
        return switch (s.kind()) {
            case COLUMN -> columnValue(s.col(), row, rowIndex, columns);
            case BUCKET -> bucketOf(columnValue(s.col(), row, rowIndex, columns), s.millis());
            case AGG -> throw new OlapException("聚合项不能出现在非聚合查询中");
        };
    }

    private static Object columnValue(int col, Object[] row, int rowIndex, Object[][] columns) {
        if (row != null) return row[col];
        return columns[col][rowIndex];
    }

    private static Object bucketOf(Object value, long millis) {
        if (value == null) return null;
        long ts = ((Number) value).longValue();
        return Math.floorDiv(ts, millis) * millis;
    }

    private static final class AggState {
        private final BoundSelect spec;
        private long count;
        private double sum;
        private Object min;
        private Object max;
        private Set<Object> distinct;

        private AggState(BoundSelect spec) {
            this.spec = spec;
            if (spec.distinct()) distinct = new HashSet<>();
            if (spec.agg() == AggType.MIN) min = null;
            if (spec.agg() == AggType.MAX) max = null;
        }

        void add(Object value) {
            if (spec.agg() == AggType.COUNT) {
                if (spec.star()) {
                    count++;
                } else if (value != null) {
                    if (distinct != null) {
                        if (distinct.add(value)) count++;
                    } else {
                        count++;
                    }
                }
                return;
            }
            if (value == null) return;
            if (distinct != null && !distinct.add(value)) return;
            switch (spec.agg()) {
                case SUM, AVG -> {
                    sum += ((Number) value).doubleValue();
                    count++;
                }
                case MIN -> {
                    if (min == null || SegmentCodec.compare(value, min) < 0) min = value;
                    count++;
                }
                case MAX -> {
                    if (max == null || SegmentCodec.compare(value, max) > 0) max = value;
                    count++;
                }
                default -> {
                }
            }
        }

        Object result(TableSchema schema) {
            return switch (spec.agg()) {
                case COUNT -> count;
                case SUM, AVG -> {
                    if (count == 0) yield null;
                    ColumnType type = schema.columns().get(spec.col()).type();
                    if (spec.agg() == AggType.AVG) yield sum / count;
                    if (type == ColumnType.DOUBLE) yield sum;
                    yield (long) sum;
                }
                case MIN -> min;
                case MAX -> max;
            };
        }
    }

    private static int compareNullable(Object a, Object b) {
        if (a == null && b == null) return 0;
        if (a == null) return 1;
        if (b == null) return -1;
        return SegmentCodec.compare(a, b);
    }

    // ------------------------------------------------------------ 条件求值

    private static boolean test(Cond cond, Object[] row) {
        return testWith(cond, (col, ignored) -> row[col]);
    }

    private static boolean test(Cond cond, Object[][] columns, int rowIndex) {
        return testWith(cond, (col, ignored) -> columns[col][rowIndex]);
    }

    private interface ValueAt {
        Object get(int col, int ignored);
    }

    private static boolean testWith(Cond cond, ValueAt values) {
        if (cond instanceof AndCond a) return testWith(a.left(), values) && testWith(a.right(), values);
        if (cond instanceof OrCond o) return testWith(o.left(), values) || testWith(o.right(), values);
        if (cond instanceof NotCond n) return !testWith(n.inner(), values);
        if (cond instanceof IsNullCond c) {
            boolean isNull = values.get(c.col(), 0) == null;
            return c.not() != isNull;
        }
        Object value = values.get(cond.col(), 0);
        if (cond instanceof CompareCond c) {
            if (value == null || c.literal() == null) return false;
            int cmp = compareFor(value, c.literal());
            return switch (c.op()) {
                case "=" -> cmp == 0;
                case "!=", "<>" -> cmp != 0;
                case "<" -> cmp < 0;
                case "<=" -> cmp <= 0;
                case ">" -> cmp > 0;
                case ">=" -> cmp >= 0;
                default -> throw new OlapException("不支持的比较符: " + c.op());
            };
        }
        if (cond instanceof InCond c) {
            boolean hit = false;
            if (value != null) {
                for (Object v : c.values()) {
                    if (compareFor(value, v) == 0) {
                        hit = true;
                        break;
                    }
                }
            }
            return c.not() != hit;
        }
        if (cond instanceof BetweenCond c) {
            if (value == null) return false;
            int lo = compareFor(value, c.low());
            int hi = compareFor(value, c.high());
            boolean within = lo >= 0 && hi <= 0;
            return c.not() != within;
        }
        if (cond instanceof LikeCond c) {
            if (value == null) return false;
            boolean m = likeMatch(String.valueOf(value), c.pattern());
            return c.not() != m;
        }
        throw new OlapException("不支持的条件表达式");
    }

    private static int compareFor(Object a, Object b) {
        return SegmentCodec.compare(a, b);
    }

    private static final java.util.concurrent.ConcurrentHashMap<String, java.util.regex.Pattern> LIKE_PATTERNS =
            new java.util.concurrent.ConcurrentHashMap<>();

    private static boolean likeMatch(String text, String pattern) {
        java.util.regex.Pattern compiled = LIKE_PATTERNS.computeIfAbsent(pattern, SqlEngine::compileLike);
        return compiled.matcher(text).matches();
    }

    private static java.util.regex.Pattern compileLike(String pattern) {
        StringBuilder regex = new StringBuilder("^");
        StringBuilder literal = new StringBuilder();
        for (int i = 0; i < pattern.length(); i++) {
            char ch = pattern.charAt(i);
            if (ch == '%' || ch == '_') {
                if (literal.length() > 0) {
                    regex.append(java.util.regex.Pattern.quote(literal.toString()));
                    literal.setLength(0);
                }
                regex.append(ch == '%' ? ".*" : ".");
            } else if (ch == '\\' && i + 1 < pattern.length()) {
                literal.append(pattern.charAt(++i));
            } else {
                literal.append(ch);
            }
        }
        if (literal.length() > 0) regex.append(java.util.regex.Pattern.quote(literal.toString()));
        regex.append('$');
        return java.util.regex.Pattern.compile(regex.toString(), java.util.regex.Pattern.DOTALL);
    }

    // ------------------------------------------------------------ 段级裁剪

    private static boolean canMatch(Cond cond, SegmentCodec.SegmentMeta meta, TableSchema schema) {
        if (cond instanceof AndCond a) {
            return canMatch(a.left(), meta, schema) && canMatch(a.right(), meta, schema);
        }
        if (cond instanceof OrCond o) {
            return canMatch(o.left(), meta, schema) || canMatch(o.right(), meta, schema);
        }
        if (cond instanceof NotCond) return true;
        ColumnDef def = schema.columns().get(cond.col());
        SegmentCodec.ColumnMeta cm = meta.columns.get(cond.col());
        boolean allNull = cm.nullCount >= meta.rowCount;
        if (cond instanceof IsNullCond c) {
            return c.not() ? !allNull : cm.nullCount > 0;
        }
        if (allNull || !cm.hasStats) return false;
        if (cond instanceof CompareCond c) {
            Object lit = c.literal();
            if (lit == null) return false;
            Object min = cm.min;
            Object max = cm.max;
            return switch (c.op()) {
                case "=" -> cmp(min, lit) <= 0 && cmp(max, lit) >= 0;
                case "!=", "<>" -> !(cmp(min, lit) == 0 && cmp(max, lit) == 0 && cm.nullCount == 0);
                case "<" -> cmp(min, lit) < 0;
                case "<=" -> cmp(min, lit) <= 0;
                case ">" -> cmp(max, lit) > 0;
                case ">=" -> cmp(max, lit) >= 0;
                default -> true;
            };
        }
        if (cond instanceof InCond c) {
            for (Object v : c.values()) {
                if (cmp(cm.min, v) <= 0 && cmp(cm.max, v) >= 0) return true;
            }
            return c.not();
        }
        if (cond instanceof BetweenCond c) {
            boolean overlap = cmp(cm.max, c.low()) >= 0 && cmp(cm.min, c.high()) <= 0;
            return c.not() || overlap;
        }
        if (cond instanceof LikeCond) return true;
        return true;
    }

    private static int cmp(Object a, Object b) {
        return SegmentCodec.compare(a, b);
    }

    // ------------------------------------------------------------ 词法与语法

    private enum Tok {
        IDENT, STRING, NUMBER, SYMBOL, EOF
    }

    private record Token(Tok type, String text, Object value) {
    }

    private static final class Lexer {
        private final String sql;
        private int pos;
        private final List<Token> tokens = new ArrayList<>();

        Lexer(String sql) {
            this.sql = sql;
            tokenize();
        }

        private void tokenize() {
            while (pos < sql.length()) {
                char ch = sql.charAt(pos);
                if (Character.isWhitespace(ch)) {
                    pos++;
                } else if (ch == '-' && pos + 1 < sql.length() && sql.charAt(pos + 1) == '-') {
                    while (pos < sql.length() && sql.charAt(pos) != '\n') pos++;
                } else if (ch == '\'') {
                    pos++;
                    StringBuilder sb = new StringBuilder();
                    boolean closed = false;
                    while (pos < sql.length()) {
                        char c = sql.charAt(pos++);
                        if (c == '\'') {
                            if (pos < sql.length() && sql.charAt(pos) == '\'') {
                                sb.append('\'');
                                pos++;
                            } else {
                                closed = true;
                                break;
                            }
                        } else {
                            sb.append(c);
                        }
                    }
                    if (!closed) throw new OlapException("SQL 字符串未闭合");
                    tokens.add(new Token(Tok.STRING, sb.toString(), sb.toString()));
                } else if (ch == '"' || ch == '`') {
                    char quote = ch;
                    pos++;
                    StringBuilder sb = new StringBuilder();
                    boolean closed = false;
                    while (pos < sql.length()) {
                        char c = sql.charAt(pos++);
                        if (c == quote) {
                            closed = true;
                            break;
                        }
                        sb.append(c);
                    }
                    if (!closed) throw new OlapException("SQL 标识符未闭合");
                    tokens.add(new Token(Tok.IDENT, sb.toString(), null));
                } else if (Character.isDigit(ch)) {
                    int start = pos;
                    boolean dot = false;
                    while (pos < sql.length()) {
                        char c = sql.charAt(pos);
                        if (Character.isDigit(c)) {
                            pos++;
                        } else if (c == '.' && !dot && pos + 1 < sql.length() && Character.isDigit(sql.charAt(pos + 1))) {
                            dot = true;
                            pos++;
                        } else {
                            break;
                        }
                    }
                    String text = sql.substring(start, pos);
                    Object val = dot ? (Object) Double.parseDouble(text) : (Object) Long.parseLong(text);
                    tokens.add(new Token(Tok.NUMBER, text, val));
                } else if (Character.isLetter(ch) || ch == '_') {
                    int start = pos;
                    while (pos < sql.length() && (Character.isLetterOrDigit(sql.charAt(pos)) || sql.charAt(pos) == '_')) {
                        pos++;
                    }
                    String text = sql.substring(start, pos);
                    tokens.add(new Token(Tok.IDENT, text, null));
                } else if (ch == '<' || ch == '>' || ch == '!' || ch == '=') {
                    if (pos + 1 < sql.length()) {
                        String two = sql.substring(pos, pos + 2);
                        if (two.equals("<=") || two.equals(">=") || two.equals("<>") || two.equals("!=")) {
                            tokens.add(new Token(Tok.SYMBOL, two, null));
                            pos += 2;
                            continue;
                        }
                    }
                    if (ch == '!') throw new OlapException("不支持的运算符: !");
                    tokens.add(new Token(Tok.SYMBOL, String.valueOf(ch), null));
                    pos++;
                } else if ("(),*;.-".indexOf(ch) >= 0) {
                    tokens.add(new Token(Tok.SYMBOL, String.valueOf(ch), null));
                    pos++;
                } else {
                    throw new OlapException("SQL 无法识别的字符: " + ch);
                }
            }
            tokens.add(new Token(Tok.EOF, "", null));
        }

        List<Token> tokens() {
            return tokens;
        }
    }

    private static final class Parser {
        private final List<Token> tokens;
        private int i;

        Parser(String sql) {
            this.tokens = new Lexer(sql).tokens();
        }

        QuerySpec parse() {
            expectKeyword("SELECT");
            boolean distinct = matchKeyword("DISTINCT");
            List<Expr> select = parseSelectList();
            expectKeyword("FROM");
            String table = expectIdent("表名");
            Cond where = null;
            if (matchKeyword("WHERE")) {
                where = parseOr();
            }
            List<Expr> groupBy = new ArrayList<>();
            if (matchKeyword("GROUP")) {
                expectKeyword("BY");
                groupBy.add(parseGroupExpr());
                while (matchSymbol(",")) groupBy.add(parseGroupExpr());
            }
            List<OrderTerm> orderBy = new ArrayList<>();
            if (matchKeyword("ORDER")) {
                expectKeyword("BY");
                do {
                    Expr e = parseOrderExpr();
                    boolean desc = false;
                    if (matchKeyword("ASC")) {
                        desc = false;
                    } else if (matchKeyword("DESC")) {
                        desc = true;
                    }
                    orderBy.add(new OrderTerm(e, desc));
                } while (matchSymbol(","));
            }
            long limit = -1;
            long offset = 0;
            if (matchKeyword("LIMIT")) {
                limit = expectLong("LIMIT");
                if (matchKeyword("OFFSET")) {
                    offset = expectLong("OFFSET");
                }
            } else if (matchKeyword("OFFSET")) {
                offset = expectLong("OFFSET");
            }
            if (matchSymbol(";")) {
                // trailing semicolon
            }
            if (peek().type() != Tok.EOF) {
                throw new OlapException("SQL 存在未解析内容: " + peek().text());
            }
            if (limit < -1) throw new OlapException("LIMIT 不能为负");
            if (offset < 0) throw new OlapException("OFFSET 不能为负");
            return new QuerySpec(table, distinct, select, where, groupBy, orderBy, limit, offset);
        }

        private List<Expr> parseSelectList() {
            List<Expr> list = new ArrayList<>();
            list.add(parseSelectExpr());
            while (matchSymbol(",")) list.add(parseSelectExpr());
            return list;
        }

        private Expr parseOrderExpr() {
            Token t = peek();
            if (t.type() == Tok.NUMBER && t.value() instanceof Long) {
                next();
                return new ColumnExpr(t.text(), null);
            }
            return parseSelectExpr();
        }

        private Expr parseSelectExpr() {
            if (matchSymbol("*")) {
                return new StarExpr();
            }
            if (peek().type() != Tok.IDENT) {
                throw new OlapException("SELECT 表达式非法: " + peek().text());
            }
            String ident = next().text();
            if (matchSymbol("(")) {
                String fn = ident.toUpperCase(Locale.ROOT);
                if (fn.equals("COUNT")) {
                    boolean star = false;
                    boolean distinct = false;
                    String col = null;
                    if (matchSymbol("*")) {
                        star = true;
                    } else {
                        if (matchKeyword("DISTINCT")) distinct = true;
                        col = expectIdent("列名");
                    }
                    expectSymbol(")");
                    return withAlias(new AggExpr(AggType.COUNT, col, distinct, star, null));
                }
                if (fn.equals("SUM") || fn.equals("AVG") || fn.equals("MIN") || fn.equals("MAX")) {
                    AggType type = AggType.valueOf(fn);
                    boolean distinct = false;
                    if (matchKeyword("DISTINCT")) distinct = true;
                    String col = expectIdent("列名");
                    expectSymbol(")");
                    return withAlias(new AggExpr(type, col, distinct, false, null));
                }
                if (fn.equals("BUCKET")) {
                    String col = expectIdent("列名");
                    expectSymbol(",");
                    long millis = expectLong("BUCKET 间隔");
                    expectSymbol(")");
                    return withAlias(new BucketExpr(col, millis, null));
                }
                throw new OlapException("不支持的函数: " + ident);
            }
            return withAlias(new ColumnExpr(ident, null));
        }

        private Expr withAlias(Expr expr) {
            String alias = null;
            if (matchKeyword("AS")) {
                alias = expectIdent("别名");
            }
            if (alias == null) return expr;
            if (expr instanceof ColumnExpr c) return new ColumnExpr(c.name(), alias);
            if (expr instanceof BucketExpr b) return new BucketExpr(b.column(), b.millis(), alias);
            if (expr instanceof AggExpr a) return new AggExpr(a.type(), a.column(), a.distinct(), a.star(), alias);
            return expr;
        }

        private Expr parseGroupExpr() {
            String ident = expectIdent("GROUP BY 列");
            if (matchSymbol("(")) {
                if (!ident.equalsIgnoreCase("BUCKET")) {
                    throw new OlapException("GROUP BY 仅支持 BUCKET(列, 毫秒): " + ident);
                }
                String col = expectIdent("列名");
                expectSymbol(",");
                long millis = expectLong("BUCKET 间隔");
                expectSymbol(")");
                return new BucketExpr(col, millis, null);
            }
            return new ColumnExpr(ident, null);
        }

        private Cond parseOr() {
            Cond left = parseAnd();
            while (matchKeyword("OR")) {
                left = new OrCond(left, parseAnd());
            }
            return left;
        }

        private Cond parseAnd() {
            Cond left = parseNot();
            while (matchKeyword("AND")) {
                left = new AndCond(left, parseNot());
            }
            return left;
        }

        private Cond parseNot() {
            if (matchKeyword("NOT")) {
                return new NotCond(parseNot());
            }
            if (matchSymbol("(")) {
                Cond c = parseOr();
                expectSymbol(")");
                return c;
            }
            String col = expectIdent("条件列");
            if (matchKeyword("IS")) {
                boolean not = matchKeyword("NOT");
                expectKeyword("NULL");
                return new IsNullCond(-1, col, not);
            }
            boolean not = matchKeyword("NOT");
            if (matchKeyword("IN")) {
                expectSymbol("(");
                List<Object> vals = new ArrayList<>();
                vals.add(parseLiteral());
                while (matchSymbol(",")) vals.add(parseLiteral());
                expectSymbol(")");
                return new InCond(-1, col, vals, not);
            }
            if (matchKeyword("BETWEEN")) {
                Object low = parseLiteral();
                expectKeyword("AND");
                Object high = parseLiteral();
                return new BetweenCond(-1, col, low, high, not);
            }
            if (matchKeyword("LIKE")) {
                Object lit = parseLiteral();
                if (!(lit instanceof String s)) throw new OlapException("LIKE 需要字符串常量");
                return new LikeCond(-1, col, s, not);
            }
            if (not) throw new OlapException("NOT 位置非法");
            if (peek().type() != Tok.SYMBOL) {
                throw new OlapException("条件缺少比较符: " + peek().text());
            }
            String op = next().text();
            if (!Set.of("=", "!=", "<>", "<", "<=", ">", ">=").contains(op)) {
                throw new OlapException("不支持的比较符: " + op);
            }
            Object lit = parseLiteral();
            return new CompareCond(-1, col, op, lit);
        }

        private Object parseLiteral() {
            Token t = next();
            if (t.type() == Tok.NUMBER) return t.value();
            if (t.type() == Tok.STRING) return t.value();
            if (t.type() == Tok.IDENT) {
                String s = t.text().toUpperCase(Locale.ROOT);
                if (s.equals("TRUE")) return Boolean.TRUE;
                if (s.equals("FALSE")) return Boolean.FALSE;
                if (s.equals("NULL")) return null;
            }
            if (t.type() == Tok.SYMBOL && t.text().equals("-")) {
                Token n = next();
                if (n.type() != Tok.NUMBER) throw new OlapException("负号后需要数字");
                if (n.value() instanceof Long l) return -l;
                if (n.value() instanceof Double d) return -d;
            }
            throw new OlapException("SQL 常量非法: " + t.text());
        }

        private Token peek() {
            return tokens.get(Math.min(i, tokens.size() - 1));
        }

        private Token next() {
            Token t = peek();
            if (i < tokens.size() - 1) i++;
            return t;
        }

        private boolean matchKeyword(String kw) {
            Token t = peek();
            if (t.type() == Tok.IDENT && t.text().equalsIgnoreCase(kw)) {
                next();
                return true;
            }
            return false;
        }

        private boolean matchSymbol(String sym) {
            Token t = peek();
            if (t.type() == Tok.SYMBOL && t.text().equals(sym)) {
                next();
                return true;
            }
            return false;
        }

        private void expectKeyword(String kw) {
            if (!matchKeyword(kw)) {
                throw new OlapException("期望关键字 " + kw + "，实际: " + peek().text());
            }
        }

        private void expectSymbol(String sym) {
            if (!matchSymbol(sym)) {
                throw new OlapException("期望符号 " + sym + "，实际: " + peek().text());
            }
        }

        private String expectIdent(String what) {
            Token t = next();
            if (t.type() != Tok.IDENT) {
                throw new OlapException("期望" + what + "，实际: " + t.text());
            }
            if (t.value() == null && t.type() == Tok.IDENT) return t.text();
            return t.text();
        }

        private long expectLong(String what) {
            Token t = next();
            if (t.type() != Tok.NUMBER || !(t.value() instanceof Long)) {
                throw new OlapException(what + " 需要整数，实际: " + t.text());
            }
            return (Long) t.value();
        }
    }
}
