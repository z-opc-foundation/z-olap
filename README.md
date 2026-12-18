# z-olap

自研 Java 17 嵌入式列式分析与日志数仓，零运行时第三方依赖，面向进程内日志、事件、指标明细等可分析数据。

> 定位：单进程内嵌的列式存储 + SQL 分析子集，数据先写 WAL 再进内存，`flush()` 落盘为列式段文件；
> 支持时间分区、段级 min/max 裁剪、保留清理与按分区合并压缩。不提供分布式集群、事务隔离与二级索引（详见[边界](#边界)）。

## 特性

- **表模型**：`STRING / LONG / DOUBLE / BOOLEAN / TIMESTAMP` 五类列，列可设 `NOT NULL`，写入时整批校验并做类型收敛（coerce）。
- **时间分区**：可选分区列（必须为 `LONG` 或 `TIMESTAMP`）与分区毫秒宽度（默认 1 小时），分区起点 = `floorDiv(ts, millis) * millis`。
- **WAL 持久化**：`wal.log` 帧格式 `[magic][len][crc32][payload]`，每批写入先落 WAL 再进内存；打开时自动重放并截断崩溃产生的半截/损坏尾帧。`OlapDb.open(dir, true)` 开启 fsync。
- **列式压缩段**：`tables/t-<hex>/seg-*.zol`，段内按列存储，列 payload 带 CRC32 校验，文件原子写入（tmp + move）。
  - `STRING`：字典编码 + varint 索引
  - `LONG / TIMESTAMP`：首值定长 8 字节 + 后续 zigzag varint 差值
  - `DOUBLE`：IEEE 754 位串
  - `BOOLEAN`：位图
  - 每列头部带空值位图；段头记录每列 `min / max` 与空值数，供查询裁剪。
- **SQL 分析查询**：`OlapDb.query(sql)` 返回 `List<Map<String, Object>>`（列保持 `LinkedHashMap` 顺序）。
- **段级裁剪**：扫描前用 WHERE 条件与段/列的 `min / max / nullCount` 做保守判定，命中不了直接跳过并计入 `prunedSegments`。
- **落盘 / 压缩 / 保留**：`flush()` 将各表内存行写成分区列式段并截断 WAL；`compact(table)` 合并分区内多段为一个段；`deletePartitionsBefore(table, cutoff)` 删除分区起点早于 cutoff 的整个分区（先 flush，避免重开复活）。
- **自带观测**：`OlapStats` 暴露表数、总行数、内存行数、段数、段字节、WAL 字节、flush 次数、查询次数、累计写入行数、扫描段数与裁剪段数。
- **内存库**：`OlapDb.inMemory()`，无 WAL/磁盘写入，`flush()` 为 no-op。

## 快速开始

```java
import com.zifang.z.olap.*;

import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

try (OlapDb db = OlapDb.open(Path.of("/data/z-olap"))) {
    db.createTableIfNotExists(TableSchema.builder("logs")
            .column("ts", ColumnType.TIMESTAMP, false)
            .column("level", ColumnType.STRING)
            .column("service", ColumnType.STRING)
            .column("latency", ColumnType.DOUBLE)
            .column("status", ColumnType.LONG)
            .column("ok", ColumnType.BOOLEAN)
            .partitionBy("ts", 3_600_000L)
            .build());

    Map<String, Object> row = new LinkedHashMap<>();
    row.put("ts", 1_700_000_000_000L);
    row.put("level", "INFO");
    row.put("service", "api");
    row.put("latency", 12.5);
    row.put("status", 200L);
    row.put("ok", true);
    db.append("logs", row);

    db.flush();   // 写入列式段并清理 WAL

    List<Map<String, Object>> out = db.query(
            "SELECT BUCKET(ts, 60000) AS bucket, level, COUNT(*) AS cnt, AVG(latency) AS avg_lat "
                    + "FROM logs WHERE status = 200 AND latency IS NOT NULL "
                    + "GROUP BY BUCKET(ts, 60000), level ORDER BY bucket, level LIMIT 100");
    System.out.println(out);

    db.deletePartitionsBefore("logs", 1_700_000_000_000L);
    db.compact("logs");
    System.out.println(db.stats());
}
```

内存库：`OlapDb.inMemory()`。

## SQL 支持

仅支持单表只读查询（只读，不支持 JOIN / 子查询 / INSERT / UPDATE / DELETE）：

```
SELECT [DISTINCT] 投影项 [AS 别名] [, ...]
FROM 表
[WHERE 条件]
[GROUP BY 表达式 [, ...]]
[ORDER BY 排序项 [ASC | DESC] [, ...]]
[LIMIT n [OFFSET m]]
```

- **投影项**：`*`、列名、`BUCKET(列, 毫秒)`、聚合 `COUNT(*) / COUNT(列) / COUNT(DISTINCT 列) / SUM(列) / AVG(列) / MIN(列) / MAX(列)`。
- **条件**：比较 `= != <> < <= > >=`、`AND / OR / NOT`、括号、`IS [NOT] NULL`、`[NOT] IN (...)`、`[NOT] BETWEEN a AND b`、`[NOT] LIKE`（`%` / `_` 通配，支持 `\` 转义）。
- **字面量**：数字、单引号字符串（单引号双写转义）、`TRUE / FALSE / NULL`；标识符支持双引号 / 反引号；支持 `--` 行注释与尾分号。
- **分组约束**：存在聚合时，非聚合投影列必须出现在 `GROUP BY` 中；`GROUP BY` 支持普通列与 `BUCKET(...)`。
- **聚合空输入**：无 `GROUP BY` 的聚合查询在空输入下返回一行（`COUNT` 为 `0`，其余为 `null`）；有 `GROUP BY` 时返回空列表。
- **排序**：`ORDER BY` 可引用输出别名、列名或 1-based 序号；`null` 始终排在最后。
- **裁剪**：`WHERE` 经段级 `min/max/nullCount` 保守判定，不能命中的段跳过不读。

## 存储与一致性

- 目录布局：

```
<dataDir>/
├── catalog.dat                      # 表结构目录（原子写）
├── wal.log                          # 追加写 WAL，flush 后截断
└── tables/
    └── t-<表名 UTF-8 hex>/
        └── seg-<partitionStart>-<seq>-<nano>.zol
```

- 写入链路：`append/appendBatch` 整批校验 → 写 WAL → 进内存分区；`flush()` 将内存行按分区写为列式段（fsync 可选）→ 截断 WAL；`close()` 自动 `flush()`。
- 崩溃恢复：启动读 `catalog.dat` → 扫描段元数据 → 重放 `wal.log`；尾部半截或 CRC 不匹配的帧被截断，之前的完整帧保留。
- 保留清理：`deletePartitionsBefore` 先 `flush()` 再删除整分区段文件，确保不会从 WAL 复活。

## 模块

| 模块 | 说明 |
| --- | --- |
| `z-olap-core` | 全部能力：`OlapDb`、`TableSchema`、`SegmentCodec`、`Wal`、`SqlEngine`、`OlapStats` |

## 边界

- 不提供：分布式/多副本、JOIN、子查询、二级索引、点更新/删除单行、事务隔离级别、并行查询。
- 查询只扫内存行与列式段，聚合在单线程完成；段级裁剪仅基于分区与列 `min/max/nullCount`。
- Maven Central 坐标：`io.github.yuku123:z-olap:1.0.0`（子模块 `z-olap-core`）；当前尚未发布到中央仓库（组织月度文件配额用尽，2027-01-01 重置后需重跑 `mvn -Pcentral clean deploy`）。

## 构建与测试

```bash
mvn -o clean test
```

要求 JDK 17+（`maven.compiler.release=17`），测试使用 JUnit Jupiter 5.9.3（仅 test scope）。

## 文档目录

- [_doc/001_arch/00-overview.md](_doc/001_arch/00-overview.md) — 项目总览、模块架构、核心能力与边界

## License

Apache License 2.0，见 [LICENSE](LICENSE)。
