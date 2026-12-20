# z-olap

自研 Java 17 列式分析与日志数仓：**既是进程内嵌入式库，也是可独立部署的数据库服务端**，配套远程客户端 SDK。零运行时第三方依赖，面向日志、事件、指标明细等可分析数据。

> 定位：一套列式存储引擎 + SQL 分析子集，数据先写 WAL 再进内存，`flush()` 落盘为列式段文件；
> 支持时间分区、段级 min/max 裁剪、保留清理与按分区合并压缩。
> 三种接入形态共用同一个 `Olap` 契约：嵌入式 `OlapDb`、独立服务端 `z-olap-server`（HTTP JSON）、远程客户端 `OlapClient`。
> 不提供分布式集群、事务隔离与二级索引（详见[边界](#边界)）。

## 特性

- **表模型**：`STRING / LONG / DOUBLE / BOOLEAN / TIMESTAMP` 五类列，列可设 `NOT NULL`，写入时整批校验并做类型收敛（coerce）。
- **时间分区**：可选分区列（必须为 `LONG` 或 `TIMESTAMP`）与分区毫秒宽度（默认 1 小时），分区起点 = `floorDiv(ts, millis) * millis`。
- **WAL 持久化**：`wal.log` 帧格式 `[magic][seq][len][crc32][payload]`，payload 携带 schema 指纹（版本 + 列类型序列），表删除/重建后旧帧重放时跳过。每批写入先落 WAL 再进内存；多线程并发写走**组提交**——帧写入与 fsync 在主写锁外，同一批到达的写者共享一次 fsync。打开时自动重放并截断崩溃产生的半截/损坏尾帧。段文件记录已持久化的最大 `seq`，flush/compact 中途崩溃不会重复计数。`OlapDb.open(dir, true)` 开启 fsync。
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
- **并发模型**：公平读写锁，多个查询共享读锁可并行执行；写入 / flush / compact / 保留清理 / DDL 独占写锁；WAL 写入与 fsync 在写锁外组提交，并发写者不互相串行等待 fsync；单条查询内部单线程执行。
- **投影下推**：段扫描只解码 SELECT / WHERE / GROUP BY 涉及的列（逐列 CRC 校验后解码），查询不把整段数据常驻堆内存。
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
├── LOCK                             # 独占锁（NIO FileLock），防止同目录多实例双写
├── catalog.dat                      # 表结构目录（原子写）
├── wal.log                          # 追加写 WAL，flush 后截断
└── tables/
    └── t-<表名 UTF-8 hex>/
        └── seg-<partitionStart>-<seq>-<nano>.zol
```

- 写入链路：`append/appendBatch` 整批校验 → 写 WAL → 进内存分区；`flush()` 将内存行按分区写为列式段（fsync 可选）→ 截断 WAL；`close()` 自动 `flush()`。
- 崩溃恢复：启动读 `catalog.dat` → 扫描段元数据（按 `supersedes` 清理 compact 遗留旧段、删除 `.tmp` 残留）→ 重放 `wal.log`（跳过 seq 已落盘的帧）；尾部半截或 CRC 不匹配的帧被截断，之前的完整帧保留；已删表的 WAL 帧视作有效并跳过。
- 保留清理：`deletePartitionsBefore` 先 `flush()` 再删段文件后移内存状态，确保不会从 WAL 复活。

## 独立服务端与远程客户端

### 启动服务端

`z-olap-server` 打成可执行 fat jar，进程监听 HTTP JSON 接口：

```bash
# 默认 127.0.0.1:9200，数据目录 /data/z-olap
java -jar z-olap-server/target/z-olap-server-1.0.0.jar

# 环境变量旋钮
ZOLAP_HOST=0.0.0.0 ZOLAP_PORT=9200 ZOLAP_DATA_DIR=/data/z-olap ZOLAP_SYNC=true \
  ZOLAP_AUTH_TOKEN=change-me ZOLAP_MAX_BODY_BYTES=33554432 \
  java -jar z-olap-server/target/z-olap-server-1.0.0.jar
```

- `ZOLAP_HOST` 默认回环 `127.0.0.1`（显式设 `0.0.0.0` 才对外暴露）；`ZOLAP_PORT` 默认 `9200`（`0` = 内核随机）；`ZOLAP_DATA_DIR` 默认 `/data/z-olap`；`ZOLAP_SYNC` 默认 `true`（WAL/段 fsync；显式 `false` 可换取吞吐）。
- `ZOLAP_AUTH_TOKEN` 非空时，除 `/health` 外所有请求须带 `Authorization: Bearer <token>`，否则返回 `401`（附 `WWW-Authenticate: Bearer`）；`OlapClient` 对应构造 `new OlapClient(baseUrl, 5000, 60000, token)`。
- `ZOLAP_MAX_BODY_BYTES` 请求体上限，默认 32 MiB，超限返回 `413`。
- `ZOLAP_HTTP_THREADS` HTTP 工作线程数（默认 8）；`ZOLAP_AUTO_FLUSH_MS` 后台定时 flush 间隔（默认关闭，Docker 镜像默认 60000）；`ZOLAP_MAX_QUERY_ROWS` 查询结果行数上限（默认不限，超限抛错）；`ZOLAP_MAX_QUERY_MS` 单次查询超时毫秒（默认不限，超时抛错并中止扫描）。
- 端到端验证：`curl http://127.0.0.1:9200/health`；建表/写入/查询后重开进程数据仍在。

### HTTP 路由（`z-olap-server`）

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| `GET` | `/health` | 存活探针（status/version） |
| `GET` | `/__instance` | 实例自省（port/uptime/data_dir/stats/内存） |
| `GET` | `/tables` | 表名列表 |
| `POST` | `/tables` | 建表（body = 表结构 JSON） |
| `GET` | `/tables/{name}` | 表结构 / 行数 / 分区 |
| `DELETE` | `/tables/{name}` | 删表 |
| `POST` | `/tables/{name}/rows` | 写入（`{"rows":[...]}` 或单行对象） |
| `POST` | `/tables/{name}/compact` | 合并分区内多段 |
| `POST` | `/tables/{name}/retention` | 删除分区（`{"cutoff_millis": n}`） |
| `POST` | `/flush` | 全库落盘 |
| `POST` | `/query` | SQL 查询（`{"sql":"..."}`，返回 `columns/row_count/rows`） |
| `GET` | `/stats` | 运行统计 |
| `GET` | `/metrics` | Prometheus 文本格式指标（`text/plain; version=0.0.4`），含 `OlapStats` 与 HTTP 请求数/错误数/耗时/在途数/按方法与状态码分桶 |

### Java 客户端

```java
import com.zifang.z.olap.client.OlapClient;
import com.zifang.z.olap.Olap;

try (Olap olap = new OlapClient("http://127.0.0.1:9200")) {
    olap.createTableIfNotExists(TableSchema.builder("logs")
            .column("ts", ColumnType.TIMESTAMP, false)
            .column("level", ColumnType.STRING)
            .partitionBy("ts", 3_600_000L)
            .build());
    olap.append("logs", Map.of("ts", 1_700_000_000_000L, "level", "INFO"));
    System.out.println(olap.query("SELECT level, COUNT(*) AS cnt FROM logs GROUP BY level"));
}
```

`OlapClient` 实现 `Olap` 契约，与嵌入式 `OlapDb` 方法面一致：同一套业务代码可在本地嵌入式与远程服务端之间切换。

## 模块

| 模块 | 说明 |
| --- | --- |
| `z-olap-core` | 引擎全部能力 + `Olap` 统一契约：`OlapDb`、`TableSchema`、`SegmentCodec`、`Wal`、`SqlEngine`、`OlapStats` |
| `z-olap-protocol` | 零依赖 JSON 编解码 `Json` 与线协议 `OlapWire`（表结构/行/查询结果/统计） |
| `z-olap-server` | 独立 HTTP JSON 服务端 + 可执行 fat jar（`OlapServerApplication`） |
| `z-olap-client` | 远程客户端 SDK（`OlapClient implements Olap`） |

## 边界

- 不提供：分布式/多副本、JOIN、子查询、二级索引、点更新/删除单行、事务隔离级别、单条查询内部的并行执行。
- 查询只扫内存行与列式段，聚合在单线程完成；段级裁剪仅基于分区与列 `min/max/nullCount`。
- 服务端 HTTP 面默认回环且无鉴权，按「内网/同机调用」定位；对外暴露需自行前置网关与鉴权。
- Maven Central 坐标：`io.github.yuku123:z-olap:1.0.0`（子模块 `z-olap-core` / `z-olap-protocol` / `z-olap-server` / `z-olap-client`）；当前尚未发布到中央仓库（组织月度文件配额用尽，2027-01-01 重置后需重跑 `mvn -Pcentral clean deploy`）。

## 构建与测试

```bash
mvn -o clean test
```

要求 JDK 17+（`maven.compiler.release=17`），测试使用 JUnit Jupiter 5.9.3（仅 test scope）。

### 基准（实测）

`Bench`（`z-olap-core/src/test/java/.../Bench.java`，不参与单测）在 Apple Silicon 本机盘上跑 7,000,700 行日志表（70 个小时分区，6 列）：

```bash
mvn -o -q test-compile
java -Xms1g -Xmx4g -cp z-olap-core/target/classes:z-olap-core/target/test-classes com.zifang.z.olap.Bench /tmp/zolap-bench-data
```

| 场景 | 结果 |
| --- | --- |
| 写入 1 线程，sync=true，batch=1000（每 50 万行 flush） | 5,000,000 行 / 3.1 s ≈ 159 万 rows/s；10 次 flush 合计 1.2 s |
| 写入 8 线程，sync=true，组提交，batch=100 | 2,000,700 行 / 0.9 s ≈ 214 万 rows/s |
| flush + compact | 429 ms + 283 ms；74 段、90 MB（约 13 字节/行） |
| 全表 `GROUP BY level` + `AVG(latency)` | 324 ms |
| 过滤聚合约 20% 选择率 | 182 ms |
| `BUCKET(ts, 1h)` 全扫描 | 200 ms |
| `WHERE ts` 裁剪 1 小时窗口（分区+段裁剪） | 4 ms |
| 8 线程并发查询 × 20 | 160 次 / 5.4 s ≈ 30 qps |
| 重启（加载 catalog + 段元数据） | 7 ms，行数一致 |

## 文档目录

- [_doc/001_arch/00-overview.md](_doc/001_arch/00-overview.md) — 项目总览、模块架构、核心能力与边界

## License

Apache License 2.0，见 [LICENSE](LICENSE)。
