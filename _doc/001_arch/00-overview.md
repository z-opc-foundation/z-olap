# 项目总览

## 1. 项目简介

z-olap 是 z-opc-foundation 的**自研嵌入式列式分析与日志数仓**。目标场景是「要在自己的 JVM 进程里存和分析
日志/事件明细，但不想为此养一套 ClickHouse / Doris 集群」：单进程内嵌、零运行时第三方依赖、本地磁盘
WAL + 列式压缩段，重启自动恢复。

**坐标与版本：** `io.github.yuku123:z-olap:1.0.0`（聚合 POM，`packaging=pom`），子模块 `z-olap-core`。

**技术栈：** Java 17（`maven.compiler.release=17`）+ Maven 多模块，构建期仅 `maven-compiler-plugin 3.11.0` /
`maven-surefire-plugin 3.5.4`，测试依赖 JUnit Jupiter 5.9.3（test scope）。

## 2. 模块架构

```
z-olap/
├── pom.xml                          # 聚合根（Apache-2.0，-Pcentral 发布 profile）
├── Dockerfile                       # 独立服务端多阶段镜像（暴露 9200）
├── z-olap-core/                     # 引擎核心（零运行时依赖）
│   └── src/main/java/com/zifang/z/olap/
│       ├── Olap.java                  # 统一契约：嵌入式 OlapDb 与远程 OlapClient 共用
│       ├── OlapDb.java                # 嵌入式入口：进表管理 / 写入 / flush / compact / 保留 / query / stats
│       ├── TableSchema.java           # 表结构与分区定义（partitionBy(col, millis)）
│       ├── ColumnDef.java             # 列定义（名称 / 类型 / 是否可空）
│       ├── ColumnType.java            # STRING / LONG / DOUBLE / BOOLEAN / TIMESTAMP 及类型收敛
│       ├── SegmentCodec.java          # 列式段编解码（字典 / delta varint / double 位串 / 位图 + CRC）
│       ├── Wal.java                   # 追加写 WAL 与崩溃恢复、坏尾截断
│       ├── SqlEngine.java             # 词法/语法解析、绑定校验、段裁剪、执行与聚合
│       ├── OlapStats.java             # 运行观测快照 record
│       ├── OlapException.java         # 统一异常
│       └── Binary.java                # varint / varString 等二进制基础编解码
├── z-olap-protocol/                 # 服务端/客户端共享的线协议（零运行时依赖）
│   └── src/main/java/com/zifang/z/olap/protocol/
│       ├── Json.java                  # 零依赖 JSON 编解码
│       └── OlapWire.java              # 表结构 / 行 / 查询结果 / 统计 的 JSON 形状
├── z-olap-server/                   # 独立服务端（可执行 fat jar）
│   └── src/main/java/com/zifang/z/olap/server/
│       ├── OlapServerApplication.java # 入口：环境变量装配 + shutdown hook
│       ├── OlapHttpServer.java        # JDK HttpServer 路由：/tables /query /flush /stats /metrics 等
│       ├── HttpMetrics.java           # HTTP 请求观测（总数/错误/耗时/在途/方法状态码分桶）
│       └── PrometheusMetrics.java     # OlapStats + HTTP 指标 → Prometheus 文本格式渲染
└── z-olap-client/                   # 远程客户端 SDK
    └── src/main/java/com/zifang/z/olap/client/
        └── OlapClient.java            # implements Olap，经 HTTP JSON 调服务端
```

## 3. 核心功能

### 3.1 表与分区 `OlapDb` / `TableSchema`

- `OlapDb.open(dir)` / `open(dir, sync)` / `inMemory()`。磁盘模式下对 `dir/LOCK` 加 NIO `FileLock` 独占，同一目录第二实例打开即失败，`close()` 释放。
- `createTable` / `createTableIfNotExists` / `dropTable` / `tables` / `tableSchema` / `hasTable` / `count` / `partitions`。
- 分区列必须是 `LONG` 或 `TIMESTAMP`，分区宽度默认 `3_600_000ms`；分区起点为 `floorDiv(ts, millis) * millis`。

### 3.2 写入与 WAL `Wal`

- `append(table, row)` / `appendBatch(table, rows)`：读锁取表结构 → 锁外整批校验（未知列、重复列、非空列缺失、类型收敛、分区列非空）→ WAL 组提交 → 写锁内落内存分区；应用阶段按 `TableData` 身份校验，表被并发删除/重建时抛错不落内存。
- WAL 帧 `[magic][seq][payloadLen][crc32][payload]`，payload 带版本与列类型序列（schema 指纹），同名表重建后旧帧重放时跳过；启动重放时截断尾部半截/损坏帧，并跳过 seq 不大于段文件记录值（`persistedSeq`）的帧，flush/compact 中途崩溃不重复计数；已删表的帧跳过不截断后续帧。
- 组提交：帧写入与 fsync 在主写锁外（独立 WAL 锁 + Condition），sync=true 时 leader 线程一次 fsync 覆盖同组所有已写入帧，其余写者等条件变量；`wal.truncate()` 在写锁内再取 WAL 锁（固定次序无死锁环）。
- `sync=true` 时 WAL 组提交与段/catalog 写入走 fsync。

### 3.3 列式段 `SegmentCodec`

- 文件格式：魔法数/版本 → 分区起点/行数/列数 → 每列元数据（列名、类型、编码、空值数、是否带 min/max 及值、payload 长度与 CRC32）→ 各列 payload。
- 编码：`STRING` 字典 + varint 索引；`LONG / TIMESTAMP` 首值定长 + zigzag varint 差值；`DOUBLE` IEEE 位串；`BOOLEAN` 位图；每列前置空值位图。
- 读取校验列元数据与表结构一致、列 payload CRC32 一致；段文件原子写入。

### 3.4 SQL 分析 `SqlEngine`

- 支持 `SELECT [DISTINCT] ... FROM 单表 [WHERE] [GROUP BY] [ORDER BY] [LIMIT [OFFSET]]`。
- 表达式：列、`BUCKET(col, millis)`、聚合 `COUNT(*) / COUNT(col) / COUNT(DISTINCT col) / SUM / AVG / MIN / MAX`、别名、`ORDER BY` 别名/序号。
- 条件：比较运算、`AND/OR/NOT`、`IS [NOT] NULL`、`[NOT] IN`、`[NOT] BETWEEN`、`[NOT] LIKE`。
- 裁剪：扫描列式段前基于 `WHERE` 与段/列统计（`min/max/nullCount`）做保守判定，跳过不命中的段并累计 `prunedSegments`。
- 投影下推：段扫描只解码 `SELECT` / `WHERE` / `GROUP BY` 涉及的列，其余列 payload 跳过不读、不常驻堆内存。
- 运行保护：`setMaxQueryResultRows`（结果行数上限）、`setMaxQueryMillis`（扫描中按截止时间中止超时查询）、`startAutoFlush`（后台定时落盘）。
- 聚合空输入返回单行（`COUNT=0`，其余 `null`）；排序 `null` 恒排最后。

### 3.5 落盘 / 压缩 / 保留

- `flush()`：内存行按分区写成段文件并截断 WAL；`close()` 自动 flush。
- `compact(table)`：先 flush，再把每个分区内的多段合并为一个段并删除旧段。
- `deletePartitionsBefore(table, cutoff)`：删除分区起点早于 cutoff 的整分区（内存 + 段 + 文件），不复活。
- `OlapStats`：tables / rows / memoryRows / segments / segmentBytes / walBytes / flushes / queries / ingestedRows / scannedSegments / prunedSegments。

## 4. 上下游

- 独立内嵌库 + 独立服务端 + 远程客户端，零跨仓依赖；可被日志/监控/ETL 类服务以 jar 方式直接引入，也可作为独立进程部署（`z-olap-server`）。
- 三种接入形态共用 `Olap` 契约：嵌入式 `OlapDb`、独立服务端 `z-olap-server`（HTTP JSON，默认 9200）、远程客户端 `OlapClient`。
- 发布坐标 `io.github.yuku123:z-olap`（core / protocol / server / client），准备 Maven Central（`-Pcentral` profile）。

## 5. 边界

- 并发模型：方法级公平读写锁——查询共享读锁可并行，写入 / flush / compact / 保留清理 / DDL 独占写锁；单条查询内部单线程执行。
- 段数据按查询按需解码（投影下推），无页级缓存、不常驻堆内存。
- 不提供分布式、副本、JOIN、子查询、二级索引、单行更新/删除与事务隔离。
- 服务端 HTTP 面默认回环（`127.0.0.1`）且无鉴权，按内网/同机调用定位；对外暴露需前置网关与鉴权。

## 6. 文档目录

- 本文件 `_doc/001_arch/00-overview.md` — 项目总览
- 根 `README.md` — 特性、快速开始、SQL 子集、存储布局与构建测试
