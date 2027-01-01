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
- [`_doc/003_script/`](_doc/003_script/) — 脚本与工具

## License

Apache License 2.0，见 [LICENSE](LICENSE)。

---

<!-- z-opc-foundation-sibling-registry:v1 -->
## 🔗 兄弟仓全景（z-opc-foundation 组织）

本仓隶属于 [z-opc-foundation](https://github.com/orgs/z-opc-foundation/repositories) 组织——一人公司基座的全部自研件（现存 93 仓，含私有仓；口径 2026-12-30 实读 lead 兄弟仓清单）。
> 产品成线后迁出本组织的仓（z-biz-erp / z-biz-rpa 迁入 [z-biz](https://github.com/orgs/z-biz) 组织）不在本清单内；已退役仓（z-agent-proxy / z-kb / z-ontology）迁至 [z-trash](https://github.com/z-trash) 组织 archived 只读。总清单权威持有处在 [z-opc-foundation-lead](https://github.com/z-opc-foundation/z-opc-foundation-lead) `008_组织规范/005_兄弟仓清单.md`。

| 仓 | 一句话说明 |
|---|---|
| [z-agent](https://github.com/z-opc-foundation/z-agent) | 云端 Agent 平台的库与 starter——ReAct/Plan 实现 + 注册中心 + REST 网关 + 只读控制面 |
| [z-agent-kernel](https://github.com/z-opc-foundation/z-agent-kernel) | Agent 框架基座——消息/工具/记忆/provider/会话 SPI + 轻量默认实现（纯 POJO 无 Spring） |
| [z-arthas](https://github.com/z-opc-foundation/z-arthas) | 纯 z-util 生态的 Java 在线诊断工具（对标 Arthas；原名 arthas，2026-12-24 正名）——attach 运行中 JVM，watch/trace/stack/monitor/tt/jad/dump/redefine/mc/ext；1.5.0 纯反射接入 z-jvm guest VM |
| [z-asset](https://github.com/z-opc-foundation/z-asset) | 企业资产台账——实物设备全生命周期 + 域名/证书/许可到期提醒 |
| [z-beat](https://github.com/z-opc-foundation/z-beat) | 轻量服务端日志采集代理（Z-BEAT）——按 z-observer 帧协议采集上报，配 z-observer / z-olap 消费 |
| [z-biz](https://github.com/z-opc-foundation/z-biz) | 商务外壳域——客户/合同/票据/对账四聚合 |
| [z-boot](https://github.com/z-opc-foundation/z-boot) | Spring Boot Starter 聚合仓 + 版本权威（火车制）——唯一消费入口 z-boot-parent |
| [z-bot](https://github.com/z-opc-foundation/z-bot) | 本地 agent 应用——终端 CLI + HTTP/SSE web 控制台 + 多通道 gateway（飞书/钉钉/webhook） |
| [z-cache](https://github.com/z-opc-foundation/z-cache) | RESP2 协议兼容的分布式内存缓存——Java 8 + Netty，Redis 客户端零修改直连 |
| [z-camuda](https://github.com/z-opc-foundation/z-camuda) | 【已退役·归档】基于 Camunda 的工作流封装层（原 z-wf 改名，与现行 z-wf 无共同历史） |
| [z-chaos](https://github.com/z-opc-foundation/z-chaos) | 纯 z-util 生态的 Java 混沌工程/故障注入工具（对标 ChaosBlade 的 JVM 方法级注入面）——attach 运行中 JVM，不改代码不重启，对指定类/方法注入延迟/异常/返回空值/比例抽样故障，destroy/reset 秒级回滚字节码 |
| [z-cognition](https://github.com/z-opc-foundation/z-cognition) | 业务认知域/认知舱——术语/概念/证据链 + memory/kb/ontology 渐进式模块 |
| [z-community](https://github.com/z-opc-foundation/z-community) | 社区线——技术社区/学习专栏/市场资源（自 z-team-org-community 独立成仓） |
| [z-config](https://github.com/z-opc-foundation/z-config) | 分布式配置中心 + 服务注册中心（类 Nacos）——Netty 长连接推送 + React 控制台 |
| [z-coord](https://github.com/z-opc-foundation/z-coord) | 分布式协调基础层（Raft 共识 + MVCC KV + Lease + Watch + Txn + 选主/锁/服务注册 recipe）——对标 etcd/ZooKeeper 内核，z-opcs/z-rpc 已依赖 |
| [z-crm](https://github.com/z-opc-foundation/z-crm) | 客户关系管理（CRM）——客户/联系人/商机/跟进/线索/合同/回款/任务/工单 9 表 + 总览统计，一个依赖拿到全套 `/api/crm/**` 与 `/z-crm/*` 前端面 |
| [z-ctc](https://github.com/z-opc-foundation/z-ctc) | 4A 中心——认证/授权/账户/审计，多租户 JWT + SSO 跨子域 |
| [z-db](https://github.com/z-opc-foundation/z-db) | 自研 Java 17 嵌入式关系型数据库——SQL/索引/事务/WAL+快照持久化 + JDBC 驱动 |
| [z-depot](https://github.com/z-opc-foundation/z-depot) | 自研制品仓库——Maven/npm/OCI 镜像与通用制品托管，替代外部 Nexus（2026-12-30 建仓并推送骨架） |
| [z-dms](https://github.com/z-opc-foundation/z-dms) | 数据源管控底座——统一登记、统一建池、统一探活、变更统一推送 |
| [z-docdb](https://github.com/z-opc-foundation/z-docdb) | 轻量嵌入式文档数据库（JSON 文档 + 过滤器 + 更新算子 + 二级索引 + 聚合）——存储引擎复用 z-util-kv，零第三方运行时依赖 |
| [z-env](https://github.com/z-opc-foundation/z-env) | 本地中间件与基础设施环境——31 个 docker-compose 场景 + make 一键运维 |
| [z-erp](https://github.com/z-opc-foundation/z-erp) | 进销存（ERP）全栈独立仓——物料/供应商/仓库/库存/采购/销售/退货/调拨/盘点 17 表 + 总览，出入库校验库存走事务回滚（⚠ 2026-11-18 旧 z-erp 迁入 z-biz 更名 z-biz-erp；本仓为 2026-12-19 同名重建新仓，与旧仓无共同历史） |
| [z-etl](https://github.com/z-opc-foundation/z-etl) | ETL 引擎——DataX 式线性作业 + Flink 式 DAG 流管道（键控状态/水位/窗口） |
| [z-ext](https://github.com/z-opc-foundation/z-ext) | Java 扩展点框架——@ExtPoint/@ExtImpl 运行期选实现，五档侵入方式 |
| [z-fms](https://github.com/z-opc-foundation/z-fms) | 新制造财务管理系统（FMS）——总账/凭证/科目/账簿/结账/应收应付/往来/资金/费用/成本/固定资产/工资/预算/发票税务/报表/分析/驾驶舱 16 域 + z-meta 元数据仓，`/api/fms/**` 与 `/z-fms/*` |
| [z-frontend-chart](https://github.com/z-opc-foundation/z-frontend-chart) | 平台共享图表包 @yuku123/z-frontend-chart——自研零依赖 Canvas 2D 引擎（16 类图型）+ ECharts 适配层 + ChartOption 契约（2026-12-19 自 z-frontend-render 隔离；0.3.0 图型大扩展） |
| [z-frontend-common](https://github.com/z-opc-foundation/z-frontend-common) | 全仓共享前端基座——AppLayout/LoginPage 等前端规范的唯一承载 |
| [z-frontend-markdown](https://github.com/z-opc-foundation/z-frontend-markdown) | Markdown 通用共享组件包（npm）——MarkdownLiveEditor/NoteMarkdown/MermaidBlock 单一真源 |
| [z-frontend-render](https://github.com/z-opc-foundation/z-frontend-render) | 平台共享前端渲染引擎——后端 schema 是唯一事实源，报表与低代码共用 |
| [z-graph](https://github.com/z-opc-foundation/z-graph) | 独立图数据库——MVCC 版本链存储 + OpenCypher 子集 + Bolt 风格协议 + React 控制台 |
| [z-gw](https://github.com/z-opc-foundation/z-gw) | 自研高性能 API 网关——Netty 手写运行时，Route/Predicate/Filter 模型可嵌 Spring Boot |
| [z-indexer](https://github.com/z-opc-foundation/z-indexer) | 【已抛弃·不克隆】代码索引服务——仓库注册表 + 定时重建索引 + 符号/调用链查询（CEO 2026-12-16 口径已抛弃，能力归 z-cognition 承接） |
| [z-introduce](https://github.com/z-opc-foundation/z-introduce) | 组织仓库展示站——全仓实测元数据汇总成可搜索静态站点 |
| [z-jvm](https://github.com/z-opc-foundation/z-jvm) | 用 Java 写的迷你 JVM——自研类加载 + 字节码解释器 + 宿主互操作；1.1.0 带 guest 诊断桥（可被 z-arthas attach 观测与热替换） |
| [z-kv](https://github.com/z-opc-foundation/z-kv) | 自研 Java 17 嵌入式有序 KV 引擎——LSM-Tree/WAL/SSTable/Bloom 过滤/快照/写批/分级压缩，零第三方运行时依赖（2026-12-30 建仓并推送；此前本地无 .git） |
| [z-laya](https://github.com/z-opc-foundation/z-laya) | 本地决策模型服务与语料/训练管理台——Jev 兼容的结构化判定（choice/score/noul 带概率），自养语料与模型（2026-12-30 建仓并推送；此前本地无 .git） |
| [z-lc](https://github.com/z-opc-foundation/z-lc) | 低代码平台——DB 驱动通用 CRUD 引擎 + 报表/模型设计框架 |
| [z-llm-agent](https://github.com/z-opc-foundation/z-llm-agent) | CLI Agent 服务化——把本机 CLI agent（CC/Hermes/Qoder 等）暴露成 OpenAI 兼容对话 API |
| [z-llm-gateway](https://github.com/z-opc-foundation/z-llm-gateway) | LLM 网关——OpenAI/Anthropic 双协议面 + 多 vendor 凭据池、限流与 token 记账 |
| [z-llm-msghub](https://github.com/z-opc-foundation/z-llm-msghub) | msgHub 中心消息路由——WebSocket 中心枢纽 + Agent 侧客户端 SDK |
| [z-mcp](https://github.com/z-opc-foundation/z-mcp) | MCP 服务端 + 上游聚合网关——Java 8 手写协议层，Spring Boot 自动装配 |
| [z-meta](https://github.com/z-opc-foundation/z-meta) | 元数据管理平台——租户/应用/接口清单登记 + @BizModel 业务模型采集 |
| [z-mill](https://github.com/z-opc-foundation/z-mill) | 资料磨坊——全格式文档转 Markdown/JSON/纯文本/HTML（对标 MinerU） |
| [z-mist](https://github.com/z-opc-foundation/z-mist) | KMS 分布式密钥/秘密管理平台——集中加密存储 + Netty 协议 + starter 嵌入 |
| [z-mq](https://github.com/z-opc-foundation/z-mq) | 自研分布式消息队列——NameServer+Broker+Store，形状对标 RocketMQ、自有 Netty 协议 |
| [z-msg](https://github.com/z-opc-foundation/z-msg) | 多通道消息 + WebSocket 实时下发基础设施——短信/邮件/站内信/Webhook/IM 平台 |
| [z-observer](https://github.com/z-opc-foundation/z-observer) | 可观测性域——指标/日志/链路 + 告警引擎 |
| [z-olap](https://github.com/z-opc-foundation/z-olap) | 自研 Java 17 嵌入式列式分析与日志数仓——时间分区/WAL/列式压缩段 + SQL 分析查询 + 保留与压缩 **（本仓）** |
| [z-opc](https://github.com/z-opc-foundation/z-opc) | 一人公司统一后端+统一前端——单 JVM all-in-one 承载协作/Agent/RPA/交易/资产等业务域与自研中间件 |
| [z-opc-foundation-lead](https://github.com/z-opc-foundation/z-opc-foundation-lead) | 组织治理大脑——事实表、强制规范、跨仓工具集、新机器恢复钥匙（本清单权威持有处） |
| [z-opcs](https://github.com/z-opc-foundation/z-opcs) | 任务撮合/服务市场——用户付费发布诉求，持有者接单完成，金额自动瓜分 |
| [z-ops](https://github.com/z-opc-foundation/z-ops) | 个人公司运维平台——部署单元/镜像构建/WebShell/K8s 巡检 + Ops Agent 执行器 |
| [z-oss](https://github.com/z-opc-foundation/z-oss) | 对象存储服务——自持 local 后端 + aliyun/s3 对接层，starter 注入 OssTemplate |
| [z-product](https://github.com/z-opc-foundation/z-product) | 产品设计信息汇总仓（开发域 PM 工件） |
| [z-qa](https://github.com/z-opc-foundation/z-qa) | 步骤式 API 链路测试平台——用例/计划/执行/报告/质量看板（对标 TestRail·MeterSphere） |
| [z-rpc](https://github.com/z-opc-foundation/z-rpc) | Java 8 + Netty RPC 框架——微内核 + SPI 插件化，形状参照 Dubbo/gRPC |
| [z-rtc](https://github.com/z-opc-foundation/z-rtc) | 生产级实时音视频基础层（WebRTC 信令 + SDP/ICE 协商 + SFU 房间转发 + 媒体轨道模型）——对标 LiveKit/Janus 传输面，JDK 17 + Netty，与 z-voice-demo（ASR/TTS 对话）分工不重叠 |
| [z-schedule](https://github.com/z-opc-foundation/z-schedule) | 分布式任务调度中枢（对标 XXL-Job）——选主 + 时间环排期，starter 嵌入宿主 |
| [z-script](https://github.com/z-opc-foundation/z-script) | 多 DSL 脚本平台 + Mock 平台——沙箱执行/版本灰度/可注册 MCP Tool，starter 内嵌 |
| [z-search](https://github.com/z-opc-foundation/z-search) | 自研 Java 17 全文检索与分析引擎——ES 风格 REST API + 控制台 |
| [z-security](https://github.com/z-opc-foundation/z-security) | 安全线缝合层（原名 z-biz-security，2026-12-15 正名）——场景化策略注册 + 四段流水线缝合与拦截判定 |
| [z-security-audit](https://github.com/z-opc-foundation/z-security-audit) | 审计与合规留痕（数据安全线留痕段）——事件模型 + 哈希链 + 事件出口 SPI + 留存期策略（原 z-audit，2026-12-21 核实 org 内已更名） |
| [z-security-baseline](https://github.com/z-opc-foundation/z-security-baseline) | 终端基线合规引擎（终端安全线预防面）——规则库 + 只读探针 + 判定 + 评分 + 报告 + CLI |
| [z-security-cloud](https://github.com/z-opc-foundation/z-security-cloud) | 云安全态势与权限治理工作台（安全线云原生面）——CSPM 配置检查 + CIEM 权限治理 + 暴露路径 |
| [z-security-compliance](https://github.com/z-opc-foundation/z-security-compliance) | 安全合规与治理工作台（安全线编排系统）——等保2.0/ISO27001 控制项 → 跨仓证据 → 四态评估 + 差距分析 |
| [z-security-detect](https://github.com/z-opc-foundation/z-security-detect) | 端点检测引擎（终端安全线判别面）——规则库 + 条件求值 + 窗口阈值 + 告警抑制 |
| [z-security-forensics](https://github.com/z-opc-foundation/z-security-forensics) | 终端取证引擎（终端安全线复盘面）——证据链 + 时间线 + 可核验取证包 |
| [z-security-llm](https://github.com/z-opc-foundation/z-security-llm) | LLM 应用安全守卫与评测工作台（安全线 AI 攻击面）——四点位护栏 + 工具分级策略 + 红队评测 |
| [z-security-mask](https://github.com/z-opc-foundation/z-security-mask) | 脱敏与遮蔽引擎（数据安全线脱敏段）——按敏感命中位置遮蔽，策略即数据（原 z-mask，2026-12-21 核实已更名） |
| [z-security-network](https://github.com/z-opc-foundation/z-security-network) | 网络安全策略审计台（安全线网络面）——规则表审计 + 遮蔽/冗余 + 推断暴露面 + 分段合规 |
| [z-security-redteam](https://github.com/z-opc-foundation/z-security-redteam) | 紫队与检测覆盖度工作台（安全线红队侧）——威胁画像 + 假设 + 覆盖度 + 检测工程待办 |
| [z-security-response](https://github.com/z-opc-foundation/z-security-response) | 响应处置引擎（终端安全线动手面）——剧本 + 审批闸 + 执行器 + 回滚 |
| [z-security-secret](https://github.com/z-opc-foundation/z-security-secret) | 凭据泄露检测台（安全线 secret 扫描面）——规则 + 掩码指纹 + 白名单 + 准入闸（不存原文不验活） |
| [z-security-sense](https://github.com/z-opc-foundation/z-security-sense) | 敏感识别与分类分级引擎（数据安全线底座）——规则目录 + 可插拔识别器 + 分类分级（原 z-sense，2026-12-21 核实已更名） |
| [z-security-supplychain](https://github.com/z-opc-foundation/z-security-supplychain) | 软件供应链安全与准入工作台（安全线供应链面）——SBOM + 依赖漏洞 + 许可证 + 制品验签 + 准入闸 |
| [z-security-telemetry](https://github.com/z-opc-foundation/z-security-telemetry) | 终端采集与遥测引擎（终端安全线事实来源）——事件模型 + 5 类探测器 + 编排 + 去重 + NDJSON 导出 |
| [z-security-threatintel](https://github.com/z-opc-foundation/z-security-threatintel) | 威胁情报与狩猎工作台（终端安全线情报面）——IOC 库 + 导入校验 + 指标比对 + 狩猎 |
| [z-security-threatmodel](https://github.com/z-opc-foundation/z-security-threatmodel) | 威胁建模与风险评估工作台（安全线设计期）——DFD + STRIDE + 攻击树 + DREAD + 覆盖矩阵 |
| [z-security-vuln](https://github.com/z-opc-foundation/z-security-vuln) | 脆弱性管理工作台（安全线处置闭环）——漏洞/资产目录 + 状态机 + SLA + 例外到期 + 逾期复测 |
| [z-security-watermark](https://github.com/z-opc-foundation/z-security-watermark) | 水印引擎（数据安全线水印段）——显式文字/图片隐写/盲水印，三种技术成对「打+验」（原 z-watermark，2026-12-21 核实已更名） |
| [z-skill](https://github.com/z-opc-foundation/z-skill) | Skill 平台聚合器——归一化各家 Skill 形状，再按各家 API 形状发回 |
| [z-surl](https://github.com/z-opc-foundation/z-surl) | 短网址服务——短码生成/解析/命中统计，starter 一行集成 |
| [z-task](https://github.com/z-opc-foundation/z-task) | 任务协作平台——项目空间/看板/任务卡片（看板范式，对标 Trello·Teambition） |
| [z-team](https://github.com/z-opc-foundation/z-team) | 数字员工协同域——全栈独立仓，自 z-opc 毕业 |
| [z-trade](https://github.com/z-opc-foundation/z-trade) | 交易域独立仓——自 z-opc reactor 迁出 |
| [z-training](https://github.com/z-opc-foundation/z-training) | 培训线——课程/路径/考试/素材/视频/积分（自 z-team-org-learning 独立成仓并更名 training） |
| [z-tsdb](https://github.com/z-opc-foundation/z-tsdb) | 自研 Java 17 嵌入式时序数据库——标签索引/时间分区/WAL/列式压缩段 + 降采样聚合 |
| [z-util](https://github.com/z-opc-foundation/z-util) | 底层 Java 工具库——89 个模块 POM，Java 8/17 口径，按需引用按需升级 |
| [z-vector](https://github.com/z-opc-foundation/z-vector) | 自研 Java 向量数据库——嵌入式+可独立部署，ANN+Payload 过滤，兼容 Qdrant REST |
| [z-voice-demo](https://github.com/z-opc-foundation/z-voice-demo) | 语音链路 demo——流式识别→kernel LLM→流式 TTS→可打断 的契约验证实现 |
| [z-webide](https://github.com/z-opc-foundation/z-webide) | 企业级 WebIDE 后端——Git 仓/共享目录秒变 code-server 实例，全生命周期管理 |
| [z-wf](https://github.com/z-opc-foundation/z-wf) | 自研流程引擎——不依赖 Camunda/Flowable，定义层与运行时全自研 |
