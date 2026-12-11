# 会话管理

对齐阿里云 DAS 的「会话管理」：实时看每个节点的会话、异常会话和统计。页面的结束会话入口仍只生成 KILL 文本；后台每分钟留存异常会话，事后还能看到「当时谁持锁」。部署方明确启用后，后台扫描还能自动终止指定实例备节点的已证实元数据锁持有者、执行超过一小时的 SQL、持续超过一小时的未提交事务。主节点保持原来的提示和人工文本入口。

## 页面

左侧「会话管理」。MySQL 实时页打开、切换实例或节点时立即读取；页面可见时，直连节点各自每 4 秒刷新，DAS 或读取失败的节点每 30 秒重试，不阻塞其他节点。切到历史、其他页面或隐藏标签后暂停实时刷新。实时刷新与每分钟的后台留存互不等待。默认传输活跃和异常会话，切到「全部会话」才读取空闲连接；统计始终覆盖全部会话。MongoDB 和 StarRocks 的读取方式不变。

- **实例会话**：异常会话、运行中会话（含 Query / Execute / Prepare）、会话总数、运行中最长；下面每个节点一行，读取失败的节点写明原因（没权限 / DAS 限流 / 超时），不影响其他节点。
- **会话统计**：按用户、按访问来源、按数据库，各给会话总数、活跃数（运行中或在未结束事务里）、异常数；点一行只看它，再点取消。
- **会话列表**：「异常会话 / 活跃会话 / 全部会话」三个范围，关键词和最短执行时间筛选，按执行时间 / 事务时长 / 会话号排序，100 条一页；表头的复选框一次选中 / 取消本页全部可结束的会话（受保护的不选，本页只选了一部分时显示半选）。每个节点的列表保留全部异常会话和已证实持锁会话，其余各按时长最多 1000 / 1500 条，更多的在统计里仍计入（响应的 `truncated` 为真时页面说明）。
- **导出活跃会话**：当前快照里活跃会话的 CSV（单元格以 `= + - @` 开头时加引号前缀，表格软件不会把 SQL 当公式）。
- **历史（留存）**：选时间窗，列出该窗口里留存到的异常会话——首次 → 最后看到、最长执行、最长事务、原因、命令 / 状态、SQL；持锁连接排最前；「同时段」按钮以某一行为中心看前后 2 分钟。窗口顶部给每个节点的快照数和应有数，少于 70% 标「留存有缺口」，缺口里的空白不等于没有异常。

## 异常会话

| 原因 | 判定 |
|---|---|
| 持锁阻塞 `mdl_blocker` | `metadata_locks` 中已授予锁，与同表的等待请求冲突；按实际锁类型判断，不按时长猜 |
| 等待锁 `lock_wait` | 状态明确等锁或锁明细显示PENDING，包括Prepare；无需等满30秒 |
| 语句运行过久 `long_running` | Query、Execute、Prepare、Fetch等执行超过原阈值 |
| 事务过长 `long_trx` | 未结束事务超过原阈值，包含只读事务 |
| 未提交事务 `idle_trx` | 事务未结束且Sleep超过原阈值，包含只读事务 |

事务以 `INNODB_TRX` 的记录为依据。只读事务可能没有非零事务号，但仍会持有事务级表结构锁；不能过滤 `trx_is_read_only=1`，也不能用行锁数为0排除表结构锁。

### 精确持锁关系

检测到元数据锁等待后，在同一节点补读 `performance_schema.metadata_locks` 与 `threads`。按对象和锁兼容关系关联已授予锁与等待锁，映射到真正的 `PROCESSLIST_ID`。页面将持锁连接列为异常并置顶，显示持锁表及被堵连接；复制线程可以显示为等待者，但不能选择结束。

不以 `@@performance_schema=OFF` 跳过探测：部分RDS内核仍提供这两张表。读取失败明确显示锁关系不可见，不用时长猜测冒充已证实持锁。历史保留锁关系；旧版的“疑似持锁”只作为历史候选展示。

## KILL 语句

- **生成解锁语句**：对当前已证实的持锁业务连接生成 `KILL CONNECTION`，不混入复制线程和排队受害者；一键覆盖列表中的全部持锁者，不受当前页码影响。
- **生成KILL语句**：保留原勾选入口，可结束自己选择的普通会话；“终止语句”仍保留，但不会为空闲事务生成无效的 `KILL QUERY`。
- 生成和复制都会绕过快照缓存重新读节点，核对节点身份、连接号、账号、来源端口和内部线程号。已结束、连接已变化或已不再持锁的条目不生成，并逐条说明原因。失败时清掉旧文本，不让旧文本继续被复制。
- 文本只有逐条带路由Hint的 `KILL CONNECTION <id>;` 或 `KILL QUERY <id>;`；主节点在前。复制/系统线程、云内部账号和缺连接号的行不生成。此页面接口只生成文本，不执行 KILL；后台自动处理独立受下节配置控制。
- **在实例的代理连接执行，不能连主库直连地址执行从节点KILL。** 备节点使用 `/*FORCE_NODE='<节点ID>'*/`，主节点使用 `/*FORCE_MASTER*/`；单备测试代理沿用 `FORCE_SLAVE`。mysql命令行加 `-c` 保留注释，DBX不要剥掉每行Hint。
- 重新核对能保证生成时对象存在且身份匹配，不能保证复制后连接永不自行结束。`Unknown thread id` 要核对连接地址、注释是否保留、对象是否已结束；不吞掉报错，不用跳过复制日志替代解锁。

在MySQL 8.0.36隔离演练中，两个Sleep只读事务持锁，RENAME与真实COM_STMT_PREPARE排队；只生成两个持锁者的KILL CONNECTION并实际执行，RENAME继续、Prepare退出等待，锁等待归零。生产取证的双节点10/4个持锁者与395/396个排队查询分别作回归测试，避免再把受害者当根因。

## 备节点自动处理

私有 `data/session-auto-kill.json`：`{"enabled":true,"instances":["rm-example"]}`。只列本次已授权的实例；没有文件或 `enabled:false` 时不执行。配置热读取。查询与复核使用 `schema-instances.json` 的既有只读账号，终止连接使用独立的 root 执行器；不开放 HTTP 执行入口。

自动处理独立于每分钟留存：每个已启用备节点各有工作线程，每秒检查元数据锁，节点之间互不等待。只读取存在等待的表及相关连接；同表同类型等待用两个不同线程代表核对冲突，保留全部持锁者，排队数量不会扩大逐条处理的读取量。每批完成立即重查并处理新出现的持锁者，无需等下一分钟。超过一小时的 SQL 和事务仍每 60 秒检查。保存处理前证据后执行，范围仅限 `secondary` 且实际 `read_only=1` 的节点：

- 锁关系已完整证实的 MDL 持锁业务连接，不等时长；不把排队受害者当持锁者。
- Query / Execute / Prepare / Fetch / Field List 等正在执行的 SQL，执行时间严格大于 3600 秒。
- 未提交事务的持续时间严格大于 3600 秒，包括 Sleep 和只读事务；普通空闲连接不算。正好 3600 秒不触发这两项。

沿用复制线程、系统线程和平台账号保护；主节点只保留原提示，不自动执行。每条都是带本节点 Hint 的 `KILL CONNECTION`。执行前使用既有只读账号实时重查连接身份、持锁关系或超时条件，并核对 root 执行连接的节点身份；执行后查服务端连接是否消失以及剩余锁等待，不把命令返回 OK 当作已解除。已变化或自然结束的连接不执行；不增加等待时长、比例、批次数上限或新的审批。

### root 的唯一用途

`app.session_kill_executor` 在独立容器运行，沿用非 root 操作系统用户。定时任务的原始 `config.ini` 仅只读挂载到这个容器，数据库 root 口令只在执行器进程内读取；主应用、其他 worker、通用查询配置与环境变量均不接收此口令。原定时任务及其配置不修改。

执行器只监听权限 0600 的 Unix socket（父目录 0700），没有 TCP 端口；协议只接受实例、节点、完整节点身份和连接身份，不接受 SQL 字符串或任意连接地址。实例与只读代理地址由执行器专用配置绑定，节点必须在既有慢日志登记中。执行器独立使用既有只读账号再次判定三类触发条件，复核实际 `read_only=1`、节点 UUID、连接来源端口及事务身份，拒绝主节点、受保护线程及已经变化的对象。

root 连接只进行固定的自身/节点身份检查以及由整数连接号生成的带节点 Hint 的 `KILL CONNECTION`，不读取业务表、不执行通用 SELECT、DML、DDL、授权或日志清理。SQL Insight 的会话读取、结构对比、General Log 采集/清理和 EXPLAIN 入口明确拒绝 root。连接初始化由数据库驱动完成。执行器不改变数据库账号权限；不同备节点可同时执行，同节点顺序处理。连接已结束（含执行时返回 1094）记录为跳过并复查其已不存在，继续同批其他连接；其他错误或结果未知写入原动作记录，由该节点后续检查复核。

部署时用同一云端 CI 镜像运行 `python -m app.session_kill_executor --data-dir <只读配置目录> --policy <专用配置JSON> --socket <Unix socket>`。专用配置只有 `instance`、`host`、`port`、`readUser`、`credentialFile`，不包含口令；前四项必须匹配只读配置。仅执行器挂载原始凭据文件，主应用仅共享 socket 目录。状态包含 `read_user`、`kill_executor`、`executor_available`、`mdl_interval_seconds`、`parallel_nodes` 及各节点工作线程、最近扫描时间和耗时，每条成功动作记录实际执行账号。

处理前意图、节点身份、连接/SQL、命中原因、实际 KILL 和处理后结果记入原 `session-history.sqlite3` 的 `session_action` 表，已结束记录沿用原七天留存，结果未确认的 pending 不自动清除。`GET /api/sessions/status` 的 `auto_kill` 给当前规则、每节点最后处理结果及最近 20 条动作；20 只是显示数，不是执行上限。关闭只改本文件，不停扫描，不改已有页面入口。

## MongoDB（1.34.6 起）

`mongo-instances.json` 里启用的 MongoDB 实例（`dds-…`）出现在同一个实例下拉框里，标「（MongoDB）」。页面、统计、列表、勾选、导出、留存和历史都是同一套，只是数据源、列和结束语句不同。

**成员**：后台线程每 5 分钟用 DDS 只读接口 `DescribeRoleZoneInfo`（角色 ID、主 / 备 / 隐藏、可用区）和 `DescribeReplicaSetRole`（每个角色 ID 的 VPC 地址）刷新，查到之前下拉框里没有这个实例；成员列表经 `GET /api/sessions/status` 的 `mongo` 字段给页面。隐藏节点没有连接地址。

**读取**：1.42.0 起生产实例直连成员读 `$currentOp`（见下「读取方式」）；隐藏成员没有地址，读 DAS。DAS 的 `GetMongoDBCurrentOp`（`InstanceId` + `NodeId`=角色 ID，不带过滤条件，与 DAS 控制台一致：每个客户端连接一行（生产主节点约 1300、备节点约 1200，空闲连接没有 opid）加后台线程）。2026-10-22 实测：`NodeId` 写一个不存在的号时接口**不报错、直接返回主节点的操作**，所以服务只发成员表里的角色 ID（其他一律 400 `SESSIONS_UNKNOWN_NODE`）；隐藏节点的角色 ID 可用。缓存、并发、失败码与 RDS 共用。

**一行是一个操作**，按 RDS 行的字段放，页面换了列名：

| 列 | 来源 |
|---|---|
| opid（下面一行是连接号 `connNNN`） | `OpId`（32 位整数，可能为负）、`Desc` |
| 驱动 | `Driver`（DAS 不给 MongoDB 的用户名） |
| 来源 | `Client` 的 IP（端口不参与统计） |
| 集合 | `Ns` |
| 操作 / 计划 | `Op`、`PlanSummary` |
| 命令 | `Command`，去掉 `lsid`、`$clusterTime`、`$db`、`txnNumber` 等噪声字段；过长时是 DAS 截断后的文本 |

异常只有一类「操作运行过久」：`Active` 且 `SecsRunning` 超过「语句运行超过」阈值（默认 30 秒）。DAS 对 MongoDB 不返回等锁、事务字段，所以没有等待锁 / 事务两类、没有疑似持锁，两个事务阈值输入框在选 MongoDB 时隐藏。「运行中」=`Active`。

**受保护（不生成语句）**：空闲连接 / 没有 opid（没有在跑的操作，killOp 无对象）；`Desc` 不是 `connNNN`（`TTLMonitor` 等内部线程）；集合在 `local.`（oplog 读取）或驱动是 `NetworkInterfaceTL` / `MongoDB Internal Client`（副本集内部连接）；`hello` / `isMaster` / `ping` / 认证命令（驱动探活，长轮询的 `hello` 也不算异常）。

**killOp 语句**（1.42.0 起只有 killOp，没有核对脚本）：opid 是每个成员各自的计数器，同一个数在别的成员上是别人的操作，所以每个成员单独一段，用 mongosh **直连该成员**（`mongosh "mongodb://<成员 VPC 地址>:3717/admin?directConnection=true" -u <账号> -p`，页面写在每段上方，有单独的复制按钮）；每个操作一行：`db.adminCommand({killOp: 1, op: <opid>});`。连错成员会结束别人的操作，所以服务端在写这些行之前先重新读成员，确认每个 opid 仍在跑、仍是你选中时的那条连接（`connNNN`），不是就拒绝（`SESSIONS_CHANGED`）。


文本里只有整数 opid，客户端发来的内容进不了代码。killOp 只结束操作、连接保留，没有 KILL / KILL QUERY 两种模式；执行账号要有 `killop` 权限（只读账号不行）。隐藏节点没有地址，不生成，提示到 DAS 控制台的会话管理里结束。

## 读取方式：直连（RDS MySQL 1.41.3 起，MongoDB 1.42.0 起）

DAS 的 `GetMySQLAllSessionAsync` 是异步接口（先发起、再每 1.5 秒轮询），一个节点 2–3 秒，六个节点并发只开 2 路，冷读一次约 7 秒。同样的事实一条 `information_schema` 语句就能查到，所以 RDS MySQL 节点改为**直连数据库读取**，DAS 只做回落。线上实测（生产实例，6 节点、每节点约 2100 个会话）：一次查询 20–60 ms，6 节点并行约 0.2 秒。MongoDB 成员同理：DAS 每个成员 1.5–2.2 s，直连 `$currentOp` 20–70 ms。

- **语句**：每节点一条只读SELECT关联PROCESSLIST与全部INNODB_TRX，包括只读事务；另取服务端ID、主机名、UUID、来源端口。发现元数据锁等待时再补一条锁明细SELECT，不改任何源库参数。
- **账号和地址**：复用 `schema-instances.json`（`RDS_BINLOG_SCHEMA_CONFIG`）里该实例的只读账号（权限 `SELECT, PROCESS, SHOW VIEW`）和读写分离地址；备节点走该地址并带 `/*FORCE_NODE='<节点 ID>'*/`，主节点不在这个只读代理的节点列表里（`FORCE_NODE` 报 `force hint server node is not found`），改连实例自己的地址 `primaryHost`。不新增凭据、不存任何新口令。
- **开关**：`data/session-direct.json`，没有这个文件就不直连。每次改动后自动重读，不用重启：`{"enabled": true, "instances": {"<实例 ID>": {"primaryHost": "<实例主地址>"}}, "excludeUsers": ["<本部署专有的平台账号>"], "cacheSeconds": 3, "connectTimeoutSeconds": 3, "readTimeoutSeconds": 8, "maxExecutionMs": 5000}`（`excludeUsers` 和后四项可省，范围见 `app/direct_sessions.py`）。`{"enabled": false}` 或删文件立即回到 DAS；只列出的实例才直连。MongoDB 实例写 `"dds-…": {}` 即可（成员和账号来自 MongoDB 登记）；代理不认节点 ID 的实例可加 `"standbyHint": "FORCE_SLAVE"`（只在它恰好一个备节点时有效）。
- **读不到就回落**：没有凭据 / 角色未知 / 连不上 / 查询失败 / 落点不对（`@@read_only` 与角色不符，或同实例另一个节点已用过这个 `@@server_id`——说明 Hint 没送到）都读 DAS，节点的 `fallback` 写原因码，页面快照行写「N 个节点直连失败，已回落 DAS」。该节点之后 30 秒内不再试直连（连续失败翻倍，最长 10 分钟），日志只在失败那一刻写一条 WARNING（`direct read failed, reading DAS instead`）。
- **缓存**：直连结果缓存 3 秒（DAS 仍是 10 秒），页面、实时视图、留存循环共用；KILL生成与复制核对不使用缓存。
- **没有直连通道的成员**（MongoDB 隐藏成员，没有地址）：实例按直连读取时，页面不为它等 DAS（约 1 秒），而是沿用留存循环每分钟取的快照（最多 90 秒前），快照行写「N 个节点没有直连通道，沿用 X 秒前的快照」，头部时间只算当次读到的节点；留存循环停了或快照更旧就照常读 DAS。
- **MongoDB 直连**（`app/direct_mongo_sessions.py`）：账号是 MongoDB 采集器已在用的只读账号（`mongo-instances.json` 的 `credentialsFile` / `readonlyUsername`，角色 `read` / `readAnyDatabase` / `clusterMonitor`，含 `$currentOp` 要的 `inprog`）；建连后和采集器一样核对认证身份与角色，不符就拒绝并回落；一次读 = `hello`（核对角色：登记为主的必须是 `isWritablePrimary`、登记为备的必须是 `secondary`，同一个成员名也不能被两个节点认领）+ 一条 `$currentOp`（`allUsers`、`idleConnections`，后接 `$project` 只留页面用的字段，`maxTimeMS` 5000）。只读，不发写命令。每成员保持一个客户端（认证一次），读失败就丢弃重建，关直连时关闭。
- **MongoDB 与 DAS 的差别**：直连列出成员自己的全部 `connNNN` 连接（和 `serverStatus.connections.current` 一致，DAS 少约 20%）；驱动的监控流（`hello` / `isMaster`，每个客户端一条长连接，生产上每成员约 230 条）算连接不算「运行中」操作（DAS 也只显示 1–8 个运行中）；成员内部线程和本服务自己的操作不列。
- **和 DAS 的差别**：直读包含DAS可能未返回的只读事务，并用真实表结构锁关系确定持锁者；平台复制线程只在它参与锁等待时补入，仍受保护。
- **测试实例**：测试实例的只读账号只有 `SELECT, SHOW VIEW`，没有 `PROCESS`，直连只看得到自己的线程（`INNODB_TRX` 直接拒绝），所以该实例的直连读取会报 `direct_no_process_privilege` 并回落 DAS。DBA 在测试实例的主节点执行 `GRANT PROCESS ON *.* TO '<只读账号>'@'%';` 之后，在 `session-direct.json` 的 `instances` 里加上该实例（`primaryHost` 是实例自己的地址；测试实例的代理不认节点 ID，加 `"standbyHint": "FORCE_SLAVE"`）即可，不用重启。

## 留存

后台线程 `session-retention`，随服务启动，默认开启（MongoDB 实例的每个成员同样每分钟读一次、存「操作运行过久」的操作）：**每 60 秒、每个节点读一次**（一个节点每 `interval / 节点数` 秒轮到，至少间隔 5 秒），只留主实例的节点，异常会话和已证实持锁会话存 7 天。它和页面共用同一个读取器（`LiveSessions`），所以共用 10 秒缓存和「同时最多读两个节点」的限制；读的是已登记采集慢日志的节点，不会对别的实例用云身份。

- **存什么**：`data/session-history.sqlite3`（WAL）。`snapshot` 每次读一行（会话总数、运行中、活跃、异常数、最长运行、等锁数）；`abnormal` 每个异常会话一行，跨快照合并——同实例、节点、会话号、用户、来源，且距上次看到不超过 5 分钟，就更新 `last_us` / 最大值 / 原因并集 / 最新状态和 SQL，一个异常一小时的会话是一行而不是六十行。普通会话只计数、不存。
- **SQL 原文**：1.40.3 起去掉采集视图和留存层的 2000 字符裁剪，保存上游返回的全部文本；历史列表保留摘要，点击可查看、复制原文，实时列表也有「原文」入口。`sql_chars` 是上游返回文本的字符数，`sql_truncated` 表示已知截断（如 MongoDB 的 `$truncated`），不保证上游本身返回完整。原文可能含敏感值，访问范围沿用现有策略。
- **旧版兼容**：启动时只给留存 SQLite 添加可空元数据列，不回填、猜补已丢失文本；旧记录提示「旧版记录可能截断」。跨快照保留首条语句，只允许同一前缀的更长原文补齐它，不用连接上的其他语句覆盖证据。
- **清理**：每小时删 `last_us`（快照 `ts_us`）早于保留天数的行。
- **开关与参数**：`data/session-retention.json`，每个周期重读，不用重启——`{"enabled": false}` 关掉；`intervalSeconds`（30–3600，默认 60）、`retentionDays`（1–60，默认 7）、`instances`（实例 ID 数组，空表示主实例加已启用的 MongoDB 实例）。文件没有就用默认值；文件写错时按默认值运行并写 WARNING。
- **失败**：DAS 拒绝（限流、没权限、超时）时这个节点按 2×、4× … 最多 10 分钟退避重试，一段失败只在第一次写一条 WARNING（带错误码），恢复时写一条 INFO；别的节点不受影响，页面顶部的留存条显示「N / M 个节点最近读取失败（原因）」。`GET /api/sessions/status` 给开关、参数、每个节点最近一次成功时间、连续失败数和存储规模。
- **成本**：阿里云「会话管理」（实时看会话、结束会话、SQL 限流等）属 DAS 基础服务，文档没有按调用次数收费的条目；本功能只调只读的 `GetMySQLAllSessionAsync`，不用收费的「会话管理与分析」（实时事务、锁等待、全量锁分析，运维服务）。6 个节点每分钟一次约 1.7 万次读取 / 天。本机成本是 yy-ecs 上每天几十 KB 到几 MB 的 SQLite。

## 接口

| 接口 | 说明 |
|---|---|
| `GET /api/sessions?instance=&nodeId=&blockingSeconds=&trxSeconds=&idleTrxSeconds=&source=&scope=` | 实例（或一个节点）的会话视图；`source=das` 强制读 DAS（默认自动：开了直连的实例读库，失败回落 DAS），MySQL 的 `scope=active` 只省略普通非活跃行，仍返回完整统计和所有异常、锁等待及已证实持锁行；默认 `all`。每个节点带 `source`（`mysql` / `das`）和直连失败时的 `fallback` 原因码；`nodeId` 留空读该实例全部已登记节点，最多 3 个并行。每个节点 `status: ok` 带 `overview` / `holders` / `stats` / `sessions` / `truncated` / `observed_at_us` / `cached`，失败的带 `code` / `message`；`partial` 表示有节点失败 |
| `GET /api/sessions/history?instance=&nodeId=&startEpochUs=&endEpochUs=&limit=` | 留存的异常会话（默认最近 1 小时，窗口不超过 31 天，最多 500 条）、每个节点的快照覆盖、节点标签和留存状态 |
| `GET /api/sessions/status` | 留存线程状态，和 `direct`（直连读取是否开、哪些实例、哪些节点刚回落到 DAS 及原因） |
| `POST /api/sessions/kill-statements` | 生成 KILL 语句，`{instance, mode: connection|query, purpose: selected|mdl_blockers, nodes: [{node_id, snapshot_us, sessions: [...]}, …]}`（顶层直接给 `node_id` / `snapshot_us` / `sessions` 是单节点写法），所有节点合成一段：返回 `text`（全部 KILL，主节点在前）/ `checks`（恒为空）/ `statements` / `session_ids` / `skipped`（每条带 `node_id`）/ `nodes`（每个节点的 `role` / `hint`（节点 ID 不能写进 Hint 时为空，页面提示直连）/ `snapshot_us` / `session_ids` / `statements` / `skipped`） |

所有接口只接受已登记采集慢日志的（实例，节点），否则 400（`SESSIONS_UNKNOWN_INSTANCE` / `SESSIONS_UNKNOWN_NODE`）；错误码 `DAS_PERMISSION_DENIED`（403 语义，节点级）、`DAS_THROTTLED`、`DAS_TIMEOUT` / `DAS_UNREACHABLE` / `DAS_FAILED` 写在节点的 `code` 里。

## 边界

- 不调用 DAS 的结束会话 API（`CreateKillInstanceSessionTask`）：它必填数据库账号和密码，RAM 动作是写权限且不能限定到某个实例，`NodeId` 文档只写给 PolarDB 用，而 8769 没有登录；要做得先有鉴权、专用的最小权限库账号和审计。
- 不做 SQL 限流、自动限流（DAS 的写操作，本服务只有只读身份）、10 秒 SQL 分析和 SQL 优化（DAS 云端能力；慢日志和分析洞察里已有对应的证据）。
- 访问保护：1.39.2 起敏感 API 默认只允许回环 TCP 对端；部署可在私有 `data/http-access.json` 显式登记隔离 worker 网络。公网匿名请求一律拒绝，Host、Origin 和 X-Forwarded-For 不能替代身份。公网登录方式和 HTTPS 入口需由部署方另行审定；没有该入口时只用受控 SSH 转发。此边界不授予任何数据库写入或 KILL 权限。
- 会话号只在同一个节点、同一次服务进程里有意义：节点重启后号会重来，服务端因此在生成前按「会话号 + 用户 + 来源地址」重新核对。8.0.28 上有过被 KILL 的空闲会话没释放元数据锁的情况（实例现为 8.0.36），杀完用 `sys.schema_table_lock_waits` 确认锁真的没了。
- 留存是每分钟一次的采样：不到一分钟的异常可能漏掉；留存刚开启或某节点读取失败的时间窗有缺口，页面会标出来。

## 验证

`python -m unittest tests.test_direct_sessions tests.test_session_view tests.test_session_store tests.test_session_collector tests.test_session_service tests.test_live_sessions tests.test_mongo_sessions tests.test_server_roles_and_windows -q`；`node --test tests/test_sessions_ui.cjs tests/test_workspace.cjs`。用线上节点的真实 DAS 快照回放过判定（事务字段只在有事务的会话上出现、`TrxId` 为 `"0"` 的 Sleep 不算事务、`Binlog Dump GTID` 被保护、运行中会话数与接口的 `ActiveSessionCount` 一致）。
