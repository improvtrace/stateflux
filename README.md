# stateflux

基于定时触发的任务调度框架，由 pam 的 `backend/internal/schedule-stable` 搬运而来
（Go 包名沿用 `schedule`，import 路径 `github.com/improvtrace/stateflux`）。
设计与决策记录见 [docs/DESIGN.md](docs/DESIGN.md)。

cron 到点 → listener 分发事件 → CronScheduler 取 factory 批次 → publisher 落表
发布 → dispatch 按集群节点表路由（queue:<resource>/<node>）→ queue 执行 →
完成事件回流（Redis Stream）由控制面落终态，对账兜底收敛与重派。

角色分工（DESIGN.md D23/D25）：**控制面**（对账、恢复重派、完成事件消费、
终态落表）只在 LEADER 上运行，随 dm 的运行时角色自动启停（CANDIDATE 热备）；
**执行面**（worker 消费各自队列、执行 handler）在所有节点常驻，不写集群事实
源——终态经完成事件回到控制面。

其他节点提交持久化任务只需经 Dispatcher：带 `AttributePersistent` 标记的
Signature 会被包装成 `persistent_forward` 仅投递到 leader，由 leader 侧
`tasks/persistents` 先落 task_persistents 再重新发布（DB 写入收敛在 leader）。

## 数据流

[![stateflux 数据流](docs/data_flow.svg)](docs/data_flow.svg)

左列是 `task_persistents` 的阶段，与触发迁移的步骤对齐；右列是 Redis 与 dm 服务。
实线为任务 / 数据流，虚线为对账 / 重派。点击图片查看原图。

## 目录布局

```
stateflux/                       # 根包 package schedule：entry（Run + wire 装配集）+ scheduler（Listener + CronScheduler + Publisher）
├── api/dm/                      # dm 服务集群节点查询接口的精简 proto 与生成码（dispatch 节点表来源）
├── cluster/                     # 集群节点发现的 gRPC 实现（dm 服务客户端，实现 dispatch.ExtClusterDiscoverer）
├── cmd/
│   ├── stateflux/               # 服务入口（cobra）：装配配置、校验数据库就位、运行调度器
│   ├── datamigrate/             # 数据库迁移的独立工具（cobra）
│   ├── verify/                  # 运行态验证器（integration 标签）：跑特性测试任务并断言，make verify
│   └── mock-dm/                 # dm 服务的本地桩（cobra）：按节点数自动生成集群节点表
├── config/                      # 配置：config.go + config.conf.example（ini）+ 三节点集群示例（config.conf.leader / candidate / follower）
├── completion/                  # 完成事件通道：worker 终态 → Redis Stream → 控制面落表
├── dispatch/                    # 发布器：节点匹配 + 分节点路由 + 持久化转发
├── docs/                        # 设计与决策记录（DESIGN.md）、数据流图（data_flow.svg）与业务任务表示例 schema
├── internal/testutil/           # 测试替身：miniredis / SQLite 内存库（queue 与 states 的单元测试）
├── internal/verify/             # 运行态验证的纯逻辑：/metrics 解析、期望求值、JSON 日志扫描（cmd/verify 使用）
├── migrations/                  # 数据库迁移的全部逻辑
│   ├── *.sql, atlas.sum         #   版本化迁移（由 ent schema 经 Atlas 生成，不手写）
│   ├── migrate.go               #   加载（Dir）、查询待应用项（Pending）、执行（Migrate，目标库不存在时先建库）
│   ├── format/                  #   迁移 SQL 的美化格式器
│   └── gen/main.go              #   由 ent schema 生成增量迁移的工具
├── queue/                       # machinery fork：异步执行框架（Redis only）
├── scripts/                     # 运维脚本（maintain.sh：本地 PostgreSQL/Redis 依赖的 Docker 部署）
├── states/                      # 调度事实源 task_persistents 的数据访问
│   ├── task_persistent.go       #   领域类型、repo 接口与 ent 实现
│   ├── client.go                #   连接构造（Open 含启动期就绪检查 / NewClient）
│   ├── ledger.go                #   发布侧的加速索引
│   ├── reconcile.go             #   对账：在途超时收敛 + pending 重派
│   └── ent/                     #   ent schema（表结构的唯一来源）与生成码
├── telemetry/                   # 遥测：指标契约 + 埋点仪器 + otel SDK 装配（名称/类型/标签/语义/查询与告警，见 telemetry/README.md）
└── tasks/                       # 任务定义核心包（TaskSpec/Registry/Factory）；业务任务按目录新增
    ├── example/                 #   框架特性测试任务：一目录一任务，integration 构建可选启用（见下「特性测试任务」）
    │   ├── cronbatch/           #     Durable 定时批次：factory 落表发布、并发消费
    │   ├── cronstateless/       #     非 Durable 定时直发：固定 Payload，taskID=0
    │   ├── disabled/            #     任务开关：Enabled=false，注册但不调度
    │   ├── forward/             #     持久化转发：AttributePersistent → leader 落表重发
    │   ├── idempotency/         #     幂等键去重：重复 tick 不重复落表与执行
    │   └── routing/             #     分节点路由：hash_bucket 作为散列键随行携带
    ├── persistents/             #   持久化转发消费侧：persistent_forward 落表后重发（不生产任务）
    └── sayhello/                #   内置演示任务：每 30s 发一句问候语（非 Durable 直发，一目录一任务的在库样板）
```

## 运行

```sh
go build -o bin/ ./cmd/datamigrate ./cmd/mock-dm ./cmd/stateflux

bin/mock-dm --config stateflux.conf --nodes 3   # 本地没有 dm 时：起 dm 桩，先于 stateflux
bin/datamigrate --config stateflux.conf   # 先迁移数据库（库不存在时自动建库；重复执行幂等）
bin/stateflux --config stateflux.conf     # 再启动服务
```

本地没有真实 dm 服务时，用 `mock-dm` 顶替：它复用同一份配置的 `[cluster]` 段（监听
地址与服务密钥），按 `--nodes` 自动生成集群节点表（`node-1` … `node-N`：`node-1`
LEADER、`node-2` CANDIDATE、其余 FOLLOWER，全部在线）。`stateflux` 启动时经
`ListClusterNodesStatus` 获取本节点 ID（响应的 `node_id`，不再由配置指定）：单实例
直接用默认的 `node-1`；本地模拟多节点时，为每个实例各起一个 `mock-dm`（不同
socket，`--node-id node-K` 指定该实例的身份），各实例的 `[cluster] address` 指向
自己的桩。

定时事件只有角色为 LEADER 的节点处理（D11）：CANDIDATE 与 FOLLOWER 照常 tick，
但事件被忽略（debug 日志 `schedule: cron event ignored`），不生成任务。worker
在所有节点照常运行；对账、恢复重派与终态落表只在 LEADER（控制面，D25），
CANDIDATE 热备——被 dm 提升后在一个节点表 TTL 内接管。三节点集群可以直接用
`config/` 下的三份示例配置起起来——共用同一套 Redis，各自的 dm 桩与指标端口
（PostgreSQL 经代理各指其库：主/备指向中心库，从节点指向本地库，DSN 相同）：

```sh
bin/datamigrate --config config/config.conf.leader      # 三个节点共用一个库，迁移一次即可
bin/mock-dm --config config/config.conf.leader    --nodes 3 --node-id node-1    # LEADER
bin/mock-dm --config config/config.conf.candidate --nodes 3 --node-id node-2    # CANDIDATE
bin/mock-dm --config config/config.conf.follower  --nodes 3 --node-id node-3    # FOLLOWER
bin/stateflux --config config/config.conf.leader         # 再各起一个 stateflux
bin/stateflux --config config/config.conf.candidate
bin/stateflux --config config/config.conf.follower
```

观察点：只有 node-1 的日志出现 `cron batch processed` / `stateless task
dispatched` / `completion settled`；node-2 / node-3 在 debug 日志里是
`cron event ignored`，`/metrics` 上 `stateflux_cron_events_ignored_total` 随
tick 增长；`sum(stateflux_control_plane_active)` 恒为 1（node-1）。node-3 执行
的任务同样在秒级落终态（完成事件回流，不由它自己写库）。

配置只来自配置文件（ini）与命令行参数，不读取环境变量；显式给出的参数优先于
配置文件。完整配置项及说明见 [config/config.conf.example](config/config.conf.example)：

```ini
[postgres]
dsn = postgres://postgres:postgres@127.0.0.1:5432/stateflux?sslmode=disable

[redis]
addrs = 127.0.0.1:6379
db = 0

[cluster]
address = /tmp/pam/dm.sock
service_key = ...

[schedule]
reconcile_interval = 30s
```

| 命令 | 使用的配置段 | 说明 |
|---|---|---|
| `stateflux` | 全部 | 运行调度器，阻塞直到收到 SIGINT/SIGTERM；调度表不存在或 dm 不可达时启动即失败 |
| `datamigrate` | `[postgres]` | 应用待执行的迁移（目标库不存在时先建库）；`--dry-run` 只列出待应用项，不改动数据库 |
| `mock-dm` | `[cluster]` | dm 服务的本地桩：在 `[cluster] address` 上监听，按 `--nodes` 自动生成集群节点表、`--node-id` 指定响应里的本节点 ID；`--nodes 0`、本节点不在表内等非法值启动即失败 |

`stateflux` 的日志默认以 INFO 文本格式输出到 stderr；`--log-level debug` 打开
逐行发布、消费与对账细节，`--log-format json` 输出结构化日志供采集。日志内容
统一用英文（代码注释与文档保持中文）。指标契约（命名、标签、语义、采集点、
PromQL 与告警基线）见 [telemetry/README.md](telemetry/README.md)。

DSN 所指的数据库不存在时，`datamigrate` 先用 DSN 里的同一账号经维护库 `postgres`
建库（账号须有 `CREATEDB` 权限）；`--dry-run` 不改动数据库，此时只报错。
首次迁移要求数据库是空库（只允许存在账本表 `atlas_schema_revisions`）。

## 表结构变更

表结构的唯一来源是 `states/ent/schema`，迁移文件不手写，由 ent 内置的 Atlas
生成：

```sh
go generate ./states/ent   # 修改 schema 后重新生成 ent 代码
go run migrations/gen/main.go -name add_xxx \
  -dev-url 'postgres://postgres:postgres@127.0.0.1:5432/stateflux_dev?sslmode=disable'
```

`-dev-url` 指向一个空库，仅用于计算 diff。生成的迁移如实反映 schema 变更——
删列、删索引也会生成 DROP 语句，提交前请评审。

## 作为库使用

```go
dsn := "postgres://user:pass@host:5432/stateflux?sslmode=disable"

applied, err := migrations.Migrate(ctx, dsn) // 迁移：部署步骤，库不存在时先建库，重复执行幂等

client, err := states.Open(ctx, dsn)          // 校验连接可达且调度表已就位
defer client.Close()

dm := cluster.NewDM("/tmp/pam/dm.sock", "...") // 集群节点发现：dm 服务的 unix socket + 服务密钥
defer dm.Close()

err = schedule.Run(ctx, schedule.Config{
	RedisAddrs:        []string{"127.0.0.1:6379"},
	ClusterDiscoverer: dm, // 节点表与本节点 ID 来源（dispatch.ExtClusterDiscoverer）
	Repo:              states.NewTaskPersistentRepo(client),
})
```

## 测试

```sh
make test         # 单元测试：配置装配、节点路由、queue（miniredis）、states（sqlite）、迁移 SQL 格式器、dm 桩
make deps         # 以 Docker 部署 PostgreSQL 与 Redis（scripts/maintain.sh）
make verify       # 运行态验证：跑特性测试任务并断言（需先 make deps，约 3 分钟）
```

`make verify` 是集成层面的验证入口，取代 go test 式的集成测试：它把带
`integration` 标签的 stateflux 构建到临时目录，在独立的一次性数据库与 Redis
db 上运行，等 3 个整分边界后按三方面断言——

- **指标**：各定时任务的 tick 数与执行数（幂等任务只执行一次）、没有失败
  执行、错误类计数器为 0、进程与依赖探活为 1；
- **日志**：运行期间没有 WARN / ERROR，cron 条目数与 worker 数与任务清单一致，
  路由依据 / 幂等复用 / 禁用清单三处调试埋点确实出现；
- **表行**：全部终态且成功、各资源行数、哈希桶、转发行由 leader 落表的幂等键。

迁移的检查也在其中（不存在的库上 dry-run 报错且不建库、错误凭据不被吞掉、
新库应用全部迁移、重复执行无动作）。`tasks/example/` 不参与 go test：测试
任务的源码全部带 `integration` 构建标签，由 `make verify` 运行验证；验证器的
纯逻辑在 `internal/verify`（不带标签，单测随 `make test`）。参数见
`go run -tags=integration ./cmd/verify -h`，例如 `make verify VERIFY_FLAGS='--ticks 5'`。

## 特性测试任务

`tasks/example/` 下是按框架自身特性设计的测试任务：每项调度特性一个、一目录
一任务、相互独立，不涉及具体业务，只输出日志。资源名统一带 `example_` 前缀。

| 资源名 | 目录 | 覆盖特性 | 观测 |
|---|---|---|---|
| `example_cron_batch` | `tasks/example/cronbatch` | Durable 定时批次：Factory 落表发布、并发消费（D13） | 每分钟 5 行落表并执行，终态 succeeded |
| `example_cron_stateless` | `tasks/example/cronstateless` | 非 Durable 定时直发，固定 Payload，taskID=0（D2） | 每 30 秒执行一次，表中无此资源 |
| `example_disabled` | `tasks/example/disabled` | 任务开关 Enabled=false：注册但不调度（D19） | 不出现在 cron / worker 日志中，永不执行 |
| `example_idempotency` | `tasks/example/idempotency` | 幂等键去重：重复 tick 不重复落表与执行（D11） | 行数恒为 3，只在首个 tick 执行 |
| `example_routing` | `tasks/example/routing` | 分节点路由：hash_bucket 作为散列键随行携带（D16/D17） | 落在认领节点；路由日志的 `hash_key` 可见桶号 |
| `example_forward` | `tasks/example/forward` | 持久化转发：AttributePersistent → leader 落表重发（D18） | 行由 persistents 写入，幂等键为 `task_{id}` |

测试任务只在带标签的构建里编译并注册（默认构建不含），依赖与「运行」一节
相同（PostgreSQL、Redis、dm）：

```sh
make build               # datamigrate、mock-dm 与默认构建的 stateflux（不含测试任务）
make build-integration   # 以 -tags=integration 重建 bin/stateflux，追加特性测试任务
bin/mock-dm --config stateflux.conf --nodes 1   # 本地没有 dm 时
bin/datamigrate --config stateflux.conf         # 首次运行前迁移数据库
bin/stateflux --config stateflux.conf           # 启动日志可见各测试任务的 cron 注册与 worker 启动
```

`make verify` 会自动运行这些任务并断言各特性生效（见「测试」）；手动运行时
的观测方法写在各任务包的注释里。Durable 任务的表行会随运行持续写入
`task_persistents`（无清理机制），长期运行请自行清理。带 factory 的任务在包内
固定雪花节点号：定时事件只有 LEADER 处理，同一时刻只有一个节点跑 factory，
各任务包之间节点号互不相同即可。
