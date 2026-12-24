# stateflux

基于定时触发的任务调度框架，由 pam 的 `backend/internal/schedule-stable` 搬运而来
（Go 包名沿用 `schedule`，import 路径 `github.com/improvtrace/stateflux`）。
设计与决策记录见 [docs/DESIGN.md](docs/DESIGN.md)。

cron 到点 → listener 分发事件 → CronScheduler 取 factory 批次 → publisher 落表
发布 → dispatch 按集群节点表路由（queue:<resource>/<node>）→ queue 执行 →
对账收敛与重派。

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
│   └── mock-dm/                 # dm 服务的本地桩（cobra）：按节点数自动生成集群节点表
├── config/                      # 配置：config.go + config.conf.example（ini）
├── dispatch/                    # 发布器：节点匹配 + 分节点路由 + 持久化转发
├── docs/                        # 设计与决策记录（DESIGN.md）、数据流图（data_flow.svg）与业务任务表示例 schema
├── internal/testutil/           # 测试替身：miniredis / SQLite 内存库（queue 与 states 的单元测试）
├── migrations/                  # 数据库迁移的全部逻辑
│   ├── *.sql, atlas.sum         #   版本化迁移（由 ent schema 经 Atlas 生成，不手写）
│   ├── migrate.go               #   加载（Dir）、查询待应用项（Pending）、执行（Migrate，目标库不存在时先建库）
│   ├── format/                  #   迁移 SQL 的美化格式器
│   └── gen/main.go              #   由 ent schema 生成增量迁移的工具
├── queue/                       # machinery fork：异步执行框架（Redis only）
├── scripts/                     # 运维脚本（maintain.sh：集成测试依赖的 Docker 部署）
├── states/                      # 调度事实源 task_persistents 的数据访问
│   ├── task_persistent.go       #   领域类型、repo 接口与 ent 实现
│   ├── client.go                #   连接构造（Open 含启动期就绪检查 / NewClient）
│   ├── ledger.go                #   发布侧的加速索引
│   ├── reconcile.go             #   对账：在途超时收敛 + pending 重派
│   └── ent/                     #   ent schema（表结构的唯一来源）与生成码
├── telemetry/                   # 遥测：指标契约 + 埋点仪器 + otel SDK 装配（名称/类型/标签/语义/查询与告警，见 telemetry/README.md）
└── tasks/                       # 任务定义核心包（TaskSpec/Registry/Factory）；业务任务按目录新增
    ├── example/                 #   测试任务实例：一目录一实例，实例相互独立（integration 标签，见 tasks/example/README.md）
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
地址与服务密钥），按 `--nodes` 自动生成集群节点表（`node-1` … `node-N`，首节点
LEADER、其余 FOLLOWER，全部在线）。`stateflux` 启动时经 `ListClusterNodesStatus`
获取本节点 ID（响应的 `node_id`，不再由配置指定）：单实例直接用默认的 `node-1`；
本地模拟多节点时，为每个实例各起一个 `mock-dm`（不同 socket，`--node-id node-K`
指定该实例的身份），各实例的 `[cluster] address` 指向自己的桩。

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
make integration  # 集成测试：migrations 建库迁移 + tasks/example 任务实例
```

实例清单与说明见 [tasks/example/README.md](tasks/example/README.md)。
