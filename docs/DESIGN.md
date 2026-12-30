# stateflux 设计

> 本服务由 pam 的 `backend/internal/schedule-stable` 搬运而来（Go 包名沿用
> `schedule`）。原散落在 pam 内的任务表 repo、ent schema 与建表迁移已全部
> 收拢到 `states/` 与 `migrations/`，见 §2。
>
> 状态：实装记录。本版反映「dispatch 前落表 + 立即发布」模型（见 §4 D13–D15），
> 早期 v0 草案的水位补货/StateScheduler 设计已移除；被替换的 task_processings
> 全量字段表定义固化为业务表示例，见 [task_biz_example.md](task_biz_example.md)。

## 1. 总体结构与数据流

```
            ┌────────────────────────────────────────────────────────┐
            │                     entry.go（组装）                    │
            └────────────────────────────────────────────────────────┘
  cron tick ──CronEvent──▶ listener ──▶ CronScheduler（仅 LEADER，D11）
                                     │  Durable：factory.Generate 产出批次
                                     ▼
  Publisher.Dispatch ──落表（pending）──▶ PG: task_persistents ◀──reconcile──┐
       │ ClaimPending（→dispatching，exec_version 递增随签名下发）           │
       ▼ 组装 Signature（空 RoutingKey + Attribute headers）发布            │
       ▼ dispatch 匹配节点表生成路由 queue:<resource>/<node>（两阶段确认）  │
  queue（Redis，无持久化）──▶ Worker(资源×节点，全节点) ──完成事件（Stream）│
                                     │                                      ▼
                                     │                     控制面（仅 LEADER，D23/D25）
                                     │                     ├─ 落终态 + 清账本
                                     └───────────────────▶ └─ 超时对账（终态/回 pending）
                                                            ＋ DispatchPending 重派 ◀┘
  （控制面启动先跑一轮：消化前任调度面崩溃/停止时遗留的在途行，再启动循环）
```

核心不变式：**PG 的 task_persistents 是唯一事实源**。持久化任务在 dispatch
之前先落表（pending），之后按 phase 维护各阶段状态；Redis 队列无持久化，
崩溃后内容可全丢，恢复由 phase + updated_at 对账完成，非终态行由发布通道
重派。队列按 资源×节点 划分（queue:<resource>/<node>）：发布前 dispatch 以
Attribute headers 匹配集群节点表选出目标节点，任务由目标节点的 worker 消费。
发布是两阶段（认领→dispatching，发布成功→dispatched），由此产生
**至少一次投递**语义——发布成功但未确认即崩溃的行会被重派，消费端必须按
IdempotencyKey 幂等。

**数据作用域随角色（D23）**：对 task_persistents（集群作用域）的读写只发生
在控制面（对账、恢复重派、完成事件落表、发布通道）——控制面仅 LEADER 运行
（D25）；worker 执行完不再写库，终态经完成事件回到控制面（D24）。部署上各
节点以同一 DSN 经代理连库（主/备指向中心库、从节点指向本地库），框架不感知
代理，也不依赖它——即使某个节点连到了错误的库，也不会因此写坏集群事实源。

持久化转发（其他节点只经 Dispatcher 提交持久化任务，DB 写入收敛在 leader）：

```
producer Dispatcher ──AttributePersistent──▶ 包装为 persistent_forward
  ──AttributeRoles=LEADER──▶ queue:persistents/<leader>
  leader worker（tasks/persistents）：落表（pending）→ 认领 → 解码内层
  Signature 重新发布 → 确认 dispatched（确认失败由对账收敛）
```

## 2. 目录 Layout

```
stateflux/                        # 根包 package schedule（import 路径 github.com/improvtrace/stateflux）
├── completion/                   # [已实装] 完成事件通道（package completion）：worker 终态 → Stream → 控制面落表（D24）
├── queue/                        # [已就位] machinery fork：异步执行框架（broker/backend/lock/worker，完成监听器 SetCompletionListener）
├── tasks/                        # [已实装] 任务定义核心包（package tasks）
│   ├── task.go                   #   TaskSpec/Registry/NewRow/Validate（handler 签名约定）
│   ├── payload.go                #   Encode/Decode（单 string Arg 承载 JSON）
│   ├── factory.go                #   Factory 接口：产出 []DispatchableTask{Task, Sig}
│   ├── sayhello/sayhello.go      #   内置演示任务：@every 30s 问候语（非 Durable 直发，一目录一任务的在库样板）
│   └── persistents/              #   持久化转发的消费侧（不生产任务）
│       └── persistents.go        #   persistent_forward：落表 → 认领 → 重发 → 确认
├── states/                       # [已实装] 调度事实源的数据访问（package states）
│   ├── task_persistent.go        #   task_persistents 的领域类型 + repo 接口 + ent 实现
│   ├── client.go                 #   Open（按 DSN，含启动期就绪检查）/ NewClient（基于 *sql.DB）
│   ├── ledger.go                 #   Signature↔taskID 记账 + SignatureUUID 协议
│   ├── reconcile.go              #   对账循环：在途超时收敛 + DispatchPending 重派
│   └── ent/                      #   ent 生成码；ent/schema 是表结构的唯一来源
├── migrations/                   # [已实装] 数据库迁移的全部逻辑（package migrations）
│   ├── <时间戳>_<名称>.sql        #   Atlas 版本化迁移 + atlas.sum（由 ent schema 生成，不手写）
│   ├── migrations.go             #   go:embed 迁移目录
│   ├── migrate.go                #   Dir（加载）/ Pending（待应用项）/ Migrate（执行，目标库不存在时先建库）+ 账本读写
│   ├── format/                   #   迁移 SQL 的美化格式器（只调空白）
│   └── gen/main.go               #   由 ent schema 生成增量迁移（go run migrations/gen/main.go）
├── cmd/
│   ├── stateflux/                # [已实装] 服务入口（cobra）：装配配置、校验数据库就位、运行调度器
│   ├── datamigrate/              # [已实装] 数据库迁移的独立工具（cobra）：应用 migrations/
│   ├── verify/                   # [已实装] 运行态验证器（integration 标签，make verify）：跑特性测试任务并断言（D22）
│   └── mock-dm/                  # [已实装] dm 服务的本地桩（cobra）：按节点数自动生成集群节点表
├── config/                       # [已实装] 配置：config.go + config.conf.example（ini）+ 三节点集群示例（config.conf.leader / candidate / follower）
├── api/dm/                       # dm 服务集群节点查询接口的精简 proto 与生成码（dispatch 节点表来源）
├── cluster/                      # [已实装] 集群节点发现的 gRPC 实现：dm 服务客户端（unix socket 懒连接 + 服务密钥拦截器）
├── dispatch/                     # [已实装] 发布器：节点匹配 + 分节点路由
│   ├── dispatcher.go             #   Dispatch：空 RoutingKey 经节点表匹配生成 queue:<resource>/<node>；返回 AsyncResult
│   ├── persistent.go             #   持久化转发协议：AttributePersistent → persistent_forward（仅 leader）
│   ├── nodes.go                  #   节点表 TTL 缓存；QueueName/Attribute headers 约定
│   └── discoverer.go             #   ExtClusterDiscoverer 接口（集群节点发现的抽象）+ LocalNodeID
├── wire.go                       # [已实装] InitializeRuntime 注入器（wireinject）
├── wire_gen.go                   # wire 生成物
├── scheduler.go                  # [已实装] 事件总线 Listener + CronScheduler + 发布通道 Publisher（两阶段）
├── control.go                    # [已实装] 控制面 ControlPlane + 角色驱动 RoleWatcher（D23/D25）
├── completions.go                # [已实装] 完成事件的落库处理（终态按版本条件写入）
├── entry.go                      # [已实装] Config + Run（生命周期编排）+ wire 装配集（ProviderSet/Runtime/NewSpecs）
├── tasks/example/                # 框架特性测试任务（integration 标签，默认构建不含）：cronbatch / cronstateless / disabled / idempotency / routing / forward，一目录一任务
├── docs/
│   ├── DESIGN.md                 # 本文档：设计与决策记录
│   └── task_biz_example.md       # 业务任务表示例（task_biz_examples）schema 定义
└── README.md
```

与旧 schedule 的概念对应：`pkg/taskqueue/dispatcher→dispatch`、
`factory→tasks/factory`、`manager→scheduler+listener`、`pkg/state→states`；
`pkg/machinery → queue`（升级为 go-redis v9 版本）。callback 概念暂不实现
（见 §4 D5）。

## 3. 组件说明（均已实装）

### 3.1 tasks/ — 业务任务定义

实装于 `tasks/`（核心包）；业务任务由接入方在 `tasks/` 下按目录新增
（一目录一任务：Resource 常量、Payload、Spec()、Handler、Factory，并按需
提供 ProviderSet）。各项调度特性的可运行测试任务见 `tasks/example/`
（integration 标签，D6）；接入业务任务的最小在库样板是 `tasks/sayhello`。
`TaskSpec` 关键字段：`Enabled`（是否随服务启用，零值即禁用：不注册 cron、
不启动 worker、恢复通道冻结其 pending 行，见 D19）、`Retries`（执行内重试，映射
`Signature.RetryCount`，由
queue 框架承担）、`MaxAttempts`（重试预算落表值）、`Durable`（是否落
task_persistents）、`Payload`（非 Durable 定时任务的固定参数）、`Cron`
（定时触发，robfig/cron v3 表达式，五段或 @every 等描述符）、
`FactoryBatch`/`Factory`（Durable 定时任务到点生成批次）。消费并发由
`Concurrency` 声明（缺省 10）；队列不再静态命名，按 资源×节点 路由。

**handler 签名约定**：`func(payload string, taskID int64) error`——payload 是
发布约定的 JSON 字符串，taskID 由框架经第二个 Arg 传入（Durable 非零、直发
为 0），entry 无需反射即可包装终态回写。Validate 强制此签名。
cron 到点的处理由 `Durable` 决定：Durable → factory 生成批次，落表后
立即发布；非 Durable → dispatcher 直发（丢了下轮周期自然覆盖）。

**DispatchableTask**（factory.go）：`Factory.Generate` 的产物，二选一——
`Task` 非空为持久化任务（调用方先落表再从表行组装 Signature 发布）；`Task`
为空则 `Sig` 直接发布（无状态直发）。

### 3.2 states/ — 事实源与账本

repo 接口、领域类型与 ent 实现都在
`states/task_persistent.go`（`TaskPersistent`、`TaskPhase` 含两阶段
`TaskPhaseDispatching`、`TaskOutcome`、`TaskPersistentRepo`：
Create/Get/ClaimPending/Claim/MarkDispatched/MarkTerminal/Requeue/Inflight；ent 实现
为 PG，FOR UPDATE SKIP LOCKED 认领）。表结构
的唯一来源是 `states/ent/schema`，迁移文件由它经 Atlas 生成到 `migrations/`
（不手写），由 `cmd/datamigrate`（`migrations.Migrate`）执行（目标库不存在时
先以同一账号经维护库 postgres 建库），在 `atlas_schema_revisions` 记账；服务
启动时经 `states.Open` 校验表已就位。

```go
// Phase 状态机（定义于 states，两阶段发布）：
//
//	pending ──claim──▶ dispatching ──publish ok──▶ dispatched ──finish──▶ terminal
//	   ▲                   │                             │
//	   └──requeue（发布失败/对账重派）◀──────────────────┘
// 注意与 queue 内部 task state（Redis backend）区分：那是执行视图，随 Redis
// 重启丢失；task_persistents 是调度事实源。

// SignatureUUID：task_{id}。同一行重派复用同一 UUID，执行框架按 UUID 覆盖
// 写状态，重派不残留旧记录。

// Ledger 记录已发布 Signature.UUID → taskID 的映射（Redis hash）。
// 仅是加速索引：Redis 无持久化，重启即丢，事实源是表里的 Phase+UpdatedAt，
// 对账不依赖 Ledger 存活。

// Reconciler 周期对账（控制面组件，仅 LEADER 运行；启动即先跑一轮接管恢复）：
//   在途行（dispatching 或 dispatched 超时）→ 查 queue backend 的任务终态
//     ├─ 已有终态（成功/失败）→ 按行上 exec_version 条件落表
//     └─ 无记录（Redis 丢/未执行）→ 回 pending（恢复通道重派，同样按版本）
//   随后 DispatchPending(nil)：全部 pending 行重新 dispatch 到队列
//
// exec_version：每次认领（ClaimPending/Claim）原子递增并随签名下发
// （AttributeExecVersion），完成事件回带——终态与重派都按 (id, version)
// 条件更新，迟到的旧执行（超时重派后的僵尸执行）写不动当前行（D26）
```

### 3.3 scheduler.go — 发布通道 Publisher（两阶段）

```go
// Publisher 是统一的发布出口，两类调用方：
//   CronScheduler：定时到点，Dispatch(batch)——持久化任务先 Create 落表
//     （幂等键冲突返回已有行，重复 tick 不重复发布），再 DispatchPending；
//     无状态任务直接经 dispatcher 发布。
//   Reconciler：DispatchPending(nil)——启动/对账恢复，把 pending 行
//     （崩溃残留与 requeue 行）重新 dispatch 到队列。
type Publisher struct{ repo, disp, reg, ledger, node }

// DispatchPending：ClaimPending（FOR UPDATE SKIP LOCKED，resources 空 =
// 全部启用资源，禁用任务的行冻结在 pending）→ 逐行组装 Signature（RoutingKey
// 留空，headers 由表行的目标
// 节点属性生成，见 §3.4 的 Attribute 表；label 非法则组装失败、不发布）→
// dispatch.Dispatch（匹配节点表生成 queue:<resource>/<node>）→ 成功 ledger
// 记账，批量 MarkDispatched；失败 Requeue 回 pending。
```

### 3.4 dispatch/ — 发布器（节点匹配 + 分节点路由）

```go
// Dispatcher 是队列投递出口，不组装 Signature、不感知表行与状态流转。
// 另一类调用方：CronScheduler 的非 Durable 任务自组 Signature 直发，不过表。
type Dispatcher struct {
	server *queue.Server
	nodes  *nodeTable // 经 ExtClusterDiscoverer 拉取（实现见 cluster 包），固定 TTL 缓存
}

func New(server *queue.Server, d ExtClusterDiscoverer) *Dispatcher

// Dispatch：RoutingKey 为空时先 attachRoutingKey，已指定的直接投递；
// 返回本次投递的 AsyncResult（经 GetState 查询状态）。
func (d *Dispatcher) Dispatch(ctx context.Context, sig *queue.Signature) (*queue.AsyncResult, error)

// 持久化转发：headers 带 AttributePersistent 时不直投——去掉标记后把
// Signature JSON 编码进 persistent_forward 转发任务的 args 唯一 string Arg
//（{"signature": ...}），s2 资源为 persistents、携带 AttributeRoles=LEADER，
// 经同一路由只发布给 leader（dispatch/persistent.go）。

// attachRoutingKey 路由计算：Attribute headers 与节点表匹配出目标节点，
// 写入 queue:<resource>/<node>（resource 缺省取 Signature.Name）。
// 候选过滤：仅在线节点参与；AttributeVpcs 非空时节点 Vpcs 须与其有交集
//（节点未声明 Vpcs 不匹配）；AttributeRoles 非空时节点 Role 须在集合内；
// AttributeLabels 非空时每个键节点都须声明，且取值与约束有交集（节点未
// 声明标签不匹配）。
// 选点（pickNode，候选按 ID 排序后）：AttributeClaimedNode → AttributeTargetNode
// → 哈希取模（哈希键 AttributeHashBucket，未设置取 Signature UUID）；偏好的
// 节点不在候选内时顺延到下一级。无候选即拒绝发布（持久化行由调用方
// Requeue，恢复通道重派）。

// Attribute headers 键（路由依据，由 publisher 从表行写入）：
//   AttributeResource    ← 任务资源名（= row.Resource / spec.Resource）
//   AttributeVpcs        ← row.Vpc：可执行 vpc 环境，多值英文分号间隔
//   AttributeRoles       ← 限定执行的节点角色，多值英文分号间隔
//   AttributeLabels      ← row.Label 经 dispatch.ParseLabels 解析：map[string][]string
//   AttributeClaimedNode ← row.ClaimedNode：认领时写入的节点，选点最高优先
//   AttributeTargetNode  ← row.Node：用户指定的节点 ID，选点次优先
//   AttributeHashBucket  ← row.HashBucket（0 = 不限，不写）：选点散列键
//   AttributePersistent  ← 持久化标记：存在即由 Dispatch 转发给 leader 落表
```

### 3.5 scheduler.go — 事件总线（Listener）

```go
// Event 目前仅有 CronEvent（cron tick）。
type Event interface{ event() }
type CronEvent struct{ Type string }

// Listener 单事件循环：事件串行分发给全部已注册 Handler，慢 handler 阻塞
// 整个循环——调度逻辑必须非阻塞（发布走带超时的 ctx）。
// Emit 非阻塞投递，缓冲满即丢（定时事件丢了由下个周期补偿）。
```

### 3.6 scheduler.go — CronScheduler（cron 表达式）

内部 cron 对 `reg.Timed()` 中每个 spec 建 Entry（`TaskSpec.Cron` 原样传给
robfig/cron，五段表达式或 @every 等描述符），tick 时发 CronEvent 给 listener
——多节点下每个节点都会 tick、都会发事件。HandleEvent 先查本节点在集群节点表
中的角色（`Dispatcher.LocalRole`，按节点表缓存 TTL 感知变化）：只有 LEADER
处理事件，CANDIDATE / FOLLOWER 忽略（D11）；角色查不到（本节点不在表内、节点表
刷新失败）丢弃本次 tick 并告警。LEADER 上按 Durable 分流：Durable → factory
生成批次，publisher 落表后立即发布；非 Durable → 自组 Signature（无表行，
headers 携带 AttributeResource，RoutingKey 留空）经 dispatcher 直发。

### 3.7 entry.go — 组装与生命周期

实装为 `Config`（RedisAddrs/Repo/ClusterDiscoverer/ReconcileInterval）+
`Run(ctx, cfg)`；本节点 ID 不在配置里，启动时经集群节点发现
（`Config.ClusterDiscoverer`，实现为 cluster 包的 dm 服务客户端）的
`ListClusterNodesStatus` 响应（`node_id`）获取。wire 装配集（`ProviderSet`/
`Runtime`/`NewSpecs` 与各 provider）与 `Run` 同在 `entry.go`。与伪代码的差异：
handler 包装只有执行日志与指标——**不再回写终态**（D8），worker 完成钩子把
完成事件发往控制面（completion 包，D24）。worker 启动用 `LaunchAsync(errCh)`
并排空错误通道。启动顺序：绑定校验 → 经 dm 确认本节点 ID → 装配 → 注册
完成监听器与 handler → **首次角色判定**（RoleWatcher.Poll：LEADER 即在启动
路径上启动控制面——首轮对账先于 worker，消化前任调度面崩溃/停止时遗留的
在途行；其余角色 standby 只跑执行面）→ worker → listener/cron/角色轮询。
退出：ctx 取消 → 各循环退出（角色轮询退出时停止控制面）→ server.Shutdown
停 worker。

### 3.8 tasks/persistents — 持久化转发消费侧

其他节点不必落表：按发布约定组装 Signature（Name=资源名、Args=[payload
JSON, taskID]、headers 携带 Attribute 路由属性）并标记 AttributePersistent
后经自己的 Dispatcher 发布。Dispatcher 将其包装为 `persistent_forward`
（资源 persistents、仅 leader），leader 侧本包：

1. 解码转发参数里的内层 Signature（JSON，UseNumber 保持整数精确），还原
   AttributeLabels 的 JSON 类型（map[string]any → map[string][]string）；
2. 映射为 task_persistents 行并落表（Id=第二 Arg taskID，缺省回退 UUID 协议
   task_{id}；幂等键=Signature UUID；Vpc/Node/HashBucket/Label 从 headers
   还原，供对账重派保持路由约束）；
3. `Claim(id)` 认领该行（pending→dispatching，只动指定行）；行已不在 pending
   即视为重复投递，不再重发；
4. 对齐执行侧协议（UUID=task_{id}、第二 Arg=id）后重新发布内层 Signature；
5. MarkDispatched 确认。重发失败 Requeue 并返回错误（队列重试/对账兜底），
   确认失败只记日志（发布已成功，不重发，由对账按执行终态收敛）。

本包不生产任务（无 Cron/Factory）；`TaskSpec.SignatureName` 使资源名
（persistents，路由）与 handler 注册名（persistent_forward）分离。

## 4. 决策记录

- **D1 发布语义：两阶段，发布成功才置 dispatched**。认领（pending→dispatching）与
  发布确认（MarkDispatched）分离；发布失败 Requeue，两阶段任一步卡住由对账回收。
  代价是至少一次投递，消费端按 IdempotencyKey 幂等。
- **D2 定时任务是否过表由任务配置决定**：`TaskSpec.Durable`——Durable 任务
  cron 到点经 factory 生成批次，落表后由 Publisher 立即发布；非 Durable
  直发 Redis（丢了下轮覆盖）。
- **D3 重试归属：执行内重试由 queue 框架承担**（`Signature.RetryCount =
  TaskSpec.Retries`）；task_persistents 不累计发布轮数（无 attempts 列），
  重派次数上限交由执行侧重试预算约束，重派仅在 Redis 状态丢失（崩溃）后发生。
- **D4 字段裁剪：框架表只保留调度所需**（task_persistents：阶段/终态/预算/
  幂等键/目标节点属性）。priority、attempts、callback、parent_task_id、
  biz_* 等水位补货与业务扩展字段随 StateScheduler 移除，全量字段表定义保留
  为业务表示例（docs/task_biz_example.md）。
- **D5 子消息（signature 派生链）可靠性暂不保证**：编排用 queue 原生
  OnSuccess/OnError/ChordCallback，接受其丢失窗口（失败有 error 日志可观测）；
  表内派生机制（callback 列 + 终态同事务派生）后置，需要时再实装。
- **D6 框架特性测试任务：tasks/example/ 带 integration 构建标签，默认构建
  不含**（修订两次：资产巡检 fan-out 曾以框架内置业务任务的形式实装；后
  改为「测试任务实例 + 共享 harness 的场景测试」；现后者已移除，harness 与
  go test 场景不再保留）。现为按框架特性设计的测试任务，每项特性一个、
  相互独立、不涉及具体业务：cronbatch（Durable 定时批次，D13）、
  cronstateless（非 Durable 直发，D2）、disabled（任务开关，D19）、
  idempotency（幂等键去重，D11）、routing（散列键随行路由，D16/D17）、forward
  （持久化转发，D18）。资源名统一带 example_ 前缀，只写日志、不落业务表。
  源码全部带 `integration` 标签，仅在 `go build -tags=integration`（或
  `make build-integration`）时由根包 `exampleTasks()` 追加进 NewSpecs
  （默认构建该函数返回空，`go list ./...` 不含这些包）；测试任务无注入
  依赖、不带 ProviderSet，是 D12 装配惯例的显式例外。它们是 D22 运行态
  验证的驱动负载，自身不带 go test。框架不内置真实业务任务，在库样板只
  保留 sayhello（D19）。
- **D7 队列划分：资源×节点静态约定**（原 QueueSpec/队列名注册已随
  StateScheduler 移除）。队列名统一由 `dispatch.QueueName(resource, node)`
  生成，发布与消费两侧共用，无独立注册点；消费并发随
  `TaskSpec.Concurrency` 声明（缺省 10）。
- **D8 完成收敛：完成事件快路径 + 对账兜底（修订：原为「成功内联回写」，
  worker 直接写 task_persistents；随 D23 数据作用域划分移除）**。handler
  包装只有执行日志与指标，不写库；taskID 仍经第二个 Arg 传入
  （`func(payload string, taskID int64) error`），完成监听器据此组装事件。
  终态的两条收敛路径：queue 终态写入 backend 后的完成监听器把事件发往
  Stream（D24），控制面落表（快路径，秒级）；失败执行（可能仍在重试）不发
  事件，重试耗尽的 FAILURE 由对账按 backend 状态收敛（兜底，延迟≈对账
  间隔）。事件与终态写入的顺序约定：监听器在 SetStateSuccess/Failure 之后
  触发，事件与 backend 状态一致；重试不触发。
- **D9 定时触发仅保留 cron（CronScheduler）**。固定周期（v0 的 Period 字段
  与 PeriodScheduler 设想）已移除，亚分钟节奏用 robfig/cron 的 @every
  描述符在 `TaskSpec.Cron` 内表达。
- **D10 任务自包含：新增任务只动 tasks/ 树**。消费并发随 TaskSpec 声明，
  路由由 Resource 经节点表推导，任务零框架注册。
- **D11 定时任务多节点防重：仅 LEADER 节点处理定时事件**（修订：原为 tick 前
  抢短 TTL Redis 锁 SETNX，以去掉对 dm leader 的依赖；现按设计回归角色判定，
  锁与 `cron_lock_*` 指标移除）。每个节点照常 tick 并发事件，HandleEvent 以
  集群节点表中本节点的角色为准：LEADER 处理，CANDIDATE / FOLLOWER 忽略
  （`cron_events_ignored_total{reason=not_leader}`）；角色查不到时丢弃本次
  tick 并告警（`cron_event_errors_total{stage=role}`）。角色变化在一个节点表
  缓存 TTL（10s）内生效，无需重启；切主瞬间新旧主可能各触发一拍，Durable 由
  幂等键兜底，非 Durable 直发可能重复执行一次。节点表里没有 LEADER 时全集群
  不触发（可按 `cron_events_ignored_total` 告警）。
- **D12 wire 作为 stateflux 整体的装配机制**（修订 D10 的清单机制）。
  每个任务包自带 `ProviderSet`（依赖经构造器注入，消费者侧小接口由接入方
  提供实现）；注册点收敛在根包 `entry.go` 的 `NewSpecs`（wire 无多绑定，
  清单是显式枚举）。组件构建全部经 wire：`InitializeRuntime(cfg)` 装配出
  `Runtime`，`Run` 只做生命周期编排。新增任务 = 在 tasks/ 下新建目录（含
  ProviderSet）+ entry.go 的 NewSpecs 加一行。
- **D13 持久化模型：dispatch 前落表 + 立即发布，移除 StateScheduler 与水位
  补货**（修订 v0 的「表是发布前的任务缓存、水位事件驱动认领」设计）。定时
  到点的批次落表后随即发布，表不再积压待认领任务；水位触发/CountPending/
  补货逻辑整体移除，队列规格收敛为消费并发声明。收益：状态迁移路径唯一
  （落表→发布→确认），无「表积压但队列空闲」的错配。
- **D14 恢复语义：启动 + 对账统一的重派通道（修订：对账属控制面，仅
  LEADER 运行，见 D25）**。Publisher.DispatchPending（types 空 = 全部类型）
  是 pending 行的唯一出口；控制面启动先同步跑一轮对账（接管恢复，先于
  worker），把前任调度面崩溃/停止时遗留的任务（pending/dispatching/
  dispatched）重新 dispatch 到任务队列；周期对账以同一机制消化运行期故障
  （Redis 丢失、发布卡住）。非终态行一律重派，无死信判定（D3）。
- **D15 恢复期任务全部由本表自持**：task_persistents 行与 Signature 的关联
  协议是 `SignatureUUID = task_{id}`，重派复用同一 UUID（执行框架按 UUID
  覆盖写状态），恢复不依赖 Redis 中的任何记录（Ledger 仅为加速索引）。
- **D16 分节点路由：queue:<resource>/<node>**。TaskPersistent.Type 更名
  Resource（即路由键）；Signature 不再携带静态 RoutingKey，发布前由
  dispatch 以 AttributeResource/AttributeVpcs/AttributeRoles 匹配节点表
  （在线 + Vpcs 交集 + Role 包含）选定目标节点生成路由，多节点部署下每
  节点只消费自己的队列（对齐旧 schedule 的 {nodeId}/{partition} 模型，
  去掉副本队列与水位注册），单节点退化为 queue:<resource>/<self>。节点表
  由 dispatch 内置拉取（dm 服务，TTL 缓存），Node.Vpcs 待 dm 节点属性扩展
  后填充；带 vpc 约束的任务在节点表补充属性前不匹配节点（拒绝发布）。
- **D17 选点：约束过滤 + 三级偏好**（扩展 D16 的「哈希取模选定」）。候选 =
  在线且满足 AttributeVpcs（Vpcs 交集）、AttributeRoles（Role 包含）、
  AttributeLabels（标签按键交集：每个键节点都须声明，且取值与约束有交集）
  的节点，按 ID 排序；pickNode 依次取 AttributeClaimedNode（claimed_node）、
  AttributeTargetNode（node，用户指定）、哈希取模（哈希键
  AttributeHashBucket 即 hash_bucket，0 = 不限时取 Signature UUID），偏好的
  节点不在候选内时顺延到下一级，不拒绝发布。表行的 label 书写为
  `key=value;…`（同键可重复），构造 Signature 时经 dispatch.ParseLabels
  解析为 AttributeLabels，解析失败不发布。两点现状：claimed_node 目前由
  ClaimPending 在认领时写入认领它的发布节点，尚未回写 dispatch 选定的
  执行节点；Node.Labels 与 Node.Vpcs 同样待 dm 节点属性扩展后填充，填充前
  带标签约束的任务不匹配节点（拒绝发布）。推论：claimed 是最优先偏好，经
  认领发布的行（cron 生成的全部行）总是落在认领节点，哈希桶随行携带但
  不决定目标；哈希选点只对既无 claimed 也无 target 偏好的签名生效（如
  非 Durable 直发）。
- **D18 持久化转发：AttributePersistent → persistent_forward（仅 leader）**。
  其他节点只经 Dispatcher 提交持久化签名：带标记的 Signature 不直接投递，
  而是去掉标记后编码进 persistent_forward 的 `{"signature": ...}` 参数，以
  AttributeRoles=LEADER 只发布给 leader；leader 侧的 tasks/persistents 先
  按发布约定落表（幂等键=Signature UUID，ID 取第二 Arg/UUID 协议，路由属性
  从 headers 还原），再认领并解码重发内层签名，最后确认 dispatched。DB 写入
  因此收敛在 leader，生产方无需接触 task_persistents，也无需第二套雪花节点
  （ID 由生产方分配）。转发任务本身非 Durable（避免自指），瞬时故障由队列
  重试与对账恢复通道兜底；请求方可经 Dispatch 返回的 AsyncResult 查询转发
  状态。`TaskSpec.SignatureName` 为此把资源名（路由）与 handler 注册名分离
  （persistents vs persistent_forward）。

- **D19 任务开关：TaskSpec.Enabled 显式声明，零值即禁用**。false = 本进程不
  调度该任务：Registry.Timed 不注册 cron 条目，worker 不为其启动消费者，
  恢复通道 DispatchPending(nil) 把空 resources 收敛为启用资源集合——禁用
  任务的 pending 行冻结在表里，重新启用后由恢复通道自然带走（生产方经转发
  提交禁用资源的行只多一次 leader 重发，同样冻结）。bool 无三态，缺省启用
  无法表达，宁可让任务作者显式写 Enabled: true，遗漏即任务不执行（启动日志
  的 resources/timed_resources 计数会暴露），不做静默缺省。同时在
  NewSpecs 注册内置演示任务 sayhello（@every 30s 问候语，非 Durable 直发，
  一目录一任务的在库样板）——修订 D6 的绝对化表述：框架不内置真实业务任务，
  保留一个最小演示任务。

- **D20 指标采集：otel API 埋点 + Prometheus 端点**。契约与装配同属
  `telemetry` 包：catalog 为唯一清单，`telemetry.Instruments` 以 otel API
  构建 64 个仪器（惰性绑定全局 MeterProvider，未装配 SDK 时 no-op 零开销）；
  `telemetry.Setup` 是唯一 SDK 装配点（Prometheus reader + `GET /metrics`，
  `[telemetry] metrics_listen` 配置，置空关闭端点）。otel 仪器名与契约名完全
  一致（下划线形式），导出按 `UnderscoreEscapingWithoutSuffixes` 原样输出
  ——无名称转换，同包契约回归测试钉住。计数器启动时预登记 0
  （Prometheus 只导出已观测 family，让「无 tick」类告警从启动即可评估）；
  直方图不预登记（0 观测会污染 _sum/_count），首次观测后出现。积压 gauge
  与依赖探活按固定周期采样（runtime.md §1.1）。
- **D21 集群节点发现抽象：dispatch.ExtClusterDiscoverer**。dm 服务客户端
  移至 `cluster` 包（`cluster.DM`，实现该接口），dispatch 只依赖接口——
  节点匹配与路由不感知发现服务的传输与鉴权（测试以内存假实现注入；本地
  运行经 cmd/mock-dm 桩走真实 unix socket + 服务密钥路径）。配置段 `[dm]` 更名
  `[cluster]`（`config.Load` 对旧段给出定向改名提示），flag 同步为
  `--cluster-address/--cluster-service-key`；本节点 ID 经接口查询
  （`dispatch.LocalNodeID(ctx, d)`），发现客户端由 cmd 构造与关闭，库不
  持有生命周期。
- **D22 集成层面的验证走运行态，而非 go test**。原 `make integration`
  （`go test -tags=integration ./migrations/`）已删除：需要真实依赖的验证
  统一由 `make verify` 承担。`cmd/verify`（带 integration 标签，以导入测试
  任务的定义）把 stateflux 构建到临时目录，在独立的一次性数据库与 Redis
  db 上运行，等 N 个整分边界后按三方面断言——指标（tick 数、执行数、无
  失败、错误类计数器、探活）、日志（停机前无 WARN/ERROR、cron 与 worker
  注册数、关键埋点）、task_persistents 表行（终态、行数、哈希桶、转发的
  幂等键）——并承接迁移的检查（不存在的库、错误凭据、新库迁移、幂等）。
  期望值从任务定义推导（批规模取 FactoryBatch）；各任务特有的语义（幂等只
  执行一次、禁用、不落表）在验证器的期望表里显式给出，作为独立于实现的
  对照。纯逻辑（/metrics 解析、期望求值、JSON 日志扫描）在不带标签的
  internal/verify，单测随 `make test`。取舍：运行态验证是分钟级、依赖本地
  PostgreSQL / Redis / dm 桩，但它验证的是真实进程的真实表现，且与
  `make build-integration` 后的手工运行是同一条路径；go test 只保留不需要
  外部依赖的单元测试。
- **D23 控制面/执行面与数据作用域：集群事实源只在控制面读写，控制面仅
  LEADER 运行**。节点按 dm 的运行时角色分工：**控制面**（对账、恢复重派、
  完成事件落表、发布通道）只在 LEADER 上活跃，是可整体启停的组件组
  （D25）；**执行面**（worker 消费各自队列、执行 handler、发完成事件）在
  所有节点常驻，不感知角色。由此 task_persistents 的任何读写都发生在控制面
  活跃的节点上。部署含义：各节点以**同一 DSN** 经代理连 PostgreSQL——
  LEADER/CANDIDATE 被代理指向中心库，FOLLOWER 指向本地库；框架不配置、
  不感知代理，但保证 FOLLOWER 进程不会写集群事实源（它没有写路径）。本地
  库仅部署方自用（框架不建表不读它；本地运行的业务任务若直接读本地库属于
  handler 层实现，见 §5.2 分层澄清）；启动就绪检查（states.Open）对全部
  角色生效，本地库需先行迁移。`postgres_up` 探活各节点探测自己 DSN 所指的
  库。全角色共用同一中心 Redis（队列/账本/完成事件/对账的 backend 状态）。
- **D24 完成事件流：queue 完成监听器 → Redis Stream → 控制面落表**。
  queue.Server 暴露 SetCompletionListener，在 SetStateSuccess/Failure 写入
  之后触发（重试不触发；监听器错误与 panic 只记日志，不影响任务结果）。装
  配方注册的监听器把终态编码为事件（task_id/resource/exec_version/outcome/
  error/node/finished_at）XADD 到 `schedule:completions`（MAXLEN ~ 裁剪，
  事件可由对账重建，不要求持久完整）；只对有表行的任务发（发布约定第二
  Arg 的 taskID>0，无状态直发不发）。控制面以消费组 `control`、消费者名 =
  本节点 ID 消费：处理成功才 XACK；失败留 pending，消费循环每轮先消化自己
  的 pending，启动/接管时 XAUTOCLAIM 接管失联成员（阈值大于单条处理预算）
  ——调度面成员切换后事件不丢、不卡在失联节点手里。通道语义至少一次：落表
  按版本幂等（D26）。选 Stream 而非 List 或按节点路由的 settle 任务：消费
  组天然支持控制面成员交接；按节点队列会把事件困在掉线中心节点的私有队列
  里。不用 queue 原生 OnSuccess/OnError：那些走 SendTask 绕过 dispatch 路由。
- **D25 控制面随运行时角色启停：RoleWatcher + CANDIDATE 热备**。角色由
  外部 cluster（dm）决定、经节点表缓存感知（变化至多一个缓存 TTL 生效，无
  需重启）。RoleWatcher 周期（5s）经 `Dispatcher.LocalRole` 取角色，只在
  「已知角色」变化时切换控制面：→LEADER 启动（先同步跑一轮接管恢复对账，
  再起对账循环与完成事件消费），→其他角色停止；角色查不到（dm 故障、本
  节点不在表内）保持现状并只告警一次——dm 抖动不应让调度面停摆（与 D11
  的逐 tick 丢弃互补：cron 门禁防重复触发，控制面启停收敛全部写职责）。
  CANDIDATE 热备：平时只跑执行面，被 dm 提升后自动接管；FOLLOWER 永不承担
  调度职责。`control_plane_active` gauge 集群求和恒为 1（0 = 全员非主，
  >1 = dm 表异常）。
- **D26 执行版本：终态与重派按 (id, exec_version) 条件更新**。完成事件
  异步化引入僵尸执行：行超时重派后，旧执行迟到的失败事件会把已被新一次
  执行接手的行标成失败。沿用旧调度的 ExecVersion 思路——每次认领
  （ClaimPending/Claim）原子递增行的 exec_version 并随签名下发
  （AttributeExecVersion header），完成事件回带；MarkTerminal/Requeue 的
  UPDATE 都带版本与阶段条件，只有持有当前版本的一方能动该行。迟到的旧
  版本事件被拒绝并计数（completion_events_stale_total{resource}，重派压力
  的信号，非故障）；对账以扫描到的行版本做 CAS，版本过期即让位（本轮视图
  过期，下一轮重扫）。无 exactly-once——重复事件（行已同终态）与并发收敛
  仍靠幂等（D1/D8）。

### 后续待做（无待决项）

调度框架已全部实装（见 §2 layout）。剩余：服务合并进 cmd/wire；业务侧
（其他进程）提交任务的跨进程入口（见 §5.3 G1）。

## 5. 旧 schedule 需求承载性评估（2026-11 调研）

调研范围：`backend/internal/schedule/` 全量（30 个 callback 域、约 80 个
method、10 个 factory、35 个队列分区、task/sched_jobs 两级表）与
`schedule2-rewrite-plan.md`。结论：**调度骨架可承载且优于旧实现；
三个真实缺口（其中 G3 与旧设计同为 TBD）、两项分层澄清**。

### 5.1 已覆盖（机制对等或更强）

| 旧需求 | stateflux 对应 | 备注 |
|---|---|---|
| 24 个代码内置周期任务（不落库） | TaskSpec.Cron（@every 描述符）+ Durable=false 直发 | 逐个翻译为 tasks/ 目录即可 |
| DB 定时任务（task 表 CronExpr/Mode） | 业务侧维护 task 表，factory 扫表生成持久化批次，落表后立即发布 | 类型级（TaskSpec）与实例级（用户建的任务）分层，factory 是桥梁 |
| 在途数限流（CountDetached/MaxDetached=1000，每轮 200） | tick 批量上限（FactoryBatch）+ 队列消费端 Concurrency | 无独立水位机制，投递量由触发批次约束 |
| 派发 backoff（2s×1.3³） + 消费重试（RetryCount 斐波那契） | queue RetryCount + 对账重派 | 对账按行 timeout_ms 收敛，优于旧的 30min/24h 粗超时回收 |
| 崩溃恢复（PENDING 30min/RUNNING 24h 回收 + 启动堆积恢复） | 启动首轮对账（D14）+ 周期对账（行级预算 + grace） | 显著增强 |
| 分区并发（35 分区 × 每分区 Concurrency/副本数） | 资源×节点队列（queue:<resource>/<node>）+ TaskSpec.Concurrency，worker 消费本节点队列 | 对齐旧 {nodeId}/{partition} 模型，去掉副本队列 |
| 无显式优先级（靠分区隔离） | 触发批次内按任务类型自然有序；如需优先级在业务表示例列（docs/task_biz_example.md）扩展 | 调度侧不再按优先级认领 |
| leader 单点跑 factory | 仅 LEADER 处理定时事件（D11） | 回到依赖 dm 的 leader 角色（D11 修订，原为 Redis 锁） |
| mail/file/zip/backup 通用能力重复 | 任务目录内聚实现（tasks/mail/ 等），公共部分升 tasks/ 核心包 | 迁移时消除重复 |

### 5.2 分层澄清（不是调度层职责）

- **目标节点定向（VPC 绑定/一致性哈希/LEADER label）**：旧实现是 callback
  内经 gRPC 二次分发到 worker 节点（12 个 Do* RPC，本地 unix socket / 集群
  隧道）——定向执行在 **handler 层**实现（handler 内 gRPC 调 worker 并自带
  路由），调度层只管投递。task_persistents 的 vpc/node/label/hash_bucket
  列随 Signature headers 投递；调度层定向已由 dispatch 选点启用（D17）。
- **业务进度计数（Total/Current/Success/Failure）与用户任务管理 API**：
  留在业务表（task 等）与 apiserver，stateflux 只管调度事实。业务表
  建表参照 docs/task_biz_example.md。

### 5.3 缺口（按严重度）

- **G1 跨进程提交/唤醒**（结构性，合并期必须决策）：旧模式是 apiserver/dm/
  console/vault 四进程内嵌 dispatcher 直写 Redis 发任务与 wake 消息
  （不走 RPC）。stateflux 当前是闭环进程。候选方案：
  (a) schedule 暴露 gRPC 提交接口，收口单一写入方；
  (b) 提取轻量 producer 包供其他进程内嵌（打破「不被其他模块引用」约束，
      且生产方绕过发布通道，需要直接落表或接受 wake-only）；
  (c) 过渡期沿用旧 dispatch 包与新框架并存。
  本模型下生产方只需落表（pending 行由恢复通道自动带走），G1 的方案 (b)
  复杂度低于 v0（无需实现 wake）。D24 的完成事件 Stream（消费组 + 接管）
  是跨进程事件通道的现成载体：若选方案 (a) gRPC 提交接口，其事件回流可
  复用同一 Stream 形态。
- **G2 业务并发约束**（chpass 类强需求）：同主体互斥（UniqueEntryRunning）、
  资源配额（ResourceLimits 按 label 计数）、同资产限流（SameLess）、保序
  重试（blockBuffer 前端插回）。框架表已不含 biz_* 预留列（D4），此类约束
  属业务层——迁移 chpass 前在业务表/handler 侧实现，或按需回到框架扩展。
- **G3 编排工作流（workflow/password_workflow）的多阶段接力**：旧实现是
  消息链 + 状态机（continue_workflow_stage 等 5 个 method）。D5 已决
  「子消息可靠性暂不保证」，此类「跨终态派生」业务在 D5 解冻前只能靠
  Durable 任务 + factory 扫表接力（过表轮询替代消息链），或暂缓迁移。
