# tasks/example — 测试任务实例

tasks/example 下每个子目录是一个完整的测试任务实例实现：任务定义（资源名、
handler、Factory、TaskSpec 构造器）与驱动它的验证场景同居一目录。实例相互
独立——不共享任务抽象（资源名与行为就地固化在各实例内，无参数化修饰池），
仅共享环境基建 `harness/`；并各自持有独立测试库与 Redis db，`go test
./tasks/example/...` 包级并行安全。

本目录只服务于运行时验证，不参与框架构建：除各包说明文件（`doc.go`）外，
源码全部带 `integration` 构建标签——不带标签时（`go build ./...` /
`go vet ./...`）各包只剩说明文件。与 `tasks/` 其他任务的区别：`sayhello`、
`persistents` 是框架在库任务（经 wire 装配进入口）；本树是调度语义的验证
实例，框架本体不 import 本树。实例直接以调度框架的接缝驱动（repo 落表、
事件注入、handler 执行记录），不经过任何 API。

## 目录布局

```
doc.go                   # 目录约定说明（无标签：不带标签构建时各包的唯一内容）
harness/                 # 共享环境基建（非任务实例）：Setup/Reset、dm 桩、
                         # StartRuntime/StartEntry、落表与等待辅助、Recorder（标签）
smoke/                   # 冒烟：真实入口生命周期（复用 persistents，不自建任务）
timer/                   # 定时触发实例组：Durable（Factory 落表）/ Periodic（直发）/ Disabled
failure/                 # 恒败 Durable 实例：重试耗尽 → 对账收敛 failed
recovery/                # Durable echo 实例：启动恢复重派
forward/                 # 转发内层 Durable echo 实例：持久化转发 leader 落表重发
reconcile/               # Durable echo 实例：对账收敛矩阵
routing/                 # Durable echo 实例：路由约束与选点
idempotency/             # Durable echo 实例：幂等去重
```

实例包的源码布局统一为：`doc.go`（包说明，无标签）+ `task.go`（任务实例，
integration 标签）+ `scenario_test.go`（验证场景，integration 标签）；
smoke 不自建任务，只有场景。

新增实例：新建一个子目录，按上述三文件布局实现任务定义与场景，并在本
README 的实例清单与分配表登记资源名/测试库/Redis db/雪花节点号；环境装配
方面的公共能力扩展到 `harness/`。

## 依赖部署（Docker）

```sh
make deps         # scripts/maintain.sh install：拉镜像并启动容器
make deps-clean   # 停止并删除容器（镜像保留）
```

容器端口绑定在 127.0.0.1，与实例默认环境变量一致；镜像与端口可用环境变量
覆盖（见下表）。端口已被其他服务占用时（如 apt 安装的原生
redis-server/postgresql），脚本直接复用该服务、不重复起容器，uninstall 也
不会动它；复用的 PostgreSQL 密码需与 `SCHEDULE_STABLE_EXAMPLES_PG_PASSWORD`
一致，否则实例整体 Skip 并给出提示。

## 运行

```sh
make integration                                              # migrations 建库迁移 + 全部实例
go test -tags=integration -count=1 -v ./tasks/example/...     # 全部实例（包级并行，互不干扰）
go test -tags=integration -count=1 -v ./tasks/example/timer/  # 单实例包
go test -tags=integration -v -run TestTimer ./tasks/example/timer/   # 单实例（按 Test 名）
```

首次运行由 `migrations.Migrate` 创建该实例的测试库并应用真实的
`migrations/`（Atlas 版本化迁移）。依赖不可达时实例整体 Skip。

### 环境变量

主机地址类变量对全部实例生效（库名与 Redis db 号由实例包自持，见分配表）：

| 变量 | 默认值 | 说明 |
|---|---|---|
| `SCHEDULE_STABLE_EXAMPLES_PG_ADDR` | `127.0.0.1:5432` | PostgreSQL 地址 |
| `SCHEDULE_STABLE_EXAMPLES_PG_USER` | `postgres` | 用户名 |
| `SCHEDULE_STABLE_EXAMPLES_PG_PASSWORD` | `postgres` | 密码 |
| `SCHEDULE_STABLE_EXAMPLES_REDIS` | `127.0.0.1:6379` | Redis 地址 |
| `SCHEDULE_STABLE_EXAMPLES_REDIS_IMAGE` | `redis:7-alpine` | maintain.sh 用的 Redis 镜像 |
| `SCHEDULE_STABLE_EXAMPLES_PG_IMAGE` | `postgres:14-alpine` | maintain.sh 用的 PostgreSQL 镜像 |
| `SCHEDULE_STABLE_EXAMPLES_REDIS_PORT` | `6379` | maintain.sh 容器端口 |
| `SCHEDULE_STABLE_EXAMPLES_PG_PORT` | `5432` | maintain.sh 容器端口 |

## 实例清单

| 实例包 | 任务实例（资源名） | 验证点 |
|---|---|---|
| smoke | persistents 转发行（复用框架任务） | 真实入口 `schedule.Run` 生命周期：落表 → 启动恢复重派 → 两阶段发布 → 分节点路由 → 转发任务执行 → 成功内联回写 → 停机返回 ctx.Err() |
| timer | timer_durable / timer_periodic / timer_disabled | 非 Durable 定时直发不过表（taskID=0、固定 Payload）；Durable 定时经 Factory 落表并发布，重复 tick 幂等去重；禁用任务（Enabled=false）不注册 cron，场景窗口内零执行 |
| failure | failure_always_fail | Retries 执行内重试耗尽仍失败 → 保持 dispatched → 对账按 backend FAILURE 收敛 failed（ErrorSummary/FinishedAt） |
| recovery | recovery_echo | 服务重启后（Redis 全丢）首轮对账：pending/dispatching/dispatched 未完成行全部重派并恰好执行一次 |
| forward | forward_echo | AttributePersistent 签名 → persistent_forward 仅投 leader → leader 落表重发内层 → AsyncResult 可查询 |
| reconcile | matrix_echo | 在途行按 backend 状态分流：SUCCESS/FAILURE 按终态落表（不执行）；PENDING/STARTED/RETRY/无记录回 pending 重派，重派后真实执行一次并成功收敛（评审实验 X4 固化） |
| routing | routing_echo | vpc 约束无候选 → 行冻结 pending；发布通道认领优先，target 被覆盖（评审 I-06 回归锚点）；未认领的直发签名按 target 路由到 node 队列（LLen 可观测） |
| idempotency | idem_echo | 同幂等键重复落表返回已有行（一行一次执行）；同一 ID 换幂等键撞主键冲突报 ErrTaskNotFound（评审 I-21 回归锚点） |

## 隔离与号段分配

| 实例包 | 测试库 | Redis db | 雪花节点号 |
|---|---|---|---|
| harness（种子） | — | — | 3（SeedRow / NewRowID） |
| smoke | stateflux_examples_smoke | 1 | 6（内层签名任务 ID） |
| timer | stateflux_examples_timer | 2 | 4（Factory 行 ID） |
| failure | stateflux_examples_failure | 3 | —（行 ID 经 SeedRow 取种子节点） |
| recovery | stateflux_examples_recovery | 4 | —（同上） |
| forward | stateflux_examples_forward | 5 | 5（内层签名任务 ID） |
| reconcile | stateflux_examples_reconcile | 6 | —（行 ID 经 SeedRow 取种子节点） |
| routing | stateflux_examples_routing | 7 | 9（直发签名任务 ID） |
| idempotency | stateflux_examples_idempotency | 8 | —（行 ID 经 NewRowID 取种子节点） |

新增实例时在表内顺延登记（Redis db 9 起；雪花节点号避开已分配号段）。

## 已知边界

- 五段 cron 表达式最小粒度为 1 分钟，定时实例用 @every 描述符表达亚分钟节奏，
  走同一 CronScheduler 代码路径，不测真实五段 cron 时刻。
- 定时防重锁（D11，多节点 SETNX）在单节点 harness 下无法验证防重效果。
- callback 派生（D5）框架未实装，不在实例范围。
- 对账超时判定有 30s 预算下限，实例通过回拨 updated_at（AgeRows）驱动，
  不真实等待。
- dm 桩的节点表无法携带 Vpcs/Labels（dm proto 暂无节点属性字段），带该
  约束的任务只验证「无候选 → 冻结 pending」路径（与生产现状一致，见 D16/D17）。
