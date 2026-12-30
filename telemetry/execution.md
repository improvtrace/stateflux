# 指标：任务执行、worker 与队列

覆盖 handler 包装（`entry.go` 的 `handlers`/`launchWorkers`）、完成事件通道
（`completion/`，控制面的终态落表）与 `queue/` 的执行框架（machinery fork）。
指标名与标签常量定义见 [catalog.go](catalog.go)。

## 1. 执行流程与采集点

```
entry.launchWorkers
  ├─ ① Workers{resource,node}（每个资源一个 worker）
  ├─ ② WorkerConcurrency{resource}
  └─ worker.LaunchAsync
       └─ broker.StartConsuming
            ├─ ③ QueueMessagesReceivedTotal{queue}（从 Redis 取到消息）
            └─ Process
                 ├─ handler 包装（entry.handlers）
                 │    ├─ ④ TaskExecutionsTotal{resource,result}
                 │    └─ ⑤ TaskExecutionSeconds{resource,result}
                 │    └─ handler 返回 error
                 │         ├─ 还有重试预算 → ⑥ QueueRetriesTotal{queue}
                 │         └─ 重试耗尽     → ⑦ QueueMessagesProcessedTotal{result="failed"}
                 ├─ panic 恢复 → ⑧ QueuePanicsTotal{queue}
                 └─ 终态写入 backend 后触发完成监听器 → XADD schedule:completions
                      ├─ ⑨ CompletionEventsEmittedTotal{outcome}
                      └─ 失败 → ⑩ CompletionEventErrorsTotal{stage="emit"}
       └─ worker 异常退出 → ⑪ WorkerErrorsTotal{resource}

控制面（LEADER）消费完成事件落终态：

```
completion.Consumer（消费组 control）
  ├─ XREADGROUP / XAUTOCLAIM（接管失联成员）
  │    └─ 解码失败 → ⑫ CompletionEventErrorsTotal{stage="decode"}（确认丢弃）
  ├─ Handler：MarkTerminal(按 exec_version) + 清账本
  │    ├─ 处理失败 → ⑬ CompletionEventErrorsTotal{stage="handle"}（留 pending 重投）
  │    ├─ 版本不匹配（迟到的旧执行）→ ⑭ CompletionEventsStaleTotal{resource}
  │    └─ 成功 → TaskRowsTerminalTotal{resource,outcome}（state.md）
  └─ XACK 失败 → ⑮ CompletionEventErrorsTotal{stage="ack"}

RoleWatcher：控制面随运行时角色启停 → ControlPlaneActive（1 = 活跃）
```

队列积压类 Gauge（⑫⑬）不是事件驱动，按抓取或固定周期采样：

```
stateflux_queue_pending_messages{queue}   ← LLEN queue:<resource>/<node>
stateflux_queue_delayed_messages{queue}   ← ZCARD delayed set
```

## 2. 指标定义

### 2.1 handler 执行

| 指标 | 类型/单位 | 标签 | 优先级 | 语义与采集点 |
|---|---|---|---|---|
| `stateflux_task_executions_total` | counter / 1 | `resource`, `result` | P0 | handler 执行次数。在 `entry.handlers` 的包装函数里按资源计数；`result=succeeded/failed`。无状态任务（`taskID=0`）也计入。 |
| `stateflux_task_execution_seconds` | histogram / seconds | `resource`, `result` | P0 | handler 执行耗时。不含队列等待、重试退避与终态落表耗时；用于区分「业务慢」与「队列/发布慢」。 |
| `stateflux_workers` | gauge / workers | `resource`, `node` | P1 | 本进程已启动的 worker 数。每个资源在本节点一个 worker，正常值为 1；进程停机后归零。 |
| `stateflux_worker_concurrency` | gauge / workers | `resource` | P2 | 每个资源的消费并发（`TaskSpec.Concurrency`，<=0 时为 `DefaultConcurrency`）。用于解释队列积压与执行并行度。 |
| `stateflux_worker_errors_total` | counter / 1 | `resource` | P1 | worker 因 broker 错误退出的次数。非 0 表示该资源的消费已停止，重启或修复 Redis 前任务只会积压。 |

### 2.2 队列

队列名格式为 `queue:<resource>/<node>`，与 `dispatch.QueueName` 一致。

| 指标 | 类型/单位 | 标签 | 优先级 | 语义与采集点 |
|---|---|---|---|---|
| `stateflux_queue_messages_received_total` | counter / messages | `queue` | P1 | 从 Redis 取到并交给 worker 的消息数（`BRPOP` 返回）。包含最终失败与重试的消息。 |
| `stateflux_queue_messages_processed_total` | counter / messages | `queue`, `result` | P0 | worker 处理完成的消息数。`result=succeeded/failed/retried`：成功、重试耗尽失败、进入重试。与 `received_total` 的差值反映处理中/阻塞的消息。 |
| `stateflux_queue_retries_total` | counter / 1 | `queue` | P0 | 框架执行内重试次数（`taskRetry`/`retryTaskIn`）。注意这是 queue 层重试，不是对账重派；重派由 `reconcile_settled_total{outcome="requeued"}` 观察。 |
| `stateflux_queue_panics_total` | counter / 1 | `queue` | P0 | handler panic 被框架 recover 的次数。panic 按任务失败处理并走重试；非 0 说明业务代码有 bug。 |
| `stateflux_queue_pending_messages` | gauge / messages | `queue` | P1 | Redis 队列中等待消费的消息数（`LLEN`）。采样获取；持续增长说明消费能力不足或 worker 退出。 |
| `stateflux_queue_delayed_messages` | gauge / messages | `queue` | P1 | 延迟集合中的消息数（重试退避中的任务）。采样获取；持续增长说明失败率高于重试消化能力。 |
| `stateflux_queue_broker_errors_total` | counter / 1 | `operation` | P2 | Redis broker 操作失败次数。`operation` 取值：`publish`、`consume`、`delayed_requeue`、`unmarshal`、`requeue`（未注册任务重投失败）。用于区分「发布失败」与「消费失败」。 |

## 3. 完成事件与控制面

终态落表的快路径：worker 完成钩子把事件发到 Redis Stream
（`schedule:completions`），控制面（仅 LEADER 运行）以消费组 `control` 消费并
落 `task_persistents`。执行面不写集群事实源——任何角色的节点都执行任务，
落表只在控制面活跃的节点（DESIGN.md D23/D24）。

| 指标 | 类型/单位 | 标签 | 优先级 | 语义与采集点 |
|---|---|---|---|---|
| `stateflux_completion_events_emitted_total` | counter / 1 | `outcome` | P1 | 成功发往 Stream 的完成事件数。无表行的任务（taskID=0 的直发）不发事件。 |
| `stateflux_completion_event_errors_total` | counter / 1 | `stage` | P0 | 完成通道的失败，`stage=encode/emit/decode/handle/ack/group/claim/read/ledger`。`handle` 非零通常是中心库不可用（事件留 pending，恢复后重投）；`emit` 非零说明事件发不出去（终态延迟退化为对账间隔）。 |
| `stateflux_completion_events_stale_total` | counter / 1 | `resource` | P1 | 被版本校验拒绝的迟到事件：行超时重派后，旧执行（僵尸）的完成事件带着已被推进的 exec_version 到达。不是故障——是重派发生的证据，持续非零说明执行预算偏小。 |
| `stateflux_control_plane_active` | gauge / 1 | — | P0 | 本进程是否运行控制面（对账 + 完成事件消费）：1 = 活跃（LEADER），0 = standby。集群求和应为 1；`sum(...) == 0` 全员非主，`> 1` 出现多个调度面（dm 表异常）。 |

## 4. 查询

```promql
# 执行吞吐与失败率
sum by (resource) (rate(stateflux_task_executions_total{result="succeeded"}[5m]))
sum by (resource) (rate(stateflux_task_executions_total{result="failed"}[5m]))
  /
sum by (resource) (rate(stateflux_task_executions_total[5m]))

# 执行耗时 P95 / P99
histogram_quantile(0.95,
  sum by (le, resource) (rate(stateflux_task_execution_seconds_bucket[5m])))

# 队列积压（按队列）
sum by (queue) (stateflux_queue_pending_messages)

# 延迟重试积压
sum by (queue) (stateflux_queue_delayed_messages)

# 重试速率
sum by (queue) (rate(stateflux_queue_retries_total[5m]))

# worker 是否全部在线
sum by (resource) (stateflux_workers)
```

## 5. 告警

| 告警 | 表达式 | 说明 |
|---|---|---|
| 执行失败率过高 | `sum(rate(stateflux_task_executions_total{result="failed"}[5m])) / sum(rate(stateflux_task_executions_total[5m])) > 0.05` | 业务 handler 或下游异常 |
| 完成事件发不出去 | `rate(stateflux_completion_event_errors_total{stage="emit"}[5m]) > 0` | 终态延迟退化为对账间隔（Redis 通道异常） |
| 终态落表失败 | `rate(stateflux_completion_event_errors_total{stage="handle"}[5m]) > 0` | 控制面写 task_persistents 失败（中心库异常），事件留 pending |
| 迟到的旧执行 | `rate(stateflux_completion_events_stale_total[5m]) > 0` | 僵尸执行被版本校验拒绝：重派压力信号 |
| 控制面缺席或多主 | `sum(stateflux_control_plane_active) != 1` | 无 LEADER 或 dm 表出现多个 LEADER |
| worker 退出 | `increase(stateflux_worker_errors_total[5m]) > 0` | 消费停止，队列将积压 |
| worker 缺失 | `sum by (resource) (stateflux_workers) < 1` | 资源未启动 worker（配置/注册问题） |
| 队列积压 | `sum by (queue) (stateflux_queue_pending_messages) > 1000` | 消费能力不足或 worker 停止；阈值按业务调整 |
| 延迟集合增长 | `sum by (queue) (stateflux_queue_delayed_messages) > 100` | 失败率过高，重试退避积压 |
| 持续 panic | `rate(stateflux_queue_panics_total[5m]) > 0` | 业务 handler panic，需修复代码 |
| 消费停滞 | `sum(rate(stateflux_queue_messages_received_total[5m])) == 0 and sum(stateflux_queue_pending_messages) > 0` | 有积压但取不到消息：Redis/worker 异常 |

## 6. 与对账的边界

- **执行内重试**（`queue_retries_total`）：queue 框架在同一 Signature 上重发，
  有次数上限（`TaskSpec.Retries`），退避为斐波那契秒级。
- **对账重派**（`reconcile_settled_total{outcome="requeued"}`）：表行回到
  pending 后重新认领发布，无次数上限；仅在 Redis 状态丢失或发布未确认时发生。
- 两者都会导致重复执行，消费端必须按 `IdempotencyKey` 幂等。指标上不要把
  两者相加当作「重试次数」，它们的语义与告警阈值不同。
