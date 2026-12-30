package schema

import (
	"encoding/json"
	"time"

	"entgo.io/ent"
	"entgo.io/ent/dialect/entsql"
	"entgo.io/ent/schema/field"
	"entgo.io/ent/schema/index"
)

// TaskPersistent holds the schema definition for the TaskPersistent entity.
// 调度任务表 task_persistents（调度事实源）：dispatch 前落表，之后按 phase
// 维护各阶段状态，服务重启后据此重派未完成任务。id 为雪花 ID，由客户端生成、
// 非自增。表结构由 migrations/ 下的 Atlas 版本化迁移维护（见 migrations/gen）。
type TaskPersistent struct {
	ent.Schema
}

// noIncrement 关闭 id 列的自增：任务 ID 由客户端雪花算法生成，非数据库自增。
var noIncrement = false

// Fields of the TaskPersistent.
func (TaskPersistent) Fields() []ent.Field {
	return []ent.Field{
		field.Int64("id").Unique().Annotations(entsql.Annotation{Incremental: &noIncrement}).Comment("任务ID（雪花，客户端生成，非自增）"),
		field.String("resource").NotEmpty().Comment("任务资源名：决定 handler 与路由"),
		field.String("operator").Default("").Comment("任务子类型（type 的细化）"),
		field.Int8("phase").Default(0).Comment("调度阶段 0:pending 1:dispatching 2:dispatched 3:terminal"),
		field.Int8("outcome").Default(0).Comment("终态类别 0:unset 1:succeeded 2:failed 3:dead，仅 phase=terminal 时有效"),
		field.Int64("exec_version").Default(0).Comment("执行版本：每次认领递增并随签名下发，完成事件回带；终态与重派按版本条件更新，迟到的旧执行（超时重派后的僵尸执行）被拒绝"),
		field.String("error_summary").Default("").Comment("终态错误摘要（成功为空）"),
		field.Int64("timeout_ms").Default(0).Comment("单次执行预算（毫秒），对账超时阈值"),
		field.Int32("max_attempts").Default(3).Comment("最大重试次数，重试由异步任务框架实施"),
		field.String("claimed_node").Default("").Comment("本次认领节点（诊断用）"),
		field.String("idempotency_key").Default("").Comment("业务幂等键"),
		field.JSON("payload", json.RawMessage{}).Optional().Comment("业务参数（jsonb）"),
		field.String("vpc").Default("").Comment("目标节点属性：网络域，空 = 不限"),
		field.String("node").Default("").Comment("目标节点属性：偏好节点 ID，空 = 任意"),
		field.String("label").Default("").Comment("目标节点属性：节点匹配标签，认领时过滤"),
		field.Int16("hash_bucket").Default(0).Comment("目标节点属性：哈希桶 0-255，0 = 不限"),
		field.Time("finished_at").Optional().Nillable().Comment("终态时间，非终态为 nil"),
		field.Time("created_at").Default(time.Now).Comment("创建时间（不可变）"),
		field.Time("updated_at").Default(time.Now).UpdateDefault(time.Now).Comment("最后更新时间，对账扫描依据"),
	}
}

// Indexes of the TaskPersistent.
func (TaskPersistent) Indexes() []ent.Index {
	return []ent.Index{
		// 幂等键部分唯一：空键（业务未提供）不参与去重
		index.Fields("idempotency_key").
			Unique().
			Annotations(entsql.IndexWhere("idempotency_key <> ''")),
		// 发布通道扫描：phase=pending AND resource = ANY(...) ORDER BY created_at ASC
		index.Fields("resource", "phase"),
		// 对账扫描：phase IN (dispatching, dispatched) AND updated_at < ...
		index.Fields("phase", "updated_at"),
	}
}

// Edges of the TaskPersistent.
func (TaskPersistent) Edges() []ent.Edge {
	return nil
}
