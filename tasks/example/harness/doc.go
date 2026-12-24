// Package harness 是 tasks/example 各任务实例包共享的测试环境基建：依赖
// 初始化与清场（Setup/Reset）、运行时装配（StartRuntime/StartEntry）、落表
// 与等待辅助，以及进程内 dm 服务桩（可配置节点表，驱动 dispatch 的真实节点
// 表拉取路径）。harness 是基建不是任务实例——任务实例在各实例包内定义。
//
// 各实例包经 Setup(t, dbName, redisDB) 获得互不重叠的独立测试库与 Redis db，
// 包间无共享状态，go test ./tasks/example/... 包级并行安全。
//
// 本包只服务于运行时验证：除本说明文件外的源码全部带 integration 构建标签
// （//go:build integration）——不带标签构建时（go build ./... / go vet
// ./...）本包只剩这份说明；带标签时需要 PostgreSQL 与 Redis（本地以 Docker
// 容器部署，见 scripts/maintain.sh），dispatch 的集群节点表走真实拉取路径
// （harness 在进程内起 dm 服务桩）。
//
// 依赖方向：harness 依赖根包与各组件包（harness →
// schedule/{tasks,states,dispatch,queue,cluster}），实例包 → harness；框架
// 本体不 import 本包，反向依赖会成环。
package harness
