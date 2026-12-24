// Package example 是测试用 Task 实例的目录锚点：tasks/example 下每个子目录
// 是一个完整的测试任务实例实现（任务定义与驱动它的验证场景同居一目录）。
// 实例相互独立——不共享任务抽象（资源名与行为就地固化在各实例内），仅共享
// 环境基建 harness/；且各自持有独立测试库与 Redis db，go test
// ./tasks/example/... 包级并行安全。
//
// 本目录（含各子目录）只服务于运行时验证，不参与框架构建：除各包的说明文件
// （doc.go）外，源码全部带 integration 构建标签（//go:build integration）
// ——不带标签构建时（go build ./... / go vet ./...）各包只剩说明文件；带
// 标签时需要 PostgreSQL 与 Redis（本地以 Docker 容器部署，见
// scripts/maintain.sh），dispatch 的集群节点表走真实拉取路径（harness 在
// 进程内起 dm 服务桩）。
//
// 与 tasks/ 其他任务的区别：sayhello、persistents 是框架在库任务（经 wire
// 装配进入口），本树是调度语义的验证实例——框架本体不 import 本树，任务
// 零框架注册。
//
// 运行方式与实例清单见 README.md。依赖方向：实例包 → harness → 根包与各
// 组件包（schedule/{tasks,states,dispatch,queue,cluster}），反向依赖会成环。
package example
