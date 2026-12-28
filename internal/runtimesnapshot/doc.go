// Package runtimesnapshot 定义实时事件流与持久化回放共用的会话运行态快照归并操作。
//
// 本包依据 design/0003 与 design/0038 抽离外部子代理元信息回填、子代理模型权威度保护与斜杠命令切片深复制，
// 供 `internal/daemon` 与 `internal/storage` 共同复用，确保实时内存态与 SQLite 快照恢复行为完全一致且无循环依赖。
//
// # 核心 API
//
//   - [NormalizeSubagentModel]：过滤 `inherit` / `default` / `auto` / `<synthetic>` / `none` / `null` 等无具体指向的占位词；
//   - [SelectAuthoritativeSubagentModel]：在旧值与新值间择优保留权威运行时模型 ID，防止规范模型 ID 被短别名或含空格展示名反向降级；
//   - [FillSubagentMetadata]：原地补齐 [corev1.ExternalSubagentSnapshot] 中缺失的父子关联、识别层级、标题、工作目录与权威模型信息；
//   - [CloneSlashCommands]：深复制斜杠命令列表，保留 Protobuf 未知字段并过滤 nil 元素，隔离切片所有权。
//
// # 并发与所有权边界
//
// [FillSubagentMetadata] 会原地修改目标快照指针，调用方须独占待更新快照；输入在读取期间不得被并发修改。
// 本包不访问数据库、不持有锁或后台协程，快照生命周期与事件定序完全由上层调用方管理。
package runtimesnapshot
