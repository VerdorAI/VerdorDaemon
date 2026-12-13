// Package runtimesnapshot 定义实时事件与持久化回放共用的会话快照操作。
//
// [FillSubagentMetadata] 只填补元信息，调用者须独占待更新的快照；
// [CloneSlashCommands] 用于隔离命令列表的所有权。输入在读取期间不能并发修改。
// 本包不访问数据库、不分发事件，快照生命周期与事件顺序由调用方管理。
package runtimesnapshot
