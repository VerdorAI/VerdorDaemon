// Package artifact 实现幽篁（Verdor）产物（Artifact）子系统的领域内核。
//
// 本包依据 design/0071、design/0055、design/0079 与 spec/0006、spec/0007 构建，
// 仅依赖 Go 标准库、gen/verdor/core/v1、internal/contracts、internal/rpcerr 与 internal/i18n，
// 严禁反向依赖 internal/daemon、internal/plugin 或 internal/mcpbridge，确保分层无环与纯 Go CGO_ENABLED=0 基线。
//
// # 核心组成
//
//   - ID 生成（id.go）：纯标准库单调安全 Crockford Base32 ULID 生成器（art_ / thr_ / cmt_ / upl_）；
//   - 路径与体量守卫（path_guard.go）：相对路径字符集、保留前缀 _verdor、NFC 小写重名与 20 MiB/64 MiB/256 文件硬红线校验；
//   - SHA-256 CAS 存储（cas.go）：独立私有目录（0700/0600）、os.OpenRoot 拒符号链接、同目录临时文件 fsync 原子 rename 与 <= 1 MiB 分片读；
//   - 幂等分片上传（upload_session.go）：兼容 Electron gRPC 与 Web Connect HTTP/1.1 的分片上传状态机与 TTL 清理；
//   - 内置类型（builtin_types.go）：document（Markdown + 魔数校验图片 + 禁外链与危险 HTML）与 web（UTF-8 index.html）及渐进披露写作规范；
//   - 不可伪造真实 Diff（diff.go）：Markdown 顶级块切片 Diff、文件级 SHA-256 Diff、插件回调回退与 200 对 LRU 缓存；
//   - Turn 级局部占用锁（lock.go）：拒直编、永不阻塞阅读与评论、支持 5 分钟无心跳惰性自动过期；
//   - 评论跨版本重锚（reanchor.go）：按 block_text_hash -> quote_text -> offset 顺序重锚，失配绝不丢弃并置 missing=true；
//   - 领域服务门面（service.go）：完整实现 [contracts.ArtifactServiceFacade]，串联双仓储、
//     严格单会话归属校验与已发送评论线程跨源草稿过滤、事件流 80ms 节流广播、
//     工作区导入与恢复回写同步，以及 30 天过期回收 GC。
package artifact
