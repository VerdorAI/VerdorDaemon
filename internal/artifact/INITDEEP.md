<!-- init-deep:synced@34d452a -->

# artifact · 知识索引

## 概述

幽篁（Verdor）产物（Artifact）与统一评论线程子系统的独立领域内核，实现 `<artifactsDir>/blobs/<sha256[0:2]>/<sha256>` SHA-256 内容寻址物理存储（`CASStore`）、兼容 gRPC 与 Connect HTTP/1.1 的幂等分片上传、内置 `document`/`web` 类型安全校验与渐进披露指南、不可伪造真实 Diff 与 200 对 LRU 缓存、Turn 级局部占用锁（5 分钟惰性过期）以及评论跨版本重锚。

## 目录结构

```text
internal/artifact/
├── doc.go                  # 包级契约：纯 Go 零反向依赖边界与九大核心组成
├── service.go              # Service（实现 contracts.ArtifactServiceFacade）：CRUD、版本、导入、事件流 80ms 节流、工作区同步与 30 天回收 GC
├── cas.go                  # CASStore：独立私有目录 0700/0600、os.OpenRoot 拒软链、同文件系统 tmp+fsync+rename 与 <=1 MiB 分片读
├── id.go                   # 纯标准库单调安全 Crockford Base32 ULID 生成器（art_ / thr_ / cmt_ / upl_）
├── path_guard.go           # 相对路径字符集、保留前缀 _verdor、NFC 小写重名与 20 MiB/64 MiB/256 文件硬上限校验
├── upload_session.go       # 幂等分片上传状态机与 TTL 自动清理
├── builtin_types.go        # 内置 document（Markdown + 图片魔数 + 禁外链/危险 HTML）与 web（UTF-8 index.html）校验与双语写作指南
├── diff.go                 # Markdown 顶级块切片 Diff、文件级 SHA-256 Diff、插件回调回退与 200 对 LRU 缓存
├── lock.go                 # turnLockManager：Turn 级局部占用锁（拒直编、不阻塞读/评、DefaultHoldTTL=5m 惰性过期）
├── reanchor.go             # ReanchorCommentAnchor：block_text_hash -> quote_text -> offset 跨版本重锚（失配置 missing=true 不丢弃）
├── perm_unix.go / perm_windows.go # 跨平台 0700/0600 与 Windows 受保护 DACL / Reparse Point 拒绝
└── *_test.go               # 产物服务、安全回归与事件/恢复同步测试
```

## 导航指南

| 任务 | 位置 | 说明 |
| --- | --- | --- |
| 修改产物 CRUD、工作区双向同步、事件广播或 30 天 GC | `service.go` | `Service`、`DefaultWritingThrottle`（80ms）、`WorkspaceFileSyncer` |
| 调整 SHA-256 CAS 目录布局、原子落盘或安全权限 | `cas.go` / `perm_*.go` | `CASStore`、`PutBytes` / `PutReader` / `CommitTempFile` |
| 修改路径/体量硬上限校验规则 | `path_guard.go` | 单文件 20 MiB、总版本 64 MiB、最多 256 文件、禁 `_verdor` 前缀 |
| 调整分片上传协议或会话超时 | `upload_session.go` | 兼容 Electron gRPC 与 Web Connect HTTP/1.1 |
| 调整内置 `document`/`web` 安全校验或渐进披露规范 | `builtin_types.go` | `BuiltinTypeDescriptors`、`GetBuiltinTypeGuidance`、`ValidateDocumentFiles` |
| 修改 Markdown 块级 Diff 或 LRU 缓存 | `diff.go` | `ParseMarkdownBlocks`、200 对缓存容量 |
| 调整 Turn 占用锁续期或释放逻辑 | `lock.go` | `Acquire`、`Heartbeat`、`CheckBlocked`、`Release` |
| 排查新版本发布后评论锚点漂移 | `reanchor.go` | `ReanchorCommentAnchor` 按哈希 → 引文 → 偏移顺序重锚 |

## 约定

- **单向分层隔离**：本包仅允许依赖 Go 标准库、`gen/verdor/core/v1`、`internal/contracts`、`internal/rpcerr` 与 `internal/i18n`，严禁反向导入 `internal/daemon`、`internal/plugin` 或 `internal/mcpbridge`；
- **CAS 权限与防软链红线**：CAS 目录与分片目录强制 `0700`、对象文件强制 `0600`，全链路经 `os.OpenRoot` 与 `Lstat` 拒绝符号链接及 Windows Reparse Point；
- **占用锁与读评解耦**：Turn 级局部占用锁仅阻断用户直编与其他会话覆盖写入，永不阻塞阅读与评论；持有锁的同一会话允许继续写入并续期心跳，5 分钟无心跳自动惰性过期；
- **评论永不丢失**：跨版本重锚全部策略失配时绝不删除评论，仅保留原文并标记 `missing=true`；
- **内置类型安全底线**：`document` 类型仅允许 `document.md` 与 `images/` 下魔数匹配的 PNG/JPEG/GIF，禁止外链 `http(s)://` 图片语法与 `<script`/`<iframe`/`javascript:` 等危险 HTML。

## 反模式

- 在 `internal/artifact` 中反向导入 `internal/daemon`、`internal/plugin` 或 `internal/mcpbridge`；
- 绕过 `CASStore` 直接在 `blobs/` 目录做非原子写入或跳过 `os.OpenRoot` 路径校验；
- 对已软删产物未做引用计数检查就直接物理删除共享 SHA-256 Blob（须通过 `DeleteUnreferencedBlobRecord` 安全回收）。

## 调试路径

1. **产物写入报体积/路径/内容安全错误** → 检查 `path_guard.go`（20 MiB/64 MiB/256 文件与 `_verdor` 限制）或 `builtin_types.go`（图片魔数与 Markdown 安全正则）；
2. **直编被占用锁阻塞** → 通过 `lock.go` 排查当前活跃 `(session_id, turn_id)` 锁及 5 分钟 `DefaultHoldTTL`；
3. **测试验证** → 运行 `go test ./internal/artifact/...`。
