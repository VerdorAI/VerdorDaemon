<!-- init-deep:synced@34d452a -->

# usage · 知识索引

## 概述

实现已登录智能体的多账号实时订阅配额调度中心 `QuotaManager`（实现 `contracts.QuotaObserver`）、防上游 HTTP 429 三重护栏、五档有界用量窗口与小时级趋势视图装配、消费节奏评估（`STEADY`/`FAST`/`CRITICAL`）、跨设备配额去重的脱敏前账号身份哈希协作，以及落库/日志/RPC 边界前的凭据与邮箱脱敏守卫。

## 目录结构

```text
internal/usage/
├── doc.go                  # 包级契约：防 429 三重护栏、凭据零泄漏与锁外回调红线
├── manager.go              # QuotaManager（LoadCache / RecordObserved / GetOverview / Refresh / GetProviderDetail）与冷却规则
├── pacing.go               # ComputePacing / ApplyWindowPacing：基于窗口占比、时长与重置时间计算消费节奏
├── pacer.go                # 后台自动刷新与错峰随机抖动调度辅助（DefaultAutoRefreshInterval = 30m）
├── redact.go               # MaskAccount / SanitizeText / SanitizeSnapshot：凭据与完整邮箱剥离守卫
└── *_test.go               # 配额调度、错峰节奏、脱敏前账号身份哈希与冷启动剩余额度单测
```

## 导航指南

| 任务 | 位置 | 说明 |
| --- | --- | --- |
| 修改总览聚合、五档时间窗或主动刷新冷却策略 | `manager.go` | `MinCooldownForProvider`（Codex 30s，其余实时引擎 60s）、`RateLimitError`、`AuthExpiredError` |
| 调整消费节奏阈值与预警判定 | `pacing.go` / `manager.go` | 85%（warning）与 95%（critical）单复位周期内各最多触发一次 |
| 调整多账号/自动刷新错峰节奏 | `pacer.go` | 注入 `Sleep` / `JitterRand` 避免多引擎齐发打爆上游 |
| 修改配额快照或诊断文案的敏感信息清洗 | `redact.go` | 复用/协同 `internal/redact`，清洗 `Bearer`/`sk-*`/`gho_*`/`ya29.*`/Cookie/邮箱 |

## 约定

- **防 429 三重护栏**：
  1. `singleflight` 合并同一 `(providerID, accountID)` 的并发上游探测；
  2. 分引擎硬性最小冷却（`Codex` 30s、其余实时引擎 60s），即使 `force=true` 亦不击穿；
  3. 遇 `RateLimitError` 优先遵循 `RetryAfter`，否则共享引擎级 `5m → 15m → 30m` 指数退避，且限流/瞬时失败期严格保留上次有效缓存窗口不清空卡片；
- **脱敏与诚实降级**：所有快照入内存缓存、SQLite `usage_quota_cache` 及 RPC 前必须经 `SanitizeSnapshot` 深拷贝清洗；内生 Bamboo 恒定标注 `QUOTA_SUPPORT_KIND_PAY_AS_YOU_GO`，无上游配额接口的已登录助手标注 `QUOTA_SUPPORT_KIND_LOCAL_ONLY`，绝不伪造额度；
- **零锁内 I/O 与回调（防死锁红线）**：`ManagerDeps.Store` 持久化、`Sleep` 错峰等待与 `OnThreshold` 阈值通知均严格在释放 `QuotaManager.mu` 之后执行；
- **五档有界用量窗口**：全面采用有界时间窗与小时级分桶聚合，禁止无界全表扫描。

## 反模式

- 在持有 `QuotaManager.mu` 期间调用 `Store` 写库、上游网络探针或 `OnThreshold` 通知回调；
- 允许客户端 `force=true` 绕过 `MinCooldownForProvider` 或 429 退避窗口高频刷爆 Anthropic/Codex 上游接口；
- 在上游探测失败时覆盖清空上次有效配额窗口，或把原始邮箱/OAuth 令牌写入 `usage_quota_cache`。

## 调试路径

1. **手动刷新未发出上游请求** → 检查是否命中 30s/60s 硬冷却、同引擎 429 共享退避窗口或 `singleflight` 合并；
2. **多设备配额卡片重复或预警未触发** → 检查脱敏前账号身份哈希上报及 `(providerID, windowID, resetsAtUnixMs, level)` 去重键；
3. **测试验证** → 运行 `go test ./internal/usage/...`。
