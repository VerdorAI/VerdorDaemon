<!-- init-deep:synced@34d452a -->

# supervisor · 知识索引

## 概述

为 `VerdorDaemon` 提供零内部依赖的跨平台进程组与会话隔离监管器 `ProcessSupervisor`：Unix 经 `Setsid` 建立独立进程组并在回收时向 `-pgid` 发送 `SIGTERM`+`SIGHUP` 后升级 `SIGKILL`；Windows 经 `CREATE_NEW_PROCESS_GROUP` 与 `JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE` 绑定整棵进程树；常驻模式原子维护 `managed-procs.json`，重启后经平台进程启动时间戳校验回收跨代际孤儿进程，杜绝 PID 复用误杀。

## 目录结构

```text
internal/supervisor/
├── doc.go                  # 包级契约：跨平台进程树隔离、managed-procs.json 持久化与防 PID 复用保护
├── supervisor.go           # ProcessSupervisor、ProcessSpec、ManagedProcess、ProcessRecord 与原子落盘状态表
├── supervisor_unix.go      # Unix Setsid / -pgid 信号级联查杀与 ps 启动时间校验
├── supervisor_windows.go   # Windows CREATE_NEW_PROCESS_GROUP、Job Object 绑定与进程创建时间校验
├── fdcount_unix.go / fdcount_darwin.go / fdcount_linux.go / fdcount_other.go / fdcount_nonunix.go
│                           # 跨平台文件描述符计数采样（供诊断与资源泄露测试校验）
└── *_test.go               # 进程组查杀、孤儿回收防误杀、Windows Job Object 与 FD 计数测试
```

## 导航指南

| 任务 | 位置 | 说明 |
| --- | --- | --- |
| 修改子进程启动追踪、宽限等待或 `managed-procs.json` 读写 | `supervisor.go` | `NewProcessSupervisor`、`StartCommand`、`TrackExternalProcess`、`ReapOrphans`、`KillAll` |
| 调整 Unix `Setsid` / `Setctty` 或 `-pgid` 信号升级 | `supervisor_unix.go` | `ConfigureCommand(cmd, attachTTY)`（非交互命令严格传 `false`） |
| 调整 Windows Job Object 或无控制台进程组配置 | `supervisor_windows.go` | `JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE` 与进程创建时间核验 |
| 排查诊断/测试中的文件描述符统计 | `fdcount_*.go` | macOS / Linux / 非 Unix 平台独立编译实现 |

## 约定

- **零内部业务包依赖**：本包仅依赖 Go 标准库（及跨平台系统调用 `golang.org/x/sys`），可被 `internal/app`、`internal/background`、`internal/harness` 安全复用而无循环依赖风险；
- **纯内存与持久化分流**：`stateDir == ""`（如 `--ephemeral` 与 `once` 模式）时纯内存追踪，绝不创建目录或写盘；非空时强制 `0700` 目录与 `0600` 原子 `managed-procs.json`；
- **跨代际防误杀不变量**：`ReapOrphans` 仅清理非当前 `currentEpoch` 且进程仍存活、且平台启动时间戳与落盘记录完全一致的进程组，防止 OS PID 复用误杀无关进程；状态文件损坏时返回 `0, nil` 不阻塞启动；
- **锁外系统调用**：所有进程信号发送、Job 关闭与宽限等待均在释放内部互斥锁后执行。

## 反模式

- 对非交互管道子进程调用 `ConfigureCommand(cmd, true)` 错误设置 `Setctty`；
- 绕过 `ProcessSupervisor` 直接 `exec.Command(...).Start()` 启动长生命周期 Harness 或后台进程（会导致停机/崩溃后遗留孤儿孙进程）；
- 不核对启动时间戳直接按 `managed-procs.json` 中的旧 PID 执行强杀。

## 调试路径

1. **停机或会话删除后仍残留外部子进程** → 检查外部启动器是否调用了 `StartCommand` 或 `TrackExternalProcess`，以及 Unix 是否正确创建了独立 PGID；
2. **重启后孤儿未被回收** → 检查 `stateDir/managed-procs.json` 是否存在且平台启动时间解析正常；
3. **测试验证** → 运行 `go test ./internal/supervisor/...`。
