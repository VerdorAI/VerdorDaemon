package supervisor

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"time"
)

// ==============================
// 导出常量与结构体定义
// ==============================

// DefaultGracePeriod 是向进程组发送 SIGTERM 与 SIGHUP 后等待其优雅退出、超时再升级为 SIGKILL 的默认宽限窗口。
const DefaultGracePeriod = 2 * time.Second

// ProcessSpec 描述在 [ProcessSupervisor] 隔离控制下待启动子进程的命令与元数据。
type ProcessSpec struct {
	Name      string    // 可执行程序名称或路径，必填
	Args      []string  // 命令行参数列表
	Dir       string    // 子进程工作目录；为空时继承当前进程工作目录
	Env       []string  // 环境变量切片；为空时继承当前进程环境变量
	Stdin     io.Reader // 标准输入流；为 nil 时连接空设备
	Stdout    io.Writer // 标准输出流；为 nil 时丢弃输出
	Stderr    io.Writer // 标准错误流；为 nil 时丢弃输出
	Scope     string    // 进程归属作用域标识，例如 "session"、"workspace"、"harness" 或 "mcp"
	SessionID string    // 关联的会话 ID，供 [ProcessSupervisor.KillBySession] 按会话批量回收
	Label     string    // 便于诊断与审计的可读标签
	WithTTY   bool      // 是否在 Unix 平台同时设置控制终端（Setctty）
}

// ProcessRecord 表示持久化到状态文件的受管进程组元数据快照。
type ProcessRecord struct {
	PID             int    `json:"pid"`                         // 主进程操作系统 PID
	PGID            int    `json:"pgid"`                        // 进程组 ID（Windows 下与 PID 一致）
	StartTimeUnix   int64  `json:"start_time_unix"`             // 注册追踪时的 Unix 秒级时间戳
	StartTimeMarker string `json:"start_time_marker,omitempty"` // 平台级进程启动时间标记，用于跨代际防 PID 复用校验
	DaemonEpoch     string `json:"daemon_epoch"`                // 启动该进程所属的守护进程代际标识
	Scope           string `json:"scope"`                       // 进程归属作用域
	SessionID       string `json:"session_id,omitempty"`        // 关联的会话 ID（可选）
	Label           string `json:"label,omitempty"`             // 进程标签（可选）
}

// ManagedProcess 表示由 [ProcessSupervisor] 追踪的活跃受管进程句柄。
type ManagedProcess struct {
	Record ProcessRecord // 创建时采集的进程元数据快照
	Cmd    *exec.Cmd     // 通过 StartCommand 启动时的命令对象；外部追踪进程为 nil

	supervisor *ProcessSupervisor // 所属进程监管器实例
	job        platformJobHandle  // 平台级作业对象句柄（如 Windows Job Object）
}

// ProcessSupervisor 负责追踪受管子进程树并按组、按会话或跨代际执行清理。
type ProcessSupervisor struct {
	stateDir    string        // 持久化状态目录；为空表示仅内存模式
	statePath   string        // managed-procs.json 完整路径；仅内存模式为空
	daemonEpoch string        // 当前守护进程代际标识
	gracePeriod time.Duration // 优雅退出的默认等待宽限时长

	mu    sync.Mutex              // 保护 gracePeriod 与 procs 的互斥锁
	procs map[int]*ManagedProcess // 按 PID 索引的当前活跃受管进程表
}

// ==============================
// 导出构造函数、工具函数与方法
// ==============================

// NewProcessSupervisor 创建一个进程监管器实例。
// 当 stateDir 非空时，会以 0700 权限确保目录存在并启用 managed-procs.json 持久化以支持跨代际孤儿清理；
// 当 stateDir 为空时，仅在内存中追踪进程，不产生任何磁盘写入。
func NewProcessSupervisor(stateDir, daemonEpoch string) (*ProcessSupervisor, error) {
	if stateDir != "" {
		if err := os.MkdirAll(stateDir, 0o700); err != nil {
			return nil, fmt.Errorf("supervisor: create state dir: %w", err)
		}
	}
	var statePath string
	if stateDir != "" {
		statePath = filepath.Join(stateDir, stateFileName)
	}
	return &ProcessSupervisor{
		stateDir:    stateDir,
		statePath:   statePath,
		daemonEpoch: daemonEpoch,
		gracePeriod: DefaultGracePeriod,
		procs:       make(map[int]*ManagedProcess),
	}, nil
}

// ConfigureCommand 在启动前为 cmd 注入平台专属的会话与进程组隔离属性（如 Unix 下设置 Setsid）。
// 若 cmd 为 nil，则直接返回不执行任何操作。
func ConfigureCommand(cmd *exec.Cmd, withControllingTTY bool) {
	if cmd == nil {
		return
	}
	configureCommand(cmd, withControllingTTY)
}

// Wait 阻塞等待通过 [ProcessSupervisor.StartCommand] 启动的命令退出，并在返回前自动解除追踪及关闭平台句柄。
// 对 nil 接收器调用安全并返回 nil；对于通过 [ProcessSupervisor.TrackExternalProcess] 注册的外部进程（Cmd 为 nil），将立即解除追踪并返回 nil。
func (p *ManagedProcess) Wait() error {
	if p == nil {
		return nil
	}
	defer func() {
		if p.supervisor != nil {
			p.supervisor.untrackManaged(p)
		} else if p.job != nil {
			_ = p.job.Close()
		}
	}()
	if p.Cmd == nil {
		return nil
	}
	return p.Cmd.Wait()
}

// Kill 终止当前受管进程所属的进程组（Windows 下优先通过关联 Job Object 原子清理整树，避免按裸 PID 二次强杀）。
// 对 nil 接收器调用直接返回 nil。
func (p *ManagedProcess) Kill() error {
	if p == nil {
		return nil
	}
	if p.supervisor != nil {
		return p.supervisor.KillGroup(p.Record.PGID)
	}
	if p.job != nil {
		if err := p.job.Close(); err == nil {
			return nil
		}
	}
	return killVerifiedProcessGroup(p.Record.PID, p.Record.PGID, p.Record.StartTimeMarker, DefaultGracePeriod)
}

// SetGracePeriod 覆盖升级为 SIGKILL 之前的优雅等待宽限时长。
// 若 d 小于或等于 0，则保持原配置不变。
func (s *ProcessSupervisor) SetGracePeriod(d time.Duration) {
	if d <= 0 {
		return
	}
	s.mu.Lock()
	s.gracePeriod = d
	s.mu.Unlock()
}

// StartCommand 使用进程组隔离属性启动子进程并将其纳入追踪。
// spec.Name 不能为空；当 ctx 非 nil 时通过 exec.CommandContext 绑定取消信号。
// 命令启动成功后即刻解析 PGID、尽力绑定平台 Job 句柄并原子刷新持久化状态。
func (s *ProcessSupervisor) StartCommand(ctx context.Context, spec ProcessSpec) (*ManagedProcess, error) {
	if spec.Name == "" {
		return nil, errors.New("supervisor: command name is required")
	}
	var cmd *exec.Cmd
	if ctx != nil {
		cmd = exec.CommandContext(ctx, spec.Name, spec.Args...)
	} else {
		cmd = exec.Command(spec.Name, spec.Args...)
	}
	cmd.Dir = spec.Dir
	if len(spec.Env) > 0 {
		cmd.Env = spec.Env
	}
	cmd.Stdin = spec.Stdin
	cmd.Stdout = spec.Stdout
	cmd.Stderr = spec.Stderr
	configureCommand(cmd, spec.WithTTY)

	if err := cmd.Start(); err != nil {
		return nil, fmt.Errorf("supervisor: start %q: %w", spec.Name, err)
	}

	pid := cmd.Process.Pid
	pgid := resolvePGID(pid)
	job, _ := attachProcessToJob(pid)

	mp := s.registerLocked(pid, pgid, spec.Scope, spec.SessionID, spec.Label, cmd, job)
	return mp, nil
}

// TrackExternalProcess 登记一个不由 [ProcessSupervisor.StartCommand] 拉起的外部子进程（例如通过 xpty.Start 启动的 PTY 进程），
// 使其参与会话清理与跨代际孤儿进程回收。pid 必须大于 0；pgid 小于等于 0 时自动查询系统 PGID。
func (s *ProcessSupervisor) TrackExternalProcess(pid, pgid int, scope, sessionID, label string) (*ManagedProcess, error) {
	if pid <= 0 {
		return nil, errors.New("supervisor: invalid pid")
	}
	if pgid <= 0 {
		pgid = resolvePGID(pid)
	}
	job, _ := attachProcessToJob(pid)
	mp := s.registerLocked(pid, pgid, scope, sessionID, label, nil, job)
	return mp, nil
}

// Untrack 从活跃追踪表中移除指定 pid，并在存在状态目录时原子更新持久化文件，同时关闭关联平台句柄。
func (s *ProcessSupervisor) Untrack(pid int) {
	s.mu.Lock()
	mp, ok := s.procs[pid]
	if ok {
		delete(s.procs, pid)
		_ = s.persistLocked()
	}
	s.mu.Unlock()
	if ok && mp != nil && mp.job != nil {
		_ = mp.job.Close()
	}
}

// untrackManaged 仅当追踪表中仍登记着同一 *ManagedProcess 实例时才移除记录，
// 防止已退出进程的延迟 Wait 误删或误关复用同一 PID 的新一代受管进程句柄（P0-01）。
func (s *ProcessSupervisor) untrackManaged(target *ManagedProcess) {
	if target == nil {
		return
	}
	s.mu.Lock()
	cur, ok := s.procs[target.Record.PID]
	matched := ok && cur == target
	if matched {
		delete(s.procs, target.Record.PID)
		_ = s.persistLocked()
	}
	s.mu.Unlock()
	if target.job != nil {
		_ = target.job.Close()
	}
}

// Snapshot 返回当前所有受管进程元数据记录的拷贝切片。
func (s *ProcessSupervisor) Snapshot() []ProcessRecord {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]ProcessRecord, 0, len(s.procs))
	for _, mp := range s.procs {
		out = append(out, mp.Record)
	}
	return out
}

// KillGroup 先尝试优雅终止、超时后强杀指定进程组（Unix 下作用于 -pgid；Windows 下优先关闭关联 Job Object
// 并在无 Job 兜底时按 StartTimeMarker 同句柄核验后终止），随后清理关联追踪记录。
// 当 pgid 小于等于 0 时直接返回 nil。
func (s *ProcessSupervisor) KillGroup(pgid int) error {
	if pgid <= 0 {
		return nil
	}
	s.mu.Lock()
	grace := s.gracePeriod
	var targets []*ManagedProcess
	for _, mp := range s.procs {
		if mp.Record.PGID == pgid {
			targets = append(targets, mp)
		}
	}
	s.mu.Unlock()

	var errs []error
	killedByJob := false
	var fallbackTarget *ManagedProcess
	for _, mp := range targets {
		if mp.job != nil {
			if err := mp.job.Close(); err == nil {
				killedByJob = true
			} else {
				errs = append(errs, err)
			}
		} else if fallbackTarget == nil {
			fallbackTarget = mp
		}
	}

	if !killedByJob {
		if fallbackTarget != nil {
			if err := killVerifiedProcessGroup(fallbackTarget.Record.PID, pgid, fallbackTarget.Record.StartTimeMarker, grace); err != nil {
				errs = append(errs, err)
			}
		} else if len(targets) == 0 {
			if err := killProcessGroup(pgid, grace); err != nil {
				errs = append(errs, err)
			}
		}
	}

	if len(targets) > 0 {
		s.mu.Lock()
		for _, mp := range targets {
			if cur, ok := s.procs[mp.Record.PID]; ok && cur == mp {
				delete(s.procs, mp.Record.PID)
			}
		}
		_ = s.persistLocked()
		s.mu.Unlock()
	}
	return errors.Join(errs...)
}

// KillBySession 终止所有归属于 sessionID 的受管进程组，并按 PGID 去重后返回成功清理的进程组数量及合并错误。
// 当 sessionID 为空时直接返回 0, nil。
func (s *ProcessSupervisor) KillBySession(sessionID string) (int, error) {
	if sessionID == "" {
		return 0, nil
	}
	s.mu.Lock()
	grace := s.gracePeriod
	var targets []*ManagedProcess
	for _, mp := range s.procs {
		if mp.Record.SessionID == sessionID {
			targets = append(targets, mp)
		}
	}
	s.mu.Unlock()

	var errs []error
	killed := 0
	seenPGID := make(map[int]struct{})
	for _, mp := range targets {
		jobClosed := false
		if mp.job != nil {
			if err := mp.job.Close(); err == nil {
				jobClosed = true
			} else {
				errs = append(errs, err)
			}
		}
		if _, dup := seenPGID[mp.Record.PGID]; !dup {
			seenPGID[mp.Record.PGID] = struct{}{}
			if jobClosed {
				killed++
			} else if err := killVerifiedProcessGroup(mp.Record.PID, mp.Record.PGID, mp.Record.StartTimeMarker, grace); err != nil {
				errs = append(errs, err)
			} else {
				killed++
			}
		}
		s.untrackManaged(mp)
	}
	return killed, errors.Join(errs...)
}

// KillAll 终止当前监管器追踪的所有进程组，并在清理结束后清空追踪表。
func (s *ProcessSupervisor) KillAll() error {
	s.mu.Lock()
	grace := s.gracePeriod
	targets := make([]*ManagedProcess, 0, len(s.procs))
	for _, mp := range s.procs {
		targets = append(targets, mp)
	}
	s.mu.Unlock()

	var errs []error
	seenPGID := make(map[int]struct{})
	for _, mp := range targets {
		jobClosed := false
		if mp.job != nil {
			if err := mp.job.Close(); err == nil {
				jobClosed = true
			} else {
				errs = append(errs, err)
			}
		}
		if _, dup := seenPGID[mp.Record.PGID]; !dup {
			seenPGID[mp.Record.PGID] = struct{}{}
			if !jobClosed {
				if err := killVerifiedProcessGroup(mp.Record.PID, mp.Record.PGID, mp.Record.StartTimeMarker, grace); err != nil {
					errs = append(errs, err)
				}
			}
		}
		s.untrackManaged(mp)
	}
	return errors.Join(errs...)
}

// ReapOrphans 读取状态目录中历史守护代际留存的进程记录，严格要求正向核验进程启动时间标记后才终止残余孤儿进程组，
// 防止因操作系统复用 PID/PGID 或启动标记读取失败而误杀无关进程（fail-closed，P0-01）。
// 清理完成后会用当前代际的活跃进程列表重写状态文件；若状态文件不存在或 JSON 已损坏，返回 0, nil。
func (s *ProcessSupervisor) ReapOrphans(ctx context.Context, currentEpoch string) (int, error) {
	if s.statePath == "" {
		return 0, nil
	}
	data, err := os.ReadFile(s.statePath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return 0, nil
		}
		return 0, fmt.Errorf("supervisor: read state file: %w", err)
	}
	var records []ProcessRecord
	if err := json.Unmarshal(data, &records); err != nil {
		// 损坏的状态文件不应阻断守护进程正常启动。
		return 0, nil
	}

	s.mu.Lock()
	grace := s.gracePeriod
	s.mu.Unlock()

	reaped := 0
	var errs []error
	for _, rec := range records {
		if ctx != nil && ctx.Err() != nil {
			errs = append(errs, ctx.Err())
			break
		}
		if rec.DaemonEpoch == currentEpoch || rec.PID <= 0 {
			continue
		}
		// 跨代际破坏性清理严守 fail-closed：缺少原始启动标记时拒绝盲杀。
		if rec.StartTimeMarker == "" {
			continue
		}
		pgid := rec.PGID
		if pgid <= 0 {
			pgid = rec.PID
		}
		if !isProcessGroupAlive(pgid) {
			continue
		}
		// 必须正向核验当前进程启动标记与记录严格一致；读取失败（空字符串）或不一致一律跳过。
		if !verifyProcessIdentity(rec.PID, pgid, rec.StartTimeMarker) {
			continue
		}
		if err := killVerifiedProcessGroup(rec.PID, pgid, rec.StartTimeMarker, grace); err != nil {
			errs = append(errs, err)
			continue
		}
		reaped++
	}

	// 仅保留当前代际仍在追踪的记录并重写状态文件。
	s.mu.Lock()
	_ = s.persistLocked()
	s.mu.Unlock()

	return reaped, errors.Join(errs...)
}

// ==============================
// 私有状态持久化与平台句柄抽象
// ==============================

const stateFileName = "managed-procs.json" // 持久化受管进程列表的默认文件名

type platformJobHandle interface {
	Close() error
}

func (s *ProcessSupervisor) registerLocked(pid, pgid int, scope, sessionID, label string, cmd *exec.Cmd, job platformJobHandle) *ManagedProcess {
	now := time.Now().Unix()
	marker := readProcessStartMarker(pid)
	rec := ProcessRecord{
		PID:             pid,
		PGID:            pgid,
		StartTimeUnix:   now,
		StartTimeMarker: marker,
		DaemonEpoch:     s.daemonEpoch,
		Scope:           scope,
		SessionID:       sessionID,
		Label:           label,
	}
	mp := &ManagedProcess{
		Record:     rec,
		Cmd:        cmd,
		supervisor: s,
		job:        job,
	}

	s.mu.Lock()
	s.procs[pid] = mp
	_ = s.persistLocked()
	s.mu.Unlock()
	return mp
}

func (s *ProcessSupervisor) persistLocked() error {
	if s.statePath == "" {
		return nil
	}
	records := make([]ProcessRecord, 0, len(s.procs))
	for _, mp := range s.procs {
		records = append(records, mp.Record)
	}
	payload, err := json.MarshalIndent(records, "", "  ")
	if err != nil {
		return err
	}
	tmpPath := fmt.Sprintf("%s.tmp-%d", s.statePath, time.Now().UnixNano())
	if err := os.WriteFile(tmpPath, payload, 0o600); err != nil {
		return err
	}
	if err := os.Rename(tmpPath, s.statePath); err != nil {
		_ = os.Remove(tmpPath)
		return err
	}
	return nil
}
