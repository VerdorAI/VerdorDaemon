// Package supervisor provides process-group isolation, managed subprocess
// tracking, graceful-to-forced process tree teardown, and cross-epoch orphan
// process reaping for ZephyrDaemon.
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

const (
	// DefaultGracePeriod is the wait window between SIGTERM+SIGHUP and SIGKILL.
	DefaultGracePeriod = 2 * time.Second
	stateFileName      = "managed-procs.json"
)

// ProcessSpec describes a command to launch under ProcessSupervisor isolation.
type ProcessSpec struct {
	Name       string
	Args       []string
	Dir        string
	Env        []string
	Stdin      io.Reader
	Stdout     io.Writer
	Stderr     io.Writer
	Scope      string // e.g. "session", "workspace", "harness", "mcp"
	SessionID  string
	Label      string
	WithTTY    bool
}

// ProcessRecord is the persisted metadata for a managed process group.
type ProcessRecord struct {
	PID             int    `json:"pid"`
	PGID            int    `json:"pgid"`
	StartTimeUnix   int64  `json:"start_time_unix"`
	StartTimeMarker string `json:"start_time_marker,omitempty"`
	DaemonEpoch     string `json:"daemon_epoch"`
	Scope           string `json:"scope"`
	SessionID       string `json:"session_id,omitempty"`
	Label           string `json:"label,omitempty"`
}

// ManagedProcess represents an active process tracked by ProcessSupervisor.
type ManagedProcess struct {
	Record ProcessRecord
	Cmd    *exec.Cmd

	supervisor *ProcessSupervisor
	job        platformJobHandle
}

// Wait waits for the managed command (if started via StartCommand) to exit
// and removes its tracking record.
func (p *ManagedProcess) Wait() error {
	if p == nil {
		return nil
	}
	defer func() {
		if p.supervisor != nil {
			p.supervisor.Untrack(p.Record.PID)
		}
		if p.job != nil {
			_ = p.job.Close()
		}
	}()
	if p.Cmd == nil {
		return nil
	}
	return p.Cmd.Wait()
}

// Kill terminates the process group (or Job Object on Windows) associated with this process.
func (p *ManagedProcess) Kill() error {
	if p == nil {
		return nil
	}
	if p.job != nil {
		_ = p.job.Close()
	}
	if p.supervisor != nil {
		return p.supervisor.KillGroup(p.Record.PGID)
	}
	return killProcessGroup(p.Record.PGID, DefaultGracePeriod)
}

// ProcessSupervisor tracks and cleans up managed child process trees.
type ProcessSupervisor struct {
	stateDir    string
	statePath   string
	daemonEpoch string
	gracePeriod time.Duration

	mu    sync.Mutex
	procs map[int]*ManagedProcess
}

// NewProcessSupervisor creates a ProcessSupervisor backed by stateDir for orphan tracking.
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

// SetGracePeriod overrides the wait duration before escalating to SIGKILL.
func (s *ProcessSupervisor) SetGracePeriod(d time.Duration) {
	if d <= 0 {
		return
	}
	s.mu.Lock()
	s.gracePeriod = d
	s.mu.Unlock()
}

// ConfigureCommand applies platform-specific session/process-group isolation
// attributes to cmd prior to starting it (e.g. Setsid on Unix).
func ConfigureCommand(cmd *exec.Cmd, withControllingTTY bool) {
	if cmd == nil {
		return
	}
	configureCommand(cmd, withControllingTTY)
}

// StartCommand launches a command with process-group isolation and tracks it.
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

// TrackExternalProcess records a subprocess that was started outside StartCommand
// (such as via xpty.Start) so it participates in session teardown and orphan reaping.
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

// Untrack removes a process from active tracking and updates the persisted state file.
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

// Snapshot returns a copy of all currently tracked process records.
func (s *ProcessSupervisor) Snapshot() []ProcessRecord {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]ProcessRecord, 0, len(s.procs))
	for _, mp := range s.procs {
		out = append(out, mp.Record)
	}
	return out
}

// KillGroup gracefully stops and then forcefully kills a process group (-pgid on Unix).
func (s *ProcessSupervisor) KillGroup(pgid int) error {
	if pgid <= 0 {
		return nil
	}
	s.mu.Lock()
	grace := s.gracePeriod
	var jobs []platformJobHandle
	var toDelete []int
	for pid, mp := range s.procs {
		if mp.Record.PGID == pgid {
			if mp.job != nil {
				jobs = append(jobs, mp.job)
			}
			toDelete = append(toDelete, pid)
		}
	}
	s.mu.Unlock()

	for _, j := range jobs {
		_ = j.Close()
	}
	err := killProcessGroup(pgid, grace)

	if len(toDelete) > 0 {
		s.mu.Lock()
		for _, pid := range toDelete {
			delete(s.procs, pid)
		}
		_ = s.persistLocked()
		s.mu.Unlock()
	}
	return err
}

// KillBySession terminates all tracked process groups belonging to sessionID.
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
		if mp.job != nil {
			_ = mp.job.Close()
		}
		if _, dup := seenPGID[mp.Record.PGID]; !dup {
			seenPGID[mp.Record.PGID] = struct{}{}
			if err := killProcessGroup(mp.Record.PGID, grace); err != nil {
				errs = append(errs, err)
			} else {
				killed++
			}
		}
		s.Untrack(mp.Record.PID)
	}
	return killed, errors.Join(errs...)
}

// KillAll terminates every tracked process group managed by this supervisor.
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
		if mp.job != nil {
			_ = mp.job.Close()
		}
		if _, dup := seenPGID[mp.Record.PGID]; !dup {
			seenPGID[mp.Record.PGID] = struct{}{}
			if err := killProcessGroup(mp.Record.PGID, grace); err != nil {
				errs = append(errs, err)
			}
		}
		s.Untrack(mp.Record.PID)
	}
	return errors.Join(errs...)
}

// ReapOrphans reads persisted records from prior daemon epochs in stateDir,
// verifies process liveness and start-time identity to prevent PID-reuse
// false kills, and terminates lingering process groups.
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
		// Corrupted state file should not block daemon startup.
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
		pgid := rec.PGID
		if pgid <= 0 {
			pgid = rec.PID
		}
		if !isProcessGroupAlive(pgid) {
			continue
		}
		// Verify start time identity if recorded, guarding against PID reuse.
		if rec.StartTimeMarker != "" {
			if curMarker := readProcessStartMarker(rec.PID); curMarker != "" && curMarker != rec.StartTimeMarker {
				continue
			}
		}
		if err := killProcessGroup(pgid, grace); err != nil {
			errs = append(errs, err)
			continue
		}
		reaped++
	}

	// Rewrite state file containing only current epoch tracked entries.
	s.mu.Lock()
	_ = s.persistLocked()
	s.mu.Unlock()

	return reaped, errors.Join(errs...)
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

// platformJobHandle abstracts OS-level process tree job handles (Windows Job Objects).
type platformJobHandle interface {
	Close() error
}
