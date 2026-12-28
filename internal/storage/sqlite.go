package storage

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	bamboosqlite "github.com/bamboo-services/bamboo-base-go/plugins/database/adapter/sqlite/v2"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

// ==============================
// 导出类型、构造函数与生命周期方法
// ==============================

// SQLiteStore 基于 bamboo-base SQLite 适配器实现 [contracts.Store] 持久化契约。
// 所有写入和事务操作均通过互斥锁 writeMu 串行执行，以消除 SQLITE_BUSY 竞争，
// 并保障每个会话内事件 seq 严格单调递增。
type SQLiteStore struct {
	path   string   // 数据库路径或内存 DSN 标识
	gormDB *gorm.DB // 经 bamboo-base 适配器打开的 GORM 写实例
	sqlDB  *sql.DB  // 单连接受管的标准库 SQLite 写连接池（Open 返回后永不置空）
	readDB *sql.DB  // WAL 并发只读连接池（BUG 0199：解除单连接读阻塞；内存库复用 sqlDB；Open 返回后永不置空）
	// 批量挂载期间冻结会话与投影的归属；必须先于 writeMu 获取。
	bindingMu sync.RWMutex
	writeMu   sync.Mutex // 串行化全部写入与写事务的互斥锁
	closeOnce sync.Once  // 保障并发多次 Close 幂等执行且零数据竞争
	closeErr  error      // 首次 Close 合并后的错误结果
}

// Open 在 dbPath 打开或首次初始化 SQLite 数据库（通常为 ~/.verdor/daemon/database.sqlite3）。
//
// 当 dbPath 为空或纯空白时返回 [contracts.ErrInvalidArgument]；支持 ":memory:" 或
// "file::memory:" 内存模式。对于磁盘文件，Open 会拒绝父目录或数据文件为符号链接，
// 新建文件强制使用 0600 权限并配置 WAL 模式、外键约束及 5 秒 busy_timeout，
// 随后执行 quick_check 与版本迁移。对于已损坏或只读数据库文件，Open 直接失败，
// 绝不删除或重建原文件。
func Open(dbPath string) (*SQLiteStore, error) {
	trimmed := strings.TrimSpace(dbPath)
	if trimmed == "" {
		return nil, fmt.Errorf("%w: database path cannot be empty", contracts.ErrInvalidArgument)
	}

	isMemory := trimmed == ":memory:" || strings.HasPrefix(trimmed, "file::memory:")
	if !isMemory {
		if err := prepareDatabaseFile(trimmed); err != nil {
			return nil, err
		}
	}

	adapter := bamboosqlite.New(trimmed)
	dialector, adpErr := adapter.Open()
	if adpErr != nil {
		return nil, fmt.Errorf("open bamboo sqlite adapter: %w", adpErr)
	}

	gormDB, err := gorm.Open(dialector, &gorm.Config{
		Logger: logger.Default.LogMode(logger.Silent),
	})
	if err != nil {
		return nil, fmt.Errorf("gorm open sqlite %s: %w", trimmed, err)
	}

	sqlDB, err := gormDB.DB()
	if err != nil {
		return nil, fmt.Errorf("acquire underlying sql.DB: %w", err)
	}

	// 单连接池保证连接级 PRAGMA（foreign_keys、busy_timeout）在全部查询中持续有效，并消除跨连接写锁竞争。
	sqlDB.SetMaxOpenConns(1)
	sqlDB.SetMaxIdleConns(1)
	sqlDB.SetConnMaxLifetime(0)

	store := &SQLiteStore{
		path:   trimmed,
		gormDB: gormDB,
		sqlDB:  sqlDB,
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	if err := store.configurePragmas(ctx, isMemory); err != nil {
		_ = sqlDB.Close()
		return nil, err
	}
	if err := store.quickCheck(ctx); err != nil {
		_ = sqlDB.Close()
		return nil, err
	}
	if err := runMigrations(ctx, sqlDB); err != nil {
		_ = sqlDB.Close()
		return nil, err
	}
	if err := ensurePerformanceIndexes(ctx, sqlDB); err != nil {
		_ = sqlDB.Close()
		return nil, err
	}

	if !isMemory {
		protectCompanionFiles(trimmed)
		if rDB, rErr := openReadOnlyPool(trimmed); rErr == nil && rDB != nil {
			store.readDB = rDB
		} else {
			slog.Warn("sqlite readonly pool init failed; falling back to primary connection",
				"path", trimmed,
				"error", rErr,
			)
			store.readDB = sqlDB
		}
	} else {
		store.readDB = sqlDB
	}

	return store, nil
}

// IntegrityCheck 依次执行 SQLite 的 PRAGMA quick_check 与 PRAGMA integrity_check，
// 任一项返回非 ok 结果时均返回描述损坏详情的错误。
func (s *SQLiteStore) IntegrityCheck(ctx context.Context) error {
	if err := s.quickCheck(ctx); err != nil {
		return err
	}
	rows, err := s.sqlDB.QueryContext(ctx, `PRAGMA integrity_check;`)
	if err != nil {
		return fmt.Errorf("sqlite integrity_check failed: %w", err)
	}
	defer func() { _ = rows.Close() }()

	var issues []string
	for rows.Next() {
		var res string
		if err := rows.Scan(&res); err != nil {
			return fmt.Errorf("scan integrity_check result: %w", err)
		}
		if strings.ToLower(strings.TrimSpace(res)) != "ok" {
			issues = append(issues, res)
		}
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("iterate integrity_check rows: %w", err)
	}
	if len(issues) > 0 {
		return fmt.Errorf("sqlite integrity_check reported corruption: %s", strings.Join(issues, "; "))
	}
	return nil
}

// Close 关闭底层 SQLite 读写连接池；经 closeOnce 保障并发多次调用幂等，
// 且永不将 s.readDB 或 s.sqlDB 置空（迟到或并发查询由标准库 *sql.DB 原子关闭态安全返回 sql.ErrConnDone）。
// 关闭时先释放独立只读连接池，再在写锁保护下以 2 秒超时尽力执行 WAL TRUNCATE checkpoint 避免 WAL 长期膨胀，
// 最后关闭主写连接池并返回合并后的错误。
func (s *SQLiteStore) Close() error {
	if s == nil {
		return nil
	}
	s.closeOnce.Do(func() {
		var errs []error
		if s.readDB != nil && s.readDB != s.sqlDB {
			if err := s.readDB.Close(); err != nil {
				errs = append(errs, err)
			}
		}

		s.writeMu.Lock()
		defer s.writeMu.Unlock()

		if s.sqlDB != nil {
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			_, _ = s.sqlDB.ExecContext(ctx, `PRAGMA wal_checkpoint(TRUNCATE);`)
			cancel()
			if err := s.sqlDB.Close(); err != nil {
				errs = append(errs, err)
			}
		}
		s.closeErr = errors.Join(errs...)
	})
	return s.closeErr
}

// readPool 返回只读查询应使用的连接池；非内存库返回并发只读连接池以释放 WAL 读写并发，内存库复用单连接。
func (s *SQLiteStore) readPool() *sql.DB {
	if s == nil {
		return nil
	}
	if s.readDB != nil {
		return s.readDB
	}
	return s.sqlDB
}

// buildSQLiteReadOnlyURIWithTimeout 为跨平台（含 POSIX、含空格/`#`/`?` 路径、Windows 盘符 `C:\...`
// 与 UNC 四斜杠 `file:////host/share/...`）构造合规的只读 SQLite file: URI，
// 携带 mode=ro、busy_timeout 与 query_only(1) 以正确读取活跃 WAL 帧（BUG 0199 / BUG 0197）。
func buildSQLiteReadOnlyURIWithTimeout(dbPath string, busyTimeoutMs int) string {
	if busyTimeoutMs <= 0 {
		busyTimeoutMs = 5000
	}
	raw := strings.ReplaceAll(strings.TrimSpace(dbPath), "\\", "/")
	u := &url.URL{
		Scheme:   "file",
		RawQuery: fmt.Sprintf("mode=ro&_pragma=busy_timeout(%d)&_pragma=query_only(1)", busyTimeoutMs),
	}
	// SQLite URI 规范（https://www.sqlite.org/uri.html §3.1）严禁非空且非 localhost 的 Authority，
	// Windows UNC 路径必须保持空 Host 并以四斜杠形式编码为 file:////host/share/...（BUG 0197 R2-1）。
	if strings.HasPrefix(raw, "//") && !strings.HasPrefix(raw, "///") {
		rest := strings.TrimPrefix(raw, "//")
		if host, p, ok := strings.Cut(rest, "/"); ok && host != "" {
			u.Path = "//" + host + filepath.ToSlash(filepath.Clean("/"+p))
			return u.String()
		}
	}
	slashed := filepath.ToSlash(filepath.Clean(raw))
	if !strings.HasPrefix(slashed, "/") {
		// Windows 绝对盘符路径（如 C:/Users/...）必须补前导斜杠生成 file:///C:/...，避免 C: 落入 URI Authority。
		slashed = "/" + slashed
	}
	u.Path = slashed
	return u.String()
}

// buildSQLiteReadOnlyURI 使用 2000ms 默认 busy_timeout 构造只读 SQLite URI（供外部只读探测使用）。
func buildSQLiteReadOnlyURI(dbPath string) string {
	return buildSQLiteReadOnlyURIWithTimeout(dbPath, 2000)
}

func openReadOnlyPool(dbPath string) (*sql.DB, error) {
	absPath, err := filepath.Abs(dbPath)
	if err != nil {
		absPath = dbPath
	}
	uri := buildSQLiteReadOnlyURIWithTimeout(absPath, 5000)
	rDB, err := sql.Open("sqlite", uri)
	if err != nil {
		return nil, fmt.Errorf("open readonly sqlite pool: %w", err)
	}
	rDB.SetMaxOpenConns(4)
	rDB.SetMaxIdleConns(4)
	rDB.SetConnMaxLifetime(0)

	pingCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := rDB.PingContext(pingCtx); err != nil {
		_ = rDB.Close()
		return nil, fmt.Errorf("ping readonly sqlite pool: %w", err)
	}
	return rDB, nil
}

// ensurePerformanceIndexes 幂等创建纯查询加速覆盖索引，不抬升 schema_migrations 版本号以免破坏既有迁移版本测试，
// 同时确保每次打开已有数据库立即生效（BUG 0199）。
func ensurePerformanceIndexes(ctx context.Context, db *sql.DB) error {
	if _, err := db.ExecContext(ctx, `
CREATE INDEX IF NOT EXISTS idx_events_session_turn_seq
	ON events(session_id, turn_id, seq);`); err != nil {
		return fmt.Errorf("ensure idx_events_session_turn_seq: %w", err)
	}
	if _, err := db.ExecContext(ctx, `
CREATE INDEX IF NOT EXISTS idx_messages_session_active_turn_seq
	ON messages(session_id, superseded_by_seq, turn_id, seq ASC, created_unix_ms ASC);`); err != nil {
		return fmt.Errorf("ensure idx_messages_session_active_turn_seq: %w", err)
	}
	return nil
}

// ==============================
// 私有初始化、权限控制与共享查询接口
// ==============================

var _ contracts.Store = (*SQLiteStore)(nil)

// 存储内部默认窗口与安全权限常量。
const (
	defaultRecentEventLimit            = 200             // GetSnapshotData 未显式指定事件上限时的默认返回条数。
	defaultRecentMessageLimit          = 20              // GetSnapshotDataWindow / ListSessionMessages 未指定消息上限时的默认窗口条数。
	maxSessionMessagePageLimit         = 200             // 单页消息查询硬上限，防止异常大分页参数耗尽内存。
	defaultSnapshotMessageSoftMaxBytes = 2 * 1024 * 1024 // 单次快照/分页历史消息的软字节预算（2 MiB）。
	dbFilePerm                         = 0o600           // 数据库主文件及伴生文件的私有访问权限。
	dbDirPerm                          = 0o700           // 数据库父目录的私有访问权限。
)

// queryRower 抽象 *sql.DB 与 *sql.Tx 共有的查询能力，便于内部读取助手复用。
type queryRower interface {
	// QueryRowContext 执行预期返回单行的查询语句。
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
	// QueryContext 执行返回多行结果集的查询语句。
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
}

// rowScanner 抽象 *sql.Row 与 *sql.Rows 共有的列扫描能力。
type rowScanner interface {
	// Scan 将当前结果行的列值按顺序读取到目标变量指针中。
	Scan(dest ...any) error
}

func prepareDatabaseFile(dbPath string) error {
	dir := filepath.Dir(dbPath)
	if info, err := os.Lstat(dir); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			if mkErr := os.MkdirAll(dir, dbDirPerm); mkErr != nil {
				return fmt.Errorf("create database parent dir %s: %w", dir, mkErr)
			}
			hardenDatabaseDir(dir)
		} else {
			return fmt.Errorf("stat database parent dir %s: %w", dir, err)
		}
	} else {
		if isSymlinkOrReparsePoint(dir, info) {
			return fmt.Errorf("%w: database parent dir %s must not be a symlink", contracts.ErrConfigInvalid, dir)
		}
		if !info.IsDir() {
			return fmt.Errorf("%w: database parent path %s is not a directory", contracts.ErrConfigInvalid, dir)
		}
	}

	info, err := os.Lstat(dbPath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			// 首次建库时预先以严格 0600 权限创建文件，避免受进程 umask 影响产生全局可读窗口。
			f, cErr := os.OpenFile(dbPath, os.O_CREATE|os.O_EXCL|os.O_RDWR, dbFilePerm)
			if cErr != nil {
				return fmt.Errorf("create database file %s: %w", dbPath, cErr)
			}
			_ = f.Close()
			if createdInfo, stErr := os.Lstat(dbPath); stErr == nil {
				hardenDatabaseFile(dbPath, createdInfo)
			}
			return nil
		}
		return fmt.Errorf("stat database file %s: %w", dbPath, err)
	}

	if isSymlinkOrReparsePoint(dbPath, info) {
		return fmt.Errorf("%w: database file %s must not be a symlink", contracts.ErrConfigInvalid, dbPath)
	}
	if info.IsDir() {
		return fmt.Errorf("%w: database path %s is a directory", contracts.ErrConfigInvalid, dbPath)
	}
	return nil
}

func protectCompanionFiles(dbPath string) {
	for _, p := range []string{dbPath, dbPath + "-wal", dbPath + "-shm"} {
		if info, err := os.Lstat(p); err == nil && info.Mode().IsRegular() && !isSymlinkOrReparsePoint(p, info) {
			hardenDatabaseFile(p, info)
		}
	}
}

func (s *SQLiteStore) configurePragmas(ctx context.Context, isMemory bool) error {
	if _, err := s.sqlDB.ExecContext(ctx, `PRAGMA foreign_keys = ON;`); err != nil {
		return fmt.Errorf("enable sqlite foreign_keys: %w", err)
	}
	if _, err := s.sqlDB.ExecContext(ctx, `PRAGMA busy_timeout = 5000;`); err != nil {
		return fmt.Errorf("set sqlite busy_timeout: %w", err)
	}
	if !isMemory {
		var mode string
		if err := s.sqlDB.QueryRowContext(ctx, `PRAGMA journal_mode = WAL;`).Scan(&mode); err != nil {
			return fmt.Errorf("enable sqlite WAL mode: %w", err)
		}
		if strings.ToLower(strings.TrimSpace(mode)) != "wal" {
			return fmt.Errorf("sqlite journal_mode returned %q, expected wal", mode)
		}
	}
	if _, err := s.sqlDB.ExecContext(ctx, `PRAGMA synchronous = NORMAL;`); err != nil {
		return fmt.Errorf("set sqlite synchronous mode: %w", err)
	}
	return nil
}

func (s *SQLiteStore) quickCheck(ctx context.Context) error {
	rows, err := s.sqlDB.QueryContext(ctx, `PRAGMA quick_check;`)
	if err != nil {
		return fmt.Errorf("sqlite quick_check failed: %w", err)
	}
	defer func() { _ = rows.Close() }()

	var issues []string
	for rows.Next() {
		var res string
		if err := rows.Scan(&res); err != nil {
			return fmt.Errorf("scan quick_check result: %w", err)
		}
		if strings.ToLower(strings.TrimSpace(res)) != "ok" {
			issues = append(issues, res)
		}
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("iterate quick_check rows: %w", err)
	}
	if len(issues) > 0 {
		return fmt.Errorf("sqlite quick_check reported corruption: %s", strings.Join(issues, "; "))
	}
	return nil
}

func isUniqueConstraintError(err error) bool {
	if err == nil {
		return false
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "unique constraint failed") || strings.Contains(msg, "primary key")
}
