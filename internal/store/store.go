package store

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"sort"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"miniflow/migrations"
)

// ErrFenced 表示写操作因 Fencing Token 过期被拒绝（新 Master 已接管）。
var ErrFenced = errors.New("store: fencing token rejected, a newer master has taken over")

// ErrNotFound 表示查询对象不存在。
var ErrNotFound = errors.New("store: not found")

// migrationLockID 是执行迁移时的事务级 advisory lock（与选主锁区分）。
const migrationLockID int64 = 0x4D696E69 + 100

// Store 是 PostgreSQL 访问层。
type Store struct {
	pool *pgxpool.Pool
}

// New 创建连接池并返回 Store。
func New(ctx context.Context, dsn string) (*Store, error) {
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return nil, fmt.Errorf("parse dsn: %w", err)
	}
	if cfg.MaxConns < 10 {
		cfg.MaxConns = 10
	}
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, fmt.Errorf("create pool: %w", err)
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("ping db: %w", err)
	}
	return &Store{pool: pool}, nil
}

// NewFromPool 用已有连接池构造 Store（测试使用）。
func NewFromPool(pool *pgxpool.Pool) *Store { return &Store{pool: pool} }

// Pool 暴露底层连接池（bench/test 使用）。
func (s *Store) Pool() *pgxpool.Pool { return s.pool }

// Close 关闭连接池。
func (s *Store) Close() { s.pool.Close() }

// Ping 检查数据库连通性。
func (s *Store) Ping(ctx context.Context) error { return s.pool.Ping(ctx) }

// Migrate 执行 migrations 目录下尚未应用的 SQL 文件。
// 多个 Master 同时启动时会通过事务级 advisory lock 串行化，保证幂等。
func (s *Store) Migrate(ctx context.Context) error {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin migrate tx: %w", err)
	}
	defer tx.Rollback(ctx)

	if _, err := tx.Exec(ctx, "SELECT pg_advisory_xact_lock($1)", migrationLockID); err != nil {
		return fmt.Errorf("acquire migration lock: %w", err)
	}
	if _, err := tx.Exec(ctx, `CREATE TABLE IF NOT EXISTS schema_migrations (
		version TEXT PRIMARY KEY,
		applied_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
	)`); err != nil {
		return fmt.Errorf("create schema_migrations: %w", err)
	}

	entries, err := fs.ReadDir(migrations.FS, ".")
	if err != nil {
		return fmt.Errorf("read migrations: %w", err)
	}
	var files []string
	for _, e := range entries {
		if !e.IsDir() && strings.HasSuffix(e.Name(), ".sql") {
			files = append(files, e.Name())
		}
	}
	sort.Strings(files)

	for _, name := range files {
		var applied bool
		if err := tx.QueryRow(ctx,
			`SELECT EXISTS(SELECT 1 FROM schema_migrations WHERE version = $1)`, name).Scan(&applied); err != nil {
			return fmt.Errorf("check migration %s: %w", name, err)
		}
		if applied {
			continue
		}
		body, err := fs.ReadFile(migrations.FS, name)
		if err != nil {
			return fmt.Errorf("read migration %s: %w", name, err)
		}
		if _, err := tx.Exec(ctx, string(body)); err != nil {
			return fmt.Errorf("apply migration %s: %w", name, err)
		}
		if _, err := tx.Exec(ctx, `INSERT INTO schema_migrations(version) VALUES ($1)`, name); err != nil {
			return fmt.Errorf("record migration %s: %w", name, err)
		}
	}
	return tx.Commit(ctx)
}

// rowQuerier 抽象 pgxpool.Pool 与 pgx.Tx 的 QueryRow。
type rowQuerier interface {
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

// currentEpoch 读取 leader_epoch 当前值（Fencing 守卫）。
func (s *Store) currentEpoch(ctx context.Context, q rowQuerier) (int64, error) {
	var epoch int64
	if err := q.QueryRow(ctx, `SELECT fencing_token FROM leader_epoch WHERE id = 1`).Scan(&epoch); err != nil {
		return 0, fmt.Errorf("read leader_epoch: %w", err)
	}
	return epoch, nil
}

// checkEpoch 用于布尔型写方法：写失败后判断是否因为 epoch 已前进（被 Fence）。
func (s *Store) checkEpoch(ctx context.Context, token int64) error {
	epoch, err := s.currentEpoch(ctx, s.pool)
	if err != nil {
		return err
	}
	if epoch > token {
		return ErrFenced
	}
	return nil
}

// classifyTask 在 UPDATE 影响 0 行后判定原因：Fenced（token 过期）还是 Conflict（状态被改）。
func (s *Store) classifyTask(ctx context.Context, q rowQuerier, execID any, token int64) (TransitionResult, error) {
	epoch, err := s.currentEpoch(ctx, q)
	if err != nil {
		return TransitionResult{}, err
	}
	if epoch > token {
		return TransitionResult{Outcome: OutcomeFenced}, nil
	}
	var status string
	var ft int64
	err = q.QueryRow(ctx,
		`SELECT status, fencing_token FROM task_execution WHERE execution_id = $1`, execID).Scan(&status, &ft)
	if errors.Is(err, pgx.ErrNoRows) {
		return TransitionResult{Outcome: OutcomeConflict}, nil
	}
	if err != nil {
		return TransitionResult{}, fmt.Errorf("classify task: %w", err)
	}
	if ft > token {
		return TransitionResult{Outcome: OutcomeFenced}, nil
	}
	return TransitionResult{Outcome: OutcomeConflict, CurrentStatus: status, CurrentToken: ft}, nil
}

// nowPtr 返回一个 UTC 时间的指针（仅用于构造返回对象，不参与判定）。
func nowPtr() *time.Time {
	t := time.Now().UTC()
	return &t
}
