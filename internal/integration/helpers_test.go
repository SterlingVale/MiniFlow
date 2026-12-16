package integration

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net"
	"os"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"

	"miniflow/internal/cache"
	"miniflow/internal/master/dag"
	"miniflow/internal/store"
)

// 集成测试需要真实的 PostgreSQL 与 Redis；未配置环境变量时自动跳过。
//
//	MINIFLOW_TEST_PG_DSN=postgres://postgres@127.0.0.1:55432/miniflow_test?sslmode=disable
//	MINIFLOW_TEST_REDIS_ADDR=127.0.0.1:56379
func testDSN(t *testing.T) string {
	t.Helper()
	dsn := os.Getenv("MINIFLOW_TEST_PG_DSN")
	if dsn == "" {
		t.Skip("MINIFLOW_TEST_PG_DSN not set; skipping integration test")
	}
	return dsn
}

func testRedisAddr(t *testing.T) string {
	t.Helper()
	addr := os.Getenv("MINIFLOW_TEST_REDIS_ADDR")
	if addr == "" {
		t.Skip("MINIFLOW_TEST_REDIS_ADDR not set; skipping integration test")
	}
	return addr
}

func quietLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

// newTestStore 连接测试库、执行迁移并清空业务数据，返回干净的 Store。
func newTestStore(t *testing.T) *store.Store {
	t.Helper()
	dsn := testDSN(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	st, err := store.New(ctx, dsn)
	if err != nil {
		t.Fatalf("connect test postgres: %v", err)
	}
	t.Cleanup(st.Close)
	if err := st.Migrate(ctx); err != nil {
		t.Fatalf("migrate: %v", err)
	}
	resetDB(t, st)
	return st
}

func resetDB(t *testing.T, st *store.Store) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	if _, err := st.Pool().Exec(ctx, `TRUNCATE task_log, task_execution, dag_edge, job_instance, job_def, worker_registry RESTART IDENTITY CASCADE`); err != nil {
		t.Fatalf("truncate tables: %v", err)
	}
	if _, err := st.Pool().Exec(ctx, `UPDATE leader_epoch SET fencing_token = 0, holder = '', updated_at = NOW() WHERE id = 1`); err != nil {
		t.Fatalf("reset leader_epoch: %v", err)
	}
	if _, err := st.Pool().Exec(ctx, `SELECT setval('fencing_token_seq', 1, false)`); err != nil {
		t.Fatalf("reset fencing sequence: %v", err)
	}
}

// newTestCache 返回连接到测试 Redis 的缓存客户端，并清空该库。
func newTestCache(t *testing.T) *cache.Client {
	t.Helper()
	addr := testRedisAddr(t)
	rdb := redis.NewClient(&redis.Options{Addr: addr, DialTimeout: 2 * time.Second})
	defer rdb.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := rdb.Ping(ctx).Err(); err != nil {
		t.Fatalf("ping test redis %s: %v", addr, err)
	}
	if err := rdb.FlushDB(ctx).Err(); err != nil {
		t.Fatalf("flush test redis: %v", err)
	}
	c := cache.New(cache.Config{Addr: addr, HeartbeatTTL: 10 * time.Second, LeaderTTL: 5 * time.Second})
	t.Cleanup(func() { _ = c.Close() })
	return c
}

// setEpoch 直接推进 leader_epoch，模拟“新 Master 当选”。
func setEpoch(t *testing.T, st *store.Store, token int64, holder string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := st.Pool().Exec(ctx, `UPDATE leader_epoch SET fencing_token = $1, holder = $2, updated_at = NOW() WHERE id = 1`, token, holder); err != nil {
		t.Fatalf("set epoch: %v", err)
	}
}

func createTestJob(t *testing.T, st *store.Store, name string, retryLimit, timeoutSec int, cron *string, dagJSON string) *store.JobDef {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	job, err := st.CreateJob(ctx, &store.JobDef{
		Name:           name,
		CronExpr:       cron,
		DAGJSON:        json.RawMessage(dagJSON),
		RetryLimit:     retryLimit,
		TimeoutSeconds: timeoutSec,
		Enabled:        true,
	})
	if err != nil {
		t.Fatalf("create job: %v", err)
	}
	return job
}

// createTestInstance 解析 DAG 并以 token 创建实例（模拟 Active Master 的 TriggerJob 写路径）。
func createTestInstance(t *testing.T, st *store.Store, job *store.JobDef, token int64, trigger string) *store.CreatedInstance {
	t.Helper()
	g, err := dag.Parse(job.DAGJSON)
	if err != nil {
		t.Fatalf("parse dag: %v", err)
	}
	nodes := make([]store.NodeSpec, 0, len(g.Nodes))
	for _, n := range g.NodeList() {
		timeout := n.TimeoutSeconds
		if timeout <= 0 {
			timeout = job.TimeoutSeconds
		}
		nodes = append(nodes, store.NodeSpec{
			Name:           n.Name,
			Command:        n.Command,
			Args:           n.Args,
			TimeoutSeconds: timeout,
			RetryLimit:     job.RetryLimit,
			ExecutionID:    uuid.New(),
		})
	}
	edges := make([]store.EdgeSpec, 0, len(g.Spec.Edges))
	for _, e := range g.EdgeList() {
		edges = append(edges, store.EdgeSpec{From: e.From, To: e.To})
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	inst, err := st.CreateInstance(ctx, store.CreateInstanceParams{
		JobID:       job.ID,
		JobName:     job.Name,
		TriggerType: trigger,
		Token:       token,
		Nodes:       nodes,
		Edges:       edges,
	})
	if err != nil {
		t.Fatalf("create instance: %v", err)
	}
	return inst
}

func taskByName(t *testing.T, tasks []*store.TaskExecution, name string) *store.TaskExecution {
	t.Helper()
	for _, tk := range tasks {
		if tk.NodeName == name {
			return tk
		}
	}
	t.Fatalf("task %q not found in instance", name)
	return nil
}

// taskNames 返回任务列表的 node_name 集合（便于比较顺序无关）。
func taskNames(tasks []*store.TaskExecution) map[string]*store.TaskExecution {
	out := make(map[string]*store.TaskExecution, len(tasks))
	for _, tk := range tasks {
		out[tk.NodeName] = tk
	}
	return out
}

func freeAddr(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen :0: %v", err)
	}
	addr := ln.Addr().String()
	_ = ln.Close()
	return addr
}

func isErrFenced(err error) bool { return errors.Is(err, store.ErrFenced) }
