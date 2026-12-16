// Package cache 封装 Redis。Redis 在 MiniFlow 中只承担“加速/易失”职责：
//   - Worker 心跳与负载缓存（丢失时 Failure Detector 回退读 PostgreSQL worker_registry）
//   - Active Master 地址广播（丢失时 Worker/Console 回退到静态 Master 地址列表逐个尝试）
//   - 可选的 ExecutionID 幂等加速键（丢失时依赖 PG 唯一索引 + 状态机 CAS）
//
// 任何 Redis 错误都不会破坏正确性，调用方统一按“缓存未命中/降级”处理。
package cache

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"
)

const (
	keyPrefix     = "miniflow:"
	aliveSetKey   = keyPrefix + "workers:alive"
	leaderKey     = keyPrefix + "leader"
	heartbeatFmt  = keyPrefix + "worker:heartbeat:%s"
	idemKeyPrefix = keyPrefix + "idem:"
)

// Config 是 Redis 客户端配置。
type Config struct {
	Addr         string
	Password     string
	DB           int
	HeartbeatTTL time.Duration
	LeaderTTL    time.Duration
}

// Client 是 Redis 缓存封装。
type Client struct {
	rdb       *redis.Client
	hbTTL     time.Duration
	leaderTTL time.Duration
}

// New 创建 Redis 客户端（不主动 Ping，允许 Redis 暂时不可用）。
func New(cfg Config) *Client {
	if cfg.HeartbeatTTL <= 0 {
		cfg.HeartbeatTTL = 30 * time.Second
	}
	if cfg.LeaderTTL <= 0 {
		cfg.LeaderTTL = 10 * time.Second
	}
	return &Client{
		rdb: redis.NewClient(&redis.Options{
			Addr:         cfg.Addr,
			Password:     cfg.Password,
			DB:           cfg.DB,
			DialTimeout:  2 * time.Second,
			ReadTimeout:  2 * time.Second,
			WriteTimeout: 2 * time.Second,
		}),
		hbTTL:     cfg.HeartbeatTTL,
		leaderTTL: cfg.LeaderTTL,
	}
}

// Close 关闭客户端。
func (c *Client) Close() error { return c.rdb.Close() }

// Ping 探测连通性。
func (c *Client) Ping(ctx context.Context) error { return c.rdb.Ping(ctx).Err() }

// Heartbeat 是写入 Redis 的 Worker 心跳（字段名与 Redis hash 对齐）。
type Heartbeat struct {
	WorkerID       string
	Host           string
	Addr           string
	ActiveTasks    int
	MaxConcurrency int
	CPUPercent     float64
	MemPercent     float64
	Timestamp      int64
}

// SetHeartbeat 写入 Worker 心跳并刷新 TTL（HSET + EXPIRE 30s）。
func (c *Client) SetHeartbeat(ctx context.Context, hb Heartbeat) error {
	key := fmt.Sprintf(heartbeatFmt, hb.WorkerID)
	_, err := c.rdb.TxPipelined(ctx, func(p redis.Pipeliner) error {
		p.HSet(ctx, key, map[string]any{
			"worker_id":       hb.WorkerID,
			"host":            hb.Host,
			"addr":            hb.Addr,
			"active_tasks":    hb.ActiveTasks,
			"max_concurrency": hb.MaxConcurrency,
			"cpu_percent":     hb.CPUPercent,
			"mem_percent":     hb.MemPercent,
			"timestamp":       hb.Timestamp,
		})
		p.Expire(ctx, key, c.hbTTL)
		p.SAdd(ctx, aliveSetKey, hb.WorkerID)
		return nil
	})
	return err
}

// DeleteHeartbeat 删除 Worker 心跳（心跳超时清理 / Worker 优雅退出）。
func (c *Client) DeleteHeartbeat(ctx context.Context, workerID string) error {
	_, err := c.rdb.TxPipelined(ctx, func(p redis.Pipeliner) error {
		p.Del(ctx, fmt.Sprintf(heartbeatFmt, workerID))
		p.SRem(ctx, aliveSetKey, workerID)
		return nil
	})
	return err
}

// ListHeartbeats 读取所有仍在 TTL 内的 Worker 心跳；过期成员顺手从集合里清理。
func (c *Client) ListHeartbeats(ctx context.Context) ([]Heartbeat, error) {
	ids, err := c.rdb.SMembers(ctx, aliveSetKey).Result()
	if err != nil {
		return nil, err
	}
	if len(ids) == 0 {
		return nil, nil
	}
	out := make([]Heartbeat, 0, len(ids))
	for _, id := range ids {
		vals, err := c.rdb.HGetAll(ctx, fmt.Sprintf(heartbeatFmt, id)).Result()
		if err != nil {
			return nil, err
		}
		if len(vals) == 0 {
			_ = c.rdb.SRem(ctx, aliveSetKey, id).Err()
			continue
		}
		hb := Heartbeat{
			WorkerID:       vals["worker_id"],
			Host:           vals["host"],
			Addr:           vals["addr"],
			ActiveTasks:    atoi(vals["active_tasks"]),
			MaxConcurrency: atoi(vals["max_concurrency"]),
			CPUPercent:     atof(vals["cpu_percent"]),
			MemPercent:     atof(vals["mem_percent"]),
			Timestamp:      int64(atoi(vals["timestamp"])),
		}
		out = append(out, hb)
	}
	return out, nil
}

// LeaderInfo 是 Active Master 的发现信息。
type LeaderInfo struct {
	MasterID  string
	GrpcAddr  string
	HTTPAddr  string
	Token     int64
	Timestamp int64
}

// SetLeader 广播当前 Active Master 信息（供 Worker / Console 快速发现）。
func (c *Client) SetLeader(ctx context.Context, info LeaderInfo) error {
	_, err := c.rdb.TxPipelined(ctx, func(p redis.Pipeliner) error {
		p.HSet(ctx, leaderKey, map[string]any{
			"master_id": info.MasterID,
			"grpc_addr": info.GrpcAddr,
			"http_addr": info.HTTPAddr,
			"token":     info.Token,
			"timestamp": info.Timestamp,
		})
		p.Expire(ctx, leaderKey, c.leaderTTL)
		return nil
	})
	return err
}

// GetLeader 读取 Leader 广播；不存在返回 (nil, nil)。
func (c *Client) GetLeader(ctx context.Context) (*LeaderInfo, error) {
	vals, err := c.rdb.HGetAll(ctx, leaderKey).Result()
	if err != nil {
		return nil, err
	}
	if len(vals) == 0 {
		return nil, nil
	}
	return &LeaderInfo{
		MasterID:  vals["master_id"],
		GrpcAddr:  vals["grpc_addr"],
		HTTPAddr:  vals["http_addr"],
		Token:     int64(atoi(vals["token"])),
		Timestamp: int64(atoi(vals["timestamp"])),
	}, nil
}

// ClearLeader 仅当广播属于自己时才清除（避免旧 Master 误删新 Master 的广播）。
func (c *Client) ClearLeader(ctx context.Context, masterID string) error {
	cur, err := c.rdb.HGet(ctx, leaderKey, "master_id").Result()
	if err != nil && !errors.Is(err, redis.Nil) {
		return err
	}
	if cur == masterID {
		return c.rdb.Del(ctx, leaderKey).Err()
	}
	return nil
}

// AcquireExecKey 尝试占位 execution_id 幂等键（SETNX）。
// 返回 true 表示占位成功；false 表示键已存在（可能已有 Worker 执行过该 ExecutionID）。
func (c *Client) AcquireExecKey(ctx context.Context, execID string, ttl time.Duration) (bool, error) {
	if ttl <= 0 {
		ttl = 24 * time.Hour
	}
	return c.rdb.SetNX(ctx, idemKeyPrefix+execID, "1", ttl).Result()
}

// DeleteExecKey 删除 execution_id 幂等键（任务失败/超时后允许重试）。
func (c *Client) DeleteExecKey(ctx context.Context, execID string) error {
	return c.rdb.Del(ctx, idemKeyPrefix+execID).Err()
}

func atoi(s string) int {
	v, _ := strconv.Atoi(s)
	return v
}

func atof(s string) float64 {
	v, _ := strconv.ParseFloat(s, 64)
	return v
}
