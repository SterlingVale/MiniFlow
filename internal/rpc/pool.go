// Package rpc 包含 Master 侧调用 Worker 的客户端连接池、Worker 侧上报 Master 的
// Reporter，以及 gRPC 服务端公共辅助函数。
package rpc

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"miniflow/internal/rpc/pb"
)

// WorkerClientPool 按 Worker 地址复用 gRPC 连接（Master -> Worker）。
type WorkerClientPool struct {
	mu          sync.Mutex
	conns       map[string]*grpc.ClientConn
	dialTimeout time.Duration
	callTimeout time.Duration
	log         *slog.Logger
}

// NewWorkerClientPool 创建连接池。callTimeout 是单次 Dispatch/Cancel 的 RPC 超时。
func NewWorkerClientPool(callTimeout time.Duration, log *slog.Logger) *WorkerClientPool {
	if callTimeout <= 0 {
		callTimeout = 3 * time.Second
	}
	if log == nil {
		log = slog.Default()
	}
	return &WorkerClientPool{
		conns:       make(map[string]*grpc.ClientConn),
		dialTimeout: 5 * time.Second,
		callTimeout: callTimeout,
		log:         log,
	}
}

func (p *WorkerClientPool) conn(addr string) (*grpc.ClientConn, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if c, ok := p.conns[addr]; ok {
		return c, nil
	}
	// grpc.NewClient 是懒连接：不会阻塞在拨号上，首次 RPC 才建立连接。
	c, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return nil, fmt.Errorf("create grpc client for %s: %w", addr, err)
	}
	p.conns[addr] = c
	return c, nil
}

// Dispatch 向指定 Worker 下发任务。
func (p *WorkerClientPool) Dispatch(ctx context.Context, addr string, req *pb.DispatchRequest) (*pb.DispatchResponse, error) {
	if addr == "" {
		return nil, fmt.Errorf("worker address is empty")
	}
	c, err := p.conn(addr)
	if err != nil {
		return nil, err
	}
	callCtx, cancel := context.WithTimeout(ctx, p.callTimeout)
	defer cancel()
	return pb.NewWorkerServiceClient(c).Dispatch(callCtx, req)
}

// Cancel 通知指定 Worker 杀死正在执行的任务子进程组。
func (p *WorkerClientPool) Cancel(ctx context.Context, addr string, req *pb.CancelRequest) (*pb.CancelResponse, error) {
	if addr == "" {
		return nil, fmt.Errorf("worker address is empty")
	}
	c, err := p.conn(addr)
	if err != nil {
		return nil, err
	}
	callCtx, cancel := context.WithTimeout(ctx, p.callTimeout)
	defer cancel()
	return pb.NewWorkerServiceClient(c).Cancel(callCtx, req)
}

// Close 关闭所有连接。
func (p *WorkerClientPool) Close() {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, c := range p.conns {
		_ = c.Close()
	}
	p.conns = make(map[string]*grpc.ClientConn)
}
