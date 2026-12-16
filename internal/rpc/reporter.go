package rpc

import (
	"context"
	"log/slog"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	"miniflow/internal/cache"
	"miniflow/internal/rpc/pb"
)

// Reporter 是 Worker 侧的状态上报客户端。
//
// 上报语义是 at-least-once：Master 可能宕机/切主，Reporter 会按
// [Redis 广播的 Leader → 静态 Master 地址列表] 的顺序轮询重试，直到收到明确答复：
//   - Accepted 或 Terminal：上报已被服务端结算，停止重试；
//   - retryable=true：暂时失败（切主/内部错误），换地址重试；
//   - 其它（未接受且不可重试）：明确拒绝（状态冲突），停止重试。
type Reporter struct {
	masterAddrs []string
	cache       *cache.Client
	log         *slog.Logger

	mu          sync.Mutex
	conns       map[string]*grpc.ClientConn
	leaderHint  string
	callTimeout time.Duration
}

// NewReporter 创建 Reporter。masterAddrs 是配置里的全部 Master gRPC 地址（逗号分隔解析后的列表）。
func NewReporter(masterAddrs []string, c *cache.Client, log *slog.Logger) *Reporter {
	if log == nil {
		log = slog.Default()
	}
	return &Reporter{
		masterAddrs: masterAddrs,
		cache:       c,
		log:         log,
		conns:       make(map[string]*grpc.ClientConn),
		callTimeout: 3 * time.Second,
	}
}

func (r *Reporter) conn(addr string) (*grpc.ClientConn, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if c, ok := r.conns[addr]; ok {
		return c, nil
	}
	c, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return nil, err
	}
	r.conns[addr] = c
	return c, nil
}

func (r *Reporter) setHint(addr string) {
	r.mu.Lock()
	r.leaderHint = addr
	r.mu.Unlock()
}

// candidates 返回本轮尝试的地址顺序（去重）。
func (r *Reporter) candidates(ctx context.Context) []string {
	r.mu.Lock()
	hint := r.leaderHint
	r.mu.Unlock()

	seen := make(map[string]struct{})
	var out []string
	add := func(a string) {
		if a == "" {
			return
		}
		if _, ok := seen[a]; ok {
			return
		}
		seen[a] = struct{}{}
		out = append(out, a)
	}
	add(hint)
	if r.cache != nil {
		if li, err := r.cache.GetLeader(ctx); err == nil && li != nil {
			add(li.GrpcAddr)
			if li.GrpcAddr != "" && li.GrpcAddr != hint {
				r.setHint(li.GrpcAddr)
			}
		}
	}
	for _, a := range r.masterAddrs {
		add(a)
	}
	return out
}

// Report 同步重试上报，直到收到确定性答复或 ctx 取消。
func (r *Reporter) Report(ctx context.Context, req *pb.ReportTaskRequest) *pb.ReportTaskResponse {
	backoff := 300 * time.Millisecond
	const maxBackoff = 2 * time.Second
	for {
		if ctx.Err() != nil {
			return nil
		}
		addrs := r.candidates(ctx)
		for _, addr := range addrs {
			resp, err := r.call(ctx, addr, req)
			if err == nil {
				if resp.Accepted || resp.Terminal || !resp.Retryable {
					r.setHint(addr)
					return resp
				}
				// retryable：换下一个地址
				continue
			}
			// 未切主/连接失败：尝试向该地址询问它知道的 Leader 便于下一轮优先尝试
			if status.Code(err) == codes.FailedPrecondition {
				if hint := r.queryLeader(ctx, addr); hint != "" {
					r.setHint(hint)
				}
			}
		}
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(backoff):
		}
		if backoff < maxBackoff {
			backoff *= 2
			if backoff > maxBackoff {
				backoff = maxBackoff
			}
		}
	}
}

func (r *Reporter) call(ctx context.Context, addr string, req *pb.ReportTaskRequest) (*pb.ReportTaskResponse, error) {
	c, err := r.conn(addr)
	if err != nil {
		return nil, err
	}
	callCtx, cancel := context.WithTimeout(ctx, r.callTimeout)
	defer cancel()
	return pb.NewMasterServiceClient(c).ReportTask(callCtx, req)
}

func (r *Reporter) queryLeader(ctx context.Context, addr string) string {
	c, err := r.conn(addr)
	if err != nil {
		return ""
	}
	callCtx, cancel := context.WithTimeout(ctx, r.callTimeout)
	defer cancel()
	resp, err := pb.NewMasterServiceClient(c).GetLeader(callCtx, &pb.GetLeaderRequest{})
	if err != nil {
		return ""
	}
	return resp.GetLeaderGrpcAddr()
}

// Close 关闭所有连接。
func (r *Reporter) Close() {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, c := range r.conns {
		_ = c.Close()
	}
	r.conns = make(map[string]*grpc.ClientConn)
}
