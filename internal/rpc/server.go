package rpc

import (
	"context"
	"log/slog"
	"runtime/debug"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// NewServer 创建带日志与 panic 恢复的 gRPC Server。
func NewServer(log *slog.Logger) *grpc.Server {
	if log == nil {
		log = slog.Default()
	}
	return grpc.NewServer(grpc.UnaryInterceptor(func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (resp any, err error) {
		defer func() {
			if r := recover(); r != nil {
				log.Error("grpc handler panic", "method", info.FullMethod, "panic", r, "stack", string(debug.Stack()))
				err = status.Error(codes.Internal, "internal panic")
			}
		}()
		resp, err = handler(ctx, req)
		if err != nil {
			// 业务预期内的错误（如 not leader）只记 debug，避免刷屏
			if status.Code(err) == codes.FailedPrecondition || status.Code(err) == codes.Unavailable {
				log.Debug("grpc error", "method", info.FullMethod, "err", err)
			} else {
				log.Warn("grpc error", "method", info.FullMethod, "err", err)
			}
		}
		return resp, err
	}))
}
