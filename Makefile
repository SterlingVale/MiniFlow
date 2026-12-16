# MiniFlow Makefile — 本地开发 / 测试 / Docker 部署快捷入口
SHELL := /bin/bash
GO ?= go
BIN_DIR := bin
PKGS := ./...
IMAGE ?= miniflow:latest

.PHONY: help build test test-unit test-integration fmt vet proto docker-build up down logs ps bench clean

help: ## 显示可用命令
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[36m%-18s\033[0m %s\n", $$1, $$2}'

build: ## 编译 master / worker / console / bench 到 bin/
	@mkdir -p $(BIN_DIR)
	$(GO) build -o $(BIN_DIR)/master  ./cmd/master
	$(GO) build -o $(BIN_DIR)/worker  ./cmd/worker
	$(GO) build -o $(BIN_DIR)/console ./cmd/console
	$(GO) build -o $(BIN_DIR)/bench   ./cmd/bench
	@echo "built: $(BIN_DIR)/{master,worker,console,bench}"

test: ## 运行全部测试（未设置 MINIFLOW_TEST_PG_DSN / MINIFLOW_TEST_REDIS_ADDR 时集成测试自动跳过）
	$(GO) test -count=1 $(PKGS)

test-unit: ## 仅运行单元测试（不依赖 PostgreSQL / Redis）
	$(GO) test -count=1 ./internal/master/dag/... ./internal/master/scheduler/... ./internal/worker/runner/...

test-integration: ## 运行集成 + 端到端测试（需先导出测试用 PG/Redis 环境变量，见 docs/testing.md）
	@test -n "$(MINIFLOW_TEST_PG_DSN)" || (echo "MINIFLOW_TEST_PG_DSN is required"; exit 1)
	@test -n "$(MINIFLOW_TEST_REDIS_ADDR)" || (echo "MINIFLOW_TEST_REDIS_ADDR is required"; exit 1)
	$(GO) test -count=1 -v $(PKGS) -run 'Test(Store|E2E)'

fmt: ## 格式化代码
	gofmt -w .

vet: ## 静态检查
	$(GO) vet $(PKGS)

proto: ## 重新生成 gRPC 代码（需要 protoc + protoc-gen-go + protoc-gen-go-grpc）
	protoc -I api/proto \
		--go_out=. --go_opt=module=miniflow \
		--go-grpc_out=. --go-grpc_opt=module=miniflow \
		api/proto/miniflow/v1/miniflow.proto

docker-build: ## 构建 Docker 镜像
	docker build -t $(IMAGE) .

up: ## 启动整套 Docker Compose 栈（PostgreSQL/Redis/2 Master/3 Worker/Console/Prometheus/Grafana）
	docker compose up -d --build
	@echo "Console:    http://localhost:8080"
	@echo "Grafana:    http://localhost:3000 (admin / miniflow)"
	@echo "Prometheus: http://localhost:19090"

down: ## 停止并移除容器（保留数据卷）
	docker compose down

logs: ## 跟踪核心服务日志
	docker compose logs -f --tail=100 master1 master2 worker1 console

ps: ## 查看服务状态
	docker compose ps

bench: ## 在容器内运行压测（100 节点/实例 × 10 实例，8 并发触发）
	docker compose run --rm --no-deps \
		-e CONSOLE_URL=http://console:8080 \
		-e METRICS_URL=http://master1:8081/metrics \
		-e BENCH_NODES=100 -e BENCH_INSTANCES=10 -e BENCH_CONCURRENCY=8 \
		console /app/bench

clean: ## 清理本地构建产物
	rm -rf $(BIN_DIR) coverage.out