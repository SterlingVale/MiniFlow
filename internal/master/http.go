package master

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"time"

	"miniflow/internal/master/scheduler"
	"miniflow/internal/store"
)

// httpHandler 构建 Master 的 HTTP 管理接口：
//
//	GET  /healthz           进程存活
//	GET  /readyz            当前是否 Active（200/503）
//	GET  /metrics           Prometheus 指标
//	GET  /internal/leader   返回本节点选主状态 + 已知 Leader 地址
//	POST /internal/trigger  由 Console 调用的内部触发入口（仅 Active 处理）
func (r *Runtime) httpHandler() http.Handler {
	mux := http.NewServeMux()

	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, map[string]any{"status": "ok", "master_id": r.cfg.MasterID})
	})

	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, _ *http.Request) {
		if !r.IsLeader() {
			writeJSON(w, http.StatusServiceUnavailable, map[string]any{"status": "standby", "master_id": r.cfg.MasterID})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{
			"status": "active", "master_id": r.cfg.MasterID, "fencing_token": r.Token(),
		})
	})

	mux.Handle("GET /metrics", r.metrics.Handler())

	mux.HandleFunc("GET /internal/leader", func(w http.ResponseWriter, req *http.Request) {
		resp := map[string]any{
			"is_leader":     r.IsLeader(),
			"master_id":     r.cfg.MasterID,
			"fencing_token": r.Token(),
			"grpc_addr":     r.cfg.GrpcAdvertise,
			"http_addr":     r.cfg.HTTPAdvertise,
		}
		if !r.IsLeader() {
			if li, err := r.cache.GetLeader(req.Context()); err == nil && li != nil {
				resp["leader_grpc_addr"] = li.GrpcAddr
				resp["leader_http_addr"] = li.HTTPAddr
			}
		}
		writeJSON(w, http.StatusOK, resp)
	})

	mux.HandleFunc("POST /internal/trigger", r.handleTrigger)

	return mux
}

type triggerRequest struct {
	JobID       int64  `json:"job_id"`
	TriggerType string `json:"trigger_type"`
}

func (r *Runtime) handleTrigger(w http.ResponseWriter, req *http.Request) {
	ts := r.currentTerm()
	if ts == nil {
		// 告诉 Console 当前 Leader 是谁（如果 Redis 里广播过）
		if li, err := r.cache.GetLeader(req.Context()); err == nil && li != nil && li.HTTPAddr != "" && li.MasterID != r.cfg.MasterID {
			w.Header().Set("X-Leader-Addr", li.HTTPAddr)
		}
		if li, err := r.cache.GetLeader(req.Context()); err == nil && li != nil && li.HTTPAddr != "" && li.MasterID == r.cfg.MasterID {
			// 自己的广播还没过期但已经不是 Leader：忽略，避免误导 Console
		}
		writeJSON(w, http.StatusServiceUnavailable, map[string]any{"error": "not leader", "master_id": r.cfg.MasterID})
		return
	}

	var body triggerRequest
	if err := json.NewDecoder(http.MaxBytesReader(w, req.Body, 1<<20)).Decode(&body); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": "invalid json body: " + err.Error()})
		return
	}
	if body.JobID <= 0 {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": "job_id is required"})
		return
	}
	triggerType := strings.ToUpper(strings.TrimSpace(body.TriggerType))
	if triggerType == "" {
		triggerType = "MANUAL"
	}

	callCtx, cancel := context.WithTimeout(ts.ctx, 15*time.Second)
	defer cancel()
	instanceID, err := ts.sched.TriggerJob(callCtx, body.JobID, triggerType)
	if err != nil {
		switch {
		case errors.Is(err, store.ErrNotFound):
			writeJSON(w, http.StatusNotFound, map[string]any{"error": "job not found"})
		case errors.Is(err, scheduler.ErrJobDisabled):
			writeJSON(w, http.StatusConflict, map[string]any{"error": "job is disabled"})
		case errors.Is(err, scheduler.ErrNotLeader):
			writeJSON(w, http.StatusServiceUnavailable, map[string]any{"error": "not leader"})
		default:
			r.log.Warn("trigger job failed", "job_id", body.JobID, "err", err)
			writeJSON(w, http.StatusInternalServerError, map[string]any{"error": err.Error()})
		}
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"instance_id": instanceID, "job_id": body.JobID})
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}
