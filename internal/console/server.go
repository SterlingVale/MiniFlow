// Package console 实现 Web 控制台的后端：静态前端资源 + REST API。
//
// 读路径直接查询 PostgreSQL（真相源）；写路径：
//   - job_def 的增删改直接写 PG（元数据，不属于 Master 的调度写路径）；
//   - 手动触发必须转发给当前 Active Master 的 /internal/trigger（实例创建是 Master 的
//     Fencing 保护写路径），Standby 会返回 503 并提示 Leader 地址，Console 自动重试。
package console

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/robfig/cron/v3"

	"miniflow/internal/cache"
	"miniflow/internal/master/dag"
	"miniflow/internal/master/scheduler"
	"miniflow/internal/store"
	"miniflow/web"
)

// Server 是控制台 HTTP 服务。
type Server struct {
	store       *store.Store
	cache       *cache.Client
	mastersHTTP []string // 配置里所有 Master 的 HTTP 地址 host:port
	log         *slog.Logger
	httpClient  *http.Client
	mux         *http.ServeMux
}

// New 创建控制台服务。
func New(st *store.Store, c *cache.Client, masterHTTPAddrs []string, log *slog.Logger) *Server {
	if log == nil {
		log = slog.Default()
	}
	s := &Server{
		store:       st,
		cache:       c,
		mastersHTTP: masterHTTPAddrs,
		log:         log.With("module", "console"),
		httpClient:  &http.Client{Timeout: 6 * time.Second},
		mux:         http.NewServeMux(),
	}
	s.routes()
	return s
}

// Handler 返回 HTTP handler。
func (s *Server) Handler() http.Handler { return s.mux }

func (s *Server) routes() {
	// 静态资源（web/static）
	sub, err := fs.Sub(web.Static, "static")
	if err != nil {
		panic(fmt.Sprintf("console: embedded web assets: %v", err))
	}
	fileServer := http.FileServer(http.FS(sub))
	s.mux.Handle("GET /", fileServer)

	s.mux.HandleFunc("GET /api/healthz", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, map[string]any{"status": "ok"})
	})
	s.mux.HandleFunc("GET /api/overview", s.handleOverview)
	s.mux.HandleFunc("GET /api/jobs", s.handleListJobs)
	s.mux.HandleFunc("POST /api/jobs", s.handleCreateJob)
	s.mux.HandleFunc("PUT /api/jobs/{id}", s.handleUpdateJob)
	s.mux.HandleFunc("DELETE /api/jobs/{id}", s.handleDeleteJob)
	s.mux.HandleFunc("POST /api/jobs/{id}/trigger", s.handleTriggerJob)
	s.mux.HandleFunc("GET /api/instances", s.handleListInstances)
	s.mux.HandleFunc("GET /api/instances/{id}", s.handleGetInstance)
	s.mux.HandleFunc("GET /api/executions/{execution_id}/logs", s.handleGetLogs)
	s.mux.HandleFunc("GET /api/workers", s.handleListWorkers)
}

// ---------------------------------------------------------------------------
// Overview
// ---------------------------------------------------------------------------

func (s *Server) handleOverview(w http.ResponseWriter, r *http.Request) {
	stats, err := s.store.GetOverview(r.Context())
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err.Error())
		return
	}
	var leader map[string]any
	if s.cache != nil {
		if li, err := s.cache.GetLeader(r.Context()); err == nil && li != nil && li.MasterID != "" {
			leader = map[string]any{
				"master_id":     li.MasterID,
				"grpc_addr":     li.GrpcAddr,
				"http_addr":     li.HTTPAddr,
				"fencing_token": li.Token,
				"updated_at":    time.UnixMilli(li.Timestamp).Format(time.RFC3339),
			}
		}
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"stats":  stats,
		"leader": leader,
	})
}

// ---------------------------------------------------------------------------
// Jobs
// ---------------------------------------------------------------------------

type jobRequest struct {
	Name           string          `json:"name"`
	CronExpr       string          `json:"cron_expr"`
	DAGJSON        json.RawMessage `json:"dag_json"`
	RetryLimit     int             `json:"retry_limit"`
	TimeoutSeconds int             `json:"timeout_seconds"`
	Enabled        *bool           `json:"enabled"`
}

// validateJobRequest 校验并规范化任务定义。返回 (name, cronPtr, canonicalDAG, retryLimit, timeout, enabled, error)。
func validateJobRequest(req *jobRequest, defaultEnabled bool) (string, *string, json.RawMessage, int, int, bool, error) {
	name := strings.TrimSpace(req.Name)
	if name == "" {
		return "", nil, nil, 0, 0, false, errors.New("任务名称不能为空")
	}
	if len(name) > 128 {
		return "", nil, nil, 0, 0, false, errors.New("任务名称不能超过 128 字符")
	}
	var cronPtr *string
	if expr := strings.TrimSpace(req.CronExpr); expr != "" {
		if _, err := cron.ParseStandard(expr); err != nil {
			return "", nil, nil, 0, 0, false, fmt.Errorf("cron 表达式非法（需要 5 段标准格式，如 */5 * * * *）: %v", err)
		}
		cronPtr = &expr
	}
	if len(req.DAGJSON) == 0 {
		return "", nil, nil, 0, 0, false, errors.New("dag_json 不能为空")
	}
	// 解析 + 校验（含 Kahn 环检测）
	g, err := dag.Parse(req.DAGJSON)
	if err != nil {
		return "", nil, nil, 0, 0, false, err
	}
	canonical, err := json.Marshal(g.Spec)
	if err != nil {
		return "", nil, nil, 0, 0, false, err
	}
	if req.RetryLimit < 0 || req.RetryLimit > 100 {
		return "", nil, nil, 0, 0, false, errors.New("retry_limit 必须在 0-100 之间")
	}
	timeout := req.TimeoutSeconds
	if timeout == 0 {
		timeout = 300
	}
	if timeout < 1 || timeout > 7*24*3600 {
		return "", nil, nil, 0, 0, false, errors.New("timeout_seconds 必须在 1-604800 之间")
	}
	enabled := defaultEnabled
	if req.Enabled != nil {
		enabled = *req.Enabled
	}
	return name, cronPtr, canonical, req.RetryLimit, timeout, enabled, nil
}

func (s *Server) handleListJobs(w http.ResponseWriter, r *http.Request) {
	jobs, err := s.store.ListJobs(r.Context())
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"jobs": jobs})
}

func (s *Server) handleCreateJob(w http.ResponseWriter, r *http.Request) {
	var req jobRequest
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 2<<20)).Decode(&req); err != nil {
		writeErr(w, http.StatusBadRequest, "JSON 解析失败: "+err.Error())
		return
	}
	name, cronPtr, canonical, retryLimit, timeout, enabled, err := validateJobRequest(&req, true)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	job, err := s.store.CreateJob(r.Context(), &store.JobDef{
		Name:           name,
		CronExpr:       cronPtr,
		DAGJSON:        canonical,
		RetryLimit:     retryLimit,
		TimeoutSeconds: timeout,
		Enabled:        enabled,
	})
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusCreated, job)
}

func (s *Server) handleUpdateJob(w http.ResponseWriter, r *http.Request) {
	id, err := strconv.ParseInt(r.PathValue("id"), 10, 64)
	if err != nil || id <= 0 {
		writeErr(w, http.StatusBadRequest, "非法任务 id")
		return
	}
	existing, err := s.store.GetJob(r.Context(), id)
	if errors.Is(err, store.ErrNotFound) {
		writeErr(w, http.StatusNotFound, "任务不存在")
		return
	}
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err.Error())
		return
	}
	var req jobRequest
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 2<<20)).Decode(&req); err != nil {
		writeErr(w, http.StatusBadRequest, "JSON 解析失败: "+err.Error())
		return
	}
	name, cronPtr, canonical, retryLimit, timeout, enabled, err := validateJobRequest(&req, existing.Enabled)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	updated, err := s.store.UpdateJob(r.Context(), &store.JobDef{
		ID:             id,
		Name:           name,
		CronExpr:       cronPtr,
		DAGJSON:        canonical,
		RetryLimit:     retryLimit,
		TimeoutSeconds: timeout,
		Enabled:        enabled,
	})
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, updated)
}

func (s *Server) handleDeleteJob(w http.ResponseWriter, r *http.Request) {
	id, err := strconv.ParseInt(r.PathValue("id"), 10, 64)
	if err != nil || id <= 0 {
		writeErr(w, http.StatusBadRequest, "非法任务 id")
		return
	}
	err = s.store.DeleteJob(r.Context(), id)
	if errors.Is(err, store.ErrJobHasInstances) {
		writeErr(w, http.StatusConflict, "该任务已有历史实例，不能删除；请改为禁用")
		return
	}
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"deleted": id})
}

// handleTriggerJob 把手动触发请求转发给当前 Active Master 的 /internal/trigger。
// 候选地址顺序：Redis 广播的 Leader → 配置的 Master 列表 → 503 响应头 X-Leader-Addr 提示。
func (s *Server) handleTriggerJob(w http.ResponseWriter, r *http.Request) {
	id, err := strconv.ParseInt(r.PathValue("id"), 10, 64)
	if err != nil || id <= 0 {
		writeErr(w, http.StatusBadRequest, "非法任务 id")
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 15*time.Second)
	defer cancel()

	var candidates []string
	seen := map[string]struct{}{}
	add := func(a string) {
		a = strings.TrimPrefix(strings.TrimPrefix(strings.TrimSpace(a), "http://"), "https://")
		a = strings.TrimSuffix(a, "/")
		if a == "" {
			return
		}
		if _, ok := seen[a]; ok {
			return
		}
		seen[a] = struct{}{}
		candidates = append(candidates, a)
	}
	if s.cache != nil {
		if li, err := s.cache.GetLeader(ctx); err == nil && li != nil {
			add(li.HTTPAddr)
		}
	}
	for _, a := range s.mastersHTTP {
		add(a)
	}

	body, _ := json.Marshal(map[string]any{"job_id": id, "trigger_type": "MANUAL"})
	var lastErr string
	for attempt := 0; attempt < 2; attempt++ {
		for _, addr := range candidates {
			req, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://"+addr+"/internal/trigger", bytes.NewReader(body))
			if err != nil {
				continue
			}
			req.Header.Set("Content-Type", "application/json")
			resp, err := s.httpClient.Do(req)
			if err != nil {
				lastErr = fmt.Sprintf("%s: %v", addr, err)
				continue
			}
			respBody, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
			resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				var out map[string]any
				if err := json.Unmarshal(respBody, &out); err == nil {
					writeJSON(w, http.StatusOK, out)
					return
				}
				writeJSON(w, http.StatusOK, map[string]any{"raw": string(respBody)})
				return
			}
			// Standby 返回 503：可能带 X-Leader-Addr 提示，把提示地址加入候选尾部
			if hint := resp.Header.Get("X-Leader-Addr"); hint != "" {
				before := len(candidates)
				add(hint)
				_ = before
			}
			lastErr = fmt.Sprintf("%s: HTTP %d %s", addr, resp.StatusCode, strings.TrimSpace(string(respBody)))
			// 4xx 是业务错误（任务不存在/被禁用/DAG 非法），直接返回，不必换 Master
			if resp.StatusCode >= 400 && resp.StatusCode < 500 {
				writeJSON(w, resp.StatusCode, map[string]any{"error": parseErr(respBody, lastErr)})
				return
			}
		}
		if len(candidates) == 0 {
			break
		}
		select {
		case <-ctx.Done():
			writeErr(w, http.StatusGatewayTimeout, "trigger timed out")
			return
		case <-time.After(150 * time.Millisecond):
		}
	}
	writeJSON(w, http.StatusServiceUnavailable, map[string]any{"error": "no active master available: " + lastErr})
}

func parseErr(body []byte, fallback string) string {
	var m map[string]any
	if err := json.Unmarshal(body, &m); err == nil {
		if s, ok := m["error"].(string); ok && s != "" {
			return s
		}
	}
	return fallback
}

// ---------------------------------------------------------------------------
// Instances / logs / workers
// ---------------------------------------------------------------------------

func (s *Server) handleListInstances(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	jobID, _ := strconv.ParseInt(q.Get("job_id"), 10, 64)
	status := strings.ToUpper(strings.TrimSpace(q.Get("status")))
	limit, _ := strconv.Atoi(q.Get("limit"))
	offset, _ := strconv.Atoi(q.Get("offset"))
	items, err := s.store.ListInstances(r.Context(), jobID, status, limit, offset)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"instances": items})
}

func (s *Server) handleGetInstance(w http.ResponseWriter, r *http.Request) {
	id, err := strconv.ParseInt(r.PathValue("id"), 10, 64)
	if err != nil || id <= 0 {
		writeErr(w, http.StatusBadRequest, "非法实例 id")
		return
	}
	inst, err := s.store.GetInstance(r.Context(), id)
	if errors.Is(err, store.ErrNotFound) {
		writeErr(w, http.StatusNotFound, "实例不存在")
		return
	}
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err.Error())
		return
	}
	edges, err := s.store.ListEdges(r.Context(), id)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err.Error())
		return
	}
	tasks, err := s.store.ListTasksByInstance(r.Context(), id)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"instance": inst,
		"edges":    edges,
		"tasks":    tasks,
	})
}

func (s *Server) handleGetLogs(w http.ResponseWriter, r *http.Request) {
	execID, err := uuid.Parse(r.PathValue("execution_id"))
	if err != nil {
		writeErr(w, http.StatusBadRequest, "非法 execution_id")
		return
	}
	logs, err := s.store.ListTaskLogs(r.Context(), execID)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err.Error())
		return
	}
	task, _ := s.store.GetTaskByExecID(r.Context(), execID)
	writeJSON(w, http.StatusOK, map[string]any{
		"execution_id": execID.String(),
		"task":         task,
		"logs":         logs,
	})
}

func (s *Server) handleListWorkers(w http.ResponseWriter, r *http.Request) {
	workers, err := s.store.ListWorkers(r.Context())
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err.Error())
		return
	}
	now := time.Now()
	type workerView struct {
		store.Worker
		HeartbeatAgeSeconds *float64 `json:"heartbeat_age_seconds"`
	}
	out := make([]workerView, 0, len(workers))
	for _, wk := range workers {
		v := workerView{Worker: wk}
		if wk.LastHeartbeat != nil {
			age := now.Sub(*wk.LastHeartbeat).Seconds()
			if age < 0 {
				age = 0
			}
			v.HeartbeatAgeSeconds = &age
		}
		out = append(out, v)
	}
	writeJSON(w, http.StatusOK, map[string]any{"workers": out})
}

// ---------------------------------------------------------------------------
// helpers
// ---------------------------------------------------------------------------

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

func writeErr(w http.ResponseWriter, code int, msg string) {
	writeJSON(w, code, map[string]any{"error": msg})
}

// 确保 scheduler 包被引用（console 的错误语义与 scheduler 保持一致）。
var _ = scheduler.ErrJobDisabled
