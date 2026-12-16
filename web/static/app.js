/* MiniFlow Console - 无构建依赖的单页应用（原生 JS + SVG DAG 渲染） */
(function () {
  'use strict';

  const $ = (sel, root) => (root || document).querySelector(sel);
  const esc = (s) => String(s == null ? '' : s).replace(/[&<>"']/g, (c) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));
  const trunc = (s, n) => { s = String(s == null ? '' : s); return s.length > n ? s.slice(0, n - 1) + '…' : s; };

  const STATUS_TEXT = {
    PENDING: '等待中', DISPATCHED: '已下发', RUNNING: '运行中', SUCCESS: '成功',
    FAILED: '失败', TIMEOUT: '超时', CANCELLED: '已取消', ALIVE: '在线', DEAD: '离线',
  };
  const TRIGGER_TEXT = { MANUAL: '手动', CRON: '定时' };

  const state = {
    view: 'overview',
    overview: null,
    leader: null,
    jobs: [],
    instances: [],
    instanceDetail: null,
    workers: [],
    editing: null,
    selectedExec: null,
    logs: {},
    filterStatus: '',
    filterJob: '',
    loading: false,
  };

  // ---------------------------------------------------------------------
  // API helpers
  // ---------------------------------------------------------------------
  async function api(method, path, body) {
    const opt = { method: method, headers: {} };
    if (body !== undefined) {
      opt.headers['Content-Type'] = 'application/json';
      opt.body = JSON.stringify(body);
    }
    const resp = await fetch(path, opt);
    let data = null;
    try { data = await resp.json(); } catch (e) { data = { error: 'invalid JSON response' }; }
    if (!resp.ok) throw new Error((data && data.error) || ('HTTP ' + resp.status));
    return data;
  }

  let toastTimer = null;
  function toast(msg, isErr) {
    const el = $('#toast');
    el.textContent = msg;
    el.className = 'toast show' + (isErr ? ' err' : '');
    clearTimeout(toastTimer);
    toastTimer = setTimeout(() => { el.className = 'toast'; }, 3200);
  }

  function fmtTime(s) {
    if (!s) return '-';
    const d = new Date(s);
    if (isNaN(d.getTime())) return '-';
    const p = (n) => String(n).padStart(2, '0');
    return d.getFullYear() + '-' + p(d.getMonth() + 1) + '-' + p(d.getDate()) + ' ' + p(d.getHours()) + ':' + p(d.getMinutes()) + ':' + p(d.getSeconds());
  }
  function fmtDur(a, b) {
    if (!a) return '-';
    const start = new Date(a).getTime();
    const end = b ? new Date(b).getTime() : Date.now();
    let ms = end - start;
    if (isNaN(ms) || ms < 0) return '-';
    if (ms < 1000) return ms + ' ms';
    const s = ms / 1000;
    if (s < 60) return s.toFixed(1) + ' s';
    const m = Math.floor(s / 60);
    if (m < 60) return m + ' 分 ' + Math.round(s % 60) + ' 秒';
    return Math.floor(m / 60) + ' 小时 ' + (m % 60) + ' 分';
  }
  function badge(st) {
    return '<span class="badge b-' + esc(String(st || '').toLowerCase()) + '">' + esc(STATUS_TEXT[st] || st) + '</span>';
  }

  // ---------------------------------------------------------------------
  // DAG layout & SVG rendering
  // ---------------------------------------------------------------------
  function layoutDag(nodes, edges) {
    const names = [];
    const nameSet = new Set();
    nodes.forEach((n) => { if (n.name && !nameSet.has(n.name)) { nameSet.add(n.name); names.push(n.name); } });
    const indeg = {}, adj = {};
    names.forEach((n) => { indeg[n] = 0; adj[n] = []; });
    (edges || []).forEach((e) => {
      if (nameSet.has(e.from) && nameSet.has(e.to) && e.from !== e.to) { adj[e.from].push(e.to); indeg[e.to]++; }
    });
    const layer = {};
    const queue = names.filter((n) => indeg[n] === 0).sort();
    queue.forEach((n) => { layer[n] = 0; });
    const deg = Object.assign({}, indeg);
    let head = 0;
    while (head < queue.length) {
      const cur = queue[head++];
      (adj[cur] || []).forEach((c) => {
        layer[c] = Math.max(layer[c] || 0, (layer[cur] || 0) + 1);
        deg[c]--;
        if (deg[c] === 0) queue.push(c);
      });
    }
    names.forEach((n) => { if (layer[n] === undefined) layer[n] = 0; });

    const byLayer = {};
    names.forEach((n) => { (byLayer[layer[n]] = byLayer[layer[n]] || []).push(n); });
    Object.keys(byLayer).forEach((k) => byLayer[k].sort());

    const NW = 168, NH = 54, GX = 72, GY = 34, PAD = 22;
    const layers = Object.keys(byLayer).map(Number);
    const maxLayer = layers.length ? Math.max.apply(null, layers) : 0;
    const maxRows = Math.max.apply(null, Object.keys(byLayer).map((k) => byLayer[k].length).concat([1]));
    const width = PAD * 2 + (maxLayer + 1) * NW + maxLayer * GX;
    const height = PAD * 2 + maxRows * NH + Math.max(0, maxRows - 1) * GY;
    const pos = {};
    layers.forEach((l) => {
      const arr = byLayer[l];
      const colH = arr.length * NH + (arr.length - 1) * GY;
      const y0 = PAD + (height - PAD * 2 - colH) / 2;
      arr.forEach((n, i) => { pos[n] = { x: PAD + l * (NW + GX), y: y0 + i * (NH + GY), layer: l }; });
    });
    return { pos: pos, width: width, height: height, names: names };
  }

  function dagSvg(nodes, edges, statusMap, selected) {
    if (!nodes || nodes.length === 0) return '<div class="empty">暂无节点</div>';
    const L = layoutDag(nodes, edges);
    const NW = 168, NH = 54;
    const defs = '<defs>' +
      '<marker id="arrow" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="7" markerHeight="7" orient="auto-start-reverse"><path d="M 0 0 L 10 5 L 0 10 z" fill="#5b6b8c"/></marker>' +
      '<marker id="arrow-active" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="7" markerHeight="7" orient="auto-start-reverse"><path d="M 0 0 L 10 5 L 0 10 z" fill="#22c55e"/></marker>' +
      '</defs>';
    let ed = '';
    (edges || []).forEach((e) => {
      const a = L.pos[e.from], b = L.pos[e.to];
      if (!a || !b) return;
      const x1 = a.x + NW, y1 = a.y + NH / 2, x2 = b.x, y2 = b.y + NH / 2;
      const mx = (x1 + x2) / 2;
      const done = statusMap && statusMap[e.from] === 'SUCCESS';
      ed += '<path class="edge' + (done ? ' edge-done' : '') + '" marker-end="url(#' + (done ? 'arrow-active' : 'arrow') + ')" d="M ' + x1 + ' ' + y1 + ' C ' + mx + ' ' + y1 + ', ' + mx + ' ' + y2 + ', ' + x2 + ' ' + y2 + '"/>';
    });
    let nd = '';
    nodes.forEach((n) => {
      const p = L.pos[n.name];
      if (!p) return;
      const st = statusMap ? (statusMap[n.name] || 'PENDING') : 'def';
      const sel = selected === n.name ? ' selected' : '';
      nd += '<g class="node node-' + esc(String(st).toLowerCase()) + sel + '" data-action="dag-node" data-name="' + esc(n.name) + '" transform="translate(' + p.x + ',' + p.y + ')">' +
        '<rect width="' + NW + '" height="' + NH + '" rx="10"/>' +
        '<text x="14" y="22" class="node-title">' + esc(trunc(n.name, 19)) + '</text>' +
        '<text x="14" y="40" class="node-sub">' + esc(trunc(n.command || '', 23)) + '</text>' +
        (statusMap ? '<text x="' + (NW - 12) + '" y="22" text-anchor="end" class="node-status">' + esc(STATUS_TEXT[st] || st) + '</text>' : '') +
        '</g>';
    });
    return '<svg class="dag" viewBox="0 0 ' + L.width + ' ' + L.height + '" width="' + L.width + '" height="' + L.height + '">' + defs + ed + nd + '</svg>';
  }

  // ---------------------------------------------------------------------
  // Data loading
  // ---------------------------------------------------------------------
  async function loadOverview() {
    const d = await api('GET', '/api/overview');
    state.overview = d.stats;
    state.leader = d.leader;
    updateLeaderPill();
  }
  function updateLeaderPill() {
    const el = $('#leader-pill');
    if (!el) return;
    if (state.leader && state.leader.master_id) {
      el.className = 'leader-pill ok';
      el.title = 'Active Master: ' + state.leader.master_id + ' (' + state.leader.grpc_addr + ', ' + state.leader.http_addr + ')';
      el.innerHTML = '<span class="dot"></span>Leader: ' + esc(state.leader.master_id) + ' · ' + esc(state.leader.grpc_addr) + ' · token ' + esc(state.leader.fencing_token);
    } else {
      el.className = 'leader-pill';
      el.title = '当前没有检测到 Active Master（可能正在选主或集群不可用）';
      el.innerHTML = '<span class="dot"></span>Leader: 未知';
    }
  }
  async function loadJobs() { state.jobs = (await api('GET', '/api/jobs')).jobs || []; }
  async function loadInstances() {
    const q = new URLSearchParams();
    if (state.filterStatus) q.set('status', state.filterStatus);
    if (state.filterJob) q.set('job_id', state.filterJob);
    q.set('limit', '100');
    const d = await api('GET', '/api/instances?' + q.toString());
    state.instances = d.instances || [];
  }
  async function loadInstanceDetail(id) { state.instanceDetail = await api('GET', '/api/instances/' + id); }
  async function loadWorkers() { state.workers = (await api('GET', '/api/workers')).workers || []; }
  async function loadLogs(execId) {
    try {
      state.logs[execId] = await api('GET', '/api/executions/' + execId + '/logs');
    } catch (e) {
      state.logs[execId] = { error: e.message, logs: [] };
    }
  }

  // ---------------------------------------------------------------------
  // Views
  // ---------------------------------------------------------------------
  function viewOverview() {
    const s = state.overview || {};
    const ld = state.leader;
    const cards = [
      ['任务定义', s.jobs_total || 0, '启用 ' + (s.jobs_enabled || 0) + ' 个', 'accent'],
      ['运行中实例', s.instances_running || 0, '实例总数 ' + (s.instances_total || 0), 'amber'],
      ['在线 Worker', (s.workers_alive || 0) + ' / ' + (s.workers_total || 0), '心跳存活的执行节点', 'green'],
      ['等待中任务', s.tasks_pending || 0, '已入队或待调度', ''],
      ['运行中任务', s.tasks_running || 0, '已派发给 Worker', ''],
      ['成功任务', s.tasks_success || 0, '累计 SUCCESS', 'green'],
      ['失败任务', s.tasks_failed || 0, 'FAILED / TIMEOUT', 'red'],
    ];
    let html = '<h2 class="page-title">集群概览</h2><div class="cards">';
    cards.forEach((c) => {
      html += '<div class="card ' + c[3] + '"><div class="label">' + esc(c[0]) + '</div><div class="value">' + esc(c[1]) + '</div><div class="hint">' + esc(c[2]) + '</div></div>';
    });
    html += '</div>';

    html += '<div class="panel"><h3 class="section-title">当前 Active Master（Leader）</h3>';
    if (ld && ld.master_id) {
      html += '<dl class="kv">' +
        '<dt>Master ID</dt><dd class="mono">' + esc(ld.master_id) + '</dd>' +
        '<dt>gRPC 地址</dt><dd class="mono">' + esc(ld.grpc_addr || '-') + '</dd>' +
        '<dt>HTTP 地址</dt><dd class="mono">' + esc(ld.http_addr || '-') + '</dd>' +
        '<dt>Fencing Token</dt><dd class="mono">' + esc(ld.fencing_token || '-') + '</dd>' +
        '<dt>选举锁 ID</dt><dd class="mono">' + esc(ld.lock_id || '-') + '</dd>' +
        '<dt>广播时间</dt><dd>' + esc(fmtTime(ld.updated_at)) + '</dd>' +
        '</dl>';
    } else {
      html += '<div class="empty">当前未发现 Active Master。请确认 Master 节点与 PostgreSQL 已启动（Standby 每 1 秒重试选主）。</div>';
    }
    html += '</div>';

    html += '<div class="panel"><h3 class="section-title">架构说明</h3><div class="muted" style="font-size:13px;line-height:1.8">' +
      'PostgreSQL 是唯一真相源；Redis 仅承载 Worker 心跳、负载缓存与 Leader 广播（可随时丢失/重建）。' +
      'Master 通过 PostgreSQL Advisory Lock 选主，所有调度写路径携带 Fencing Token（单调递增），旧 Leader 的网络分区写入会被数据库拒绝。' +
      '任务采用至少一次投递 + ExecutionID 唯一约束 + 状态机 CAS，保证重复上报不会产生重复副作用。' +
      '</div></div>';
    return html;
  }

  function statusBadge(st) { return badge(st); }

  function viewJobs() {
    let html = '<div class="between mb14"><h2 class="page-title" style="margin:0">任务定义</h2>' +
      '<div class="flex"><button class="btn ghost" data-action="refresh-jobs">刷新</button>' +
      '<button class="btn" data-action="new-job">+ 新建任务</button></div></div>';
    if (state.editing) html += viewJobEditor();
    if (state.jobs.length === 0) {
      html += '<div class="panel"><div class="empty">还没有任务定义。点击「新建任务」创建第一个 DAG 作业，或查看文档 docs/api.md 通过 REST API 创建。</div></div>';
    } else {
      html += '<div class="panel"><table class="table"><thead><tr>' +
        '<th>ID</th><th>名称</th><th>Cron</th><th>节点/依赖</th><th>重试</th><th>超时</th><th>状态</th><th>更新时间</th><th style="text-align:right">操作</th>' +
        '</tr></thead><tbody>';
      state.jobs.forEach((j) => {
        let dagInfo = '-';
        try {
          const spec = JSON.parse(j.dag_json);
          dagInfo = (spec.nodes || []).length + ' 节点 / ' + (spec.edges || []).length + ' 依赖';
        } catch (e) { dagInfo = 'DAG 异常'; }
        html += '<tr>' +
          '<td class="mono">#' + j.id + '</td>' +
          '<td><strong>' + esc(j.name) + '</strong></td>' +
          '<td class="mono">' + (j.cron_expr ? esc(j.cron_expr) : '<span class="muted">仅手动</span>') + '</td>' +
          '<td>' + esc(dagInfo) + '</td>' +
          '<td>' + esc(j.retry_limit) + '</td>' +
          '<td>' + esc(j.timeout_seconds) + ' s</td>' +
          '<td>' + (j.enabled ? '<span class="badge b-success">启用</span>' : '<span class="badge b-cancelled">禁用</span>') + '</td>' +
          '<td class="nowrap muted">' + esc(fmtTime(j.updated_at)) + '</td>' +
          '<td class="nowrap" style="text-align:right">' +
            '<button class="btn small" data-action="trigger-job" data-id="' + j.id + '">触发</button> ' +
            '<button class="btn small ghost" data-action="edit-job" data-id="' + j.id + '">编辑</button> ' +
            '<button class="btn small ghost" data-action="toggle-job" data-id="' + j.id + '">' + (j.enabled ? '禁用' : '启用') + '</button> ' +
            '<button class="btn small danger" data-action="delete-job" data-id="' + j.id + '">删除</button>' +
          '</td></tr>';
      });
      html += '</tbody></table></div>';
    }
    return html;
  }

  function editorNodes() {
    return state.editing.nodes.map((n) => ({
      name: (n.name || '').trim(),
      command: (n.command || '').trim(),
    }));
  }
  function editorEdges() {
    return state.editing.edges
      .map((e) => ({ from: e.from, to: e.to }))
      .filter((e) => e.from && e.to);
  }
  function updateEditorPreview() {
    const el = $('#dag-preview');
    if (!el || !state.editing) return;
    el.innerHTML = dagSvg(editorNodes(), editorEdges(), null, null);
  }

  function viewJobEditor() {
    const e = state.editing;
    const nodeNames = e.nodes.map((n) => (n.name || '').trim()).filter(Boolean);
    let html = '<div class="panel" style="border-color: var(--accent)">' +
      '<div class="between mb14"><h3 class="section-title" style="margin:0">' + (e.id ? '编辑任务 #' + e.id : '新建任务') + '</h3>' +
      '<div class="flex"><button class="btn ghost" data-action="cancel-edit">取消</button>' +
      '<button class="btn" data-action="save-job">保存任务</button></div></div>';

    html += '<div class="form-row">' +
      '<label class="field">任务名称<input class="input" data-model="job" data-field="name" value="' + esc(e.name) + '" placeholder="例如：每日数据清洗"/></label>' +
      '<label class="field">Cron 表达式（5 段，留空表示仅手动触发）<input class="input mono" data-model="job" data-field="cron_expr" value="' + esc(e.cron_expr) + '" placeholder="*/5 * * * *"/></label>' +
      '<label class="field">失败重试次数<input class="input" type="number" min="0" max="100" data-model="job" data-field="retry_limit" value="' + esc(e.retry_limit) + '"/></label>' +
      '<label class="field">任务默认超时（秒）<input class="input" type="number" min="1" data-model="job" data-field="timeout_seconds" value="' + esc(e.timeout_seconds) + '"/></label>' +
      '</div>' +
      '<label class="field inline mb14"><input type="checkbox" data-model="job" data-field="enabled"' + (e.enabled ? ' checked' : '') + '/> 启用（启用后由 Active Master 的 Cron 调度器按表达式触发）</label>';

    html += '<div class="editor-grid">';

    // 左：节点和边
    html += '<div>';
    html += '<div class="between mb8"><h3 class="section-title" style="margin:0">节点（' + e.nodes.length + '）</h3>' +
      '<button class="btn small ghost" data-action="add-node">+ 添加节点</button></div>';
    if (e.nodes.length === 0) html += '<div class="empty" style="padding:16px">暂无节点</div>';
    e.nodes.forEach((n, i) => {
      html += '<div class="node-card">' +
        '<div class="node-head"><span class="idx">节点 ' + (i + 1) + '</span><span class="muted mono" style="flex:1;overflow:hidden;text-overflow:ellipsis">' + esc(n.name || '未命名') + '</span>' +
        '<button class="btn small danger" data-action="del-node" data-idx="' + i + '">删除</button></div>' +
        '<div class="grid2">' +
        '<label class="field">节点名（唯一，字母/数字/_/-）<input class="input mono" data-model="node" data-idx="' + i + '" data-field="name" value="' + esc(n.name) + '" placeholder="extract"/></label>' +
        '<label class="field">命令<input class="input mono" data-model="node" data-idx="' + i + '" data-field="command" value="' + esc(n.command) + '" placeholder="/bin/sh"/></label>' +
        '</div>' +
        '<div class="grid2">' +
        '<label class="field">参数（每行一个参数）<textarea class="input" rows="2" data-model="node" data-idx="' + i + '" data-field="args" placeholder="-c&#10;echo hello">' + esc(n.args) + '</textarea></label>' +
        '<label class="field">节点超时（秒，0=用任务默认）<input class="input" type="number" min="0" data-model="node" data-idx="' + i + '" data-field="timeout_seconds" value="' + esc(n.timeout_seconds) + '"/></label>' +
        '</div></div>';
    });

    html += '<div class="between mb8 mt14"><h3 class="section-title" style="margin:0">依赖关系（from 完成后触发 to）</h3>' +
      '<button class="btn small ghost" data-action="add-edge">+ 添加依赖</button></div>';
    if (e.edges.length === 0) html += '<div class="muted" style="font-size:12px;padding:4px 0 8px">暂无依赖：所有节点并行执行</div>';
    e.edges.forEach((edge, i) => {
      html += '<div class="edge-row">' +
        '<select class="input mono" data-model="edge" data-idx="' + i + '" data-field="from">' + optionsHtml(nodeNames, edge.from, '上游节点') + '</select>' +
        '<span class="arrow">→</span>' +
        '<select class="input mono" data-model="edge" data-idx="' + i + '" data-field="to">' + optionsHtml(nodeNames, edge.to, '下游节点') + '</select>' +
        '<button class="btn small danger" data-action="del-edge" data-idx="' + i + '">删除</button>' +
        '</div>';
    });
    html += '</div>';

    // 右：DAG 预览
    html += '<div><h3 class="section-title">DAG 实时预览</h3><div class="dag-wrap" id="dag-preview">' +
      dagSvg(editorNodes(), editorEdges(), null, null) + '</div>' +
      '<div class="muted" style="font-size:12px;margin-top:8px">保存时服务端会使用 Kahn 算法做环检测与校验；提交后由 Active Master 生成节点快照并计算入度。</div></div>';

    html += '</div></div>';
    return html;
  }

  function optionsHtml(names, selected, placeholder) {
    let h = '<option value="">' + esc(placeholder) + '</option>';
    names.forEach((n) => {
      h += '<option value="' + esc(n) + '"' + (n === selected ? ' selected' : '') + '>' + esc(n) + '</option>';
    });
    return h;
  }

  function viewInstances() {
    let html = '<div class="between mb14"><h2 class="page-title" style="margin:0">实例记录</h2>' +
      '<div class="flex wrap">' +
      '<select class="input" data-model="filter" data-field="status">' +
      ['', 'RUNNING', 'SUCCESS', 'FAILED'].map((s) => '<option value="' + s + '"' + (state.filterStatus === s ? ' selected' : '') + '>' + (s || '全部状态') + '</option>').join('') +
      '</select>' +
      '<select class="input" data-model="filter" data-field="job_id"><option value="">全部任务</option>' +
      state.jobs.map((j) => '<option value="' + j.id + '"' + (String(state.filterJob) === String(j.id) ? ' selected' : '') + '>#' + j.id + ' ' + esc(j.name) + '</option>').join('') +
      '</select>' +
      '<button class="btn ghost" data-action="refresh-instances">刷新</button></div></div>';

    html += '<div class="panel">';
    if (state.instances.length === 0) {
      html += '<div class="empty">暂无实例。到「任务定义」页点击「触发」即可创建一个实例。</div>';
    } else {
      html += '<table class="table"><thead><tr><th>实例</th><th>任务</th><th>触发</th><th>状态</th><th>进度</th><th>开始时间</th><th>耗时</th><th></th></tr></thead><tbody>';
      state.instances.forEach((inst) => {
        const pct = inst.task_total > 0 ? Math.round((inst.task_success || 0) * 100 / inst.task_total) : 0;
        html += '<tr>' +
          '<td class="mono">#' + inst.id + '</td>' +
          '<td>' + esc(inst.job_name || ('job#' + inst.job_id)) + '</td>' +
          '<td>' + esc(TRIGGER_TEXT[inst.trigger_type] || inst.trigger_type) + '</td>' +
          '<td>' + badge(inst.status) + '</td>' +
          '<td><div class="flex"><div class="progress" style="width:90px"><i style="width:' + pct + '%"></i></div><span class="muted mono">' + (inst.task_success || 0) + '/' + (inst.task_total || 0) + '</span></div></td>' +
          '<td class="nowrap muted">' + esc(fmtTime(inst.started_at)) + '</td>' +
          '<td class="nowrap muted">' + esc(fmtDur(inst.started_at, inst.finished_at)) + '</td>' +
          '<td style="text-align:right"><button class="btn small" data-action="open-instance" data-id="' + inst.id + '">查看 DAG</button></td>' +
          '</tr>';
      });
      html += '</tbody></table>';
    }
    html += '</div>';
    return html;
  }

  function viewInstanceDetail() {
    const d = state.instanceDetail;
    if (!d || !d.instance) return '<div class="empty">加载中…</div>';
    const inst = d.instance;
    const tasks = d.tasks || [];
    const edges = d.edges || [];
    const statusMap = {};
    let nodes = [];
    tasks.forEach((t) => {
      statusMap[t.node_name] = t.status;
      nodes.push({ name: t.node_name, command: t.command });
    });
    // 顺序按 start_time 或 node_name 稳定
    nodes.sort((a, b) => String(a.name).localeCompare(String(b.name)));

    let html = '<div class="between mb14 wrap"><div class="flex">' +
      '<button class="btn ghost small" data-action="nav" data-view="instances">← 返回列表</button>' +
      '<h2 class="page-title" style="margin:0">实例 #' + inst.id + ' · ' + esc(inst.job_name || ('job#' + inst.job_id)) + '</h2>' + badge(inst.status) +
      '</div><div class="flex muted" style="font-size:12px">触发方式：' + esc(TRIGGER_TEXT[inst.trigger_type] || inst.trigger_type) +
      ' · 开始 ' + esc(fmtTime(inst.started_at)) + ' · 耗时 ' + esc(fmtDur(inst.started_at, inst.finished_at)) + '</div></div>';

    html += '<div class="panel"><div class="between mb8"><h3 class="section-title" style="margin:0">DAG 执行状态（点击节点查看任务与日志）</h3>' +
      '<span class="muted" style="font-size:12px">每 2.5 秒自动刷新</span></div>' +
      '<div class="dag-wrap">' + dagSvg(nodes, edges, statusMap, state.selectedExec ? (selectedNodeOf(tasks, state.selectedExec)) : null) + '</div>' +
      '<div class="flex wrap mt8" style="gap:14px;font-size:12px" class="muted">' +
      ['PENDING', 'DISPATCHED', 'RUNNING', 'SUCCESS', 'FAILED', 'TIMEOUT', 'CANCELLED'].map((s) => badge(s)).join('') +
      '</div></div>';

    // 任务明细表
    html += '<div class="panel"><h3 class="section-title">任务明细</h3><table class="table"><thead><tr>' +
      '<th>节点</th><th>状态</th><th>执行 ID</th><th>Worker</th><th>重试</th><th>耗时</th><th>日志</th></tr></thead><tbody>';
    tasks.forEach((t) => {
      html += '<tr' + (state.selectedExec === t.execution_id ? ' style="outline:1px solid var(--accent)"' : '') + '>' +
        '<td><strong>' + esc(t.node_name) + '</strong></td>' +
        '<td>' + badge(t.status) + '</td>' +
        '<td class="mono">' + esc(trunc(t.execution_id, 13)) + '</td>' +
        '<td class="mono">' + esc(t.worker_id || '-') + '</td>' +
        '<td>' + esc(t.retry_count) + ' / ' + esc(t.retry_limit) + '</td>' +
        '<td class="muted nowrap">' + esc(fmtDur(t.started_at, t.finished_at)) + '</td>' +
        '<td><button class="btn small ghost" data-action="select-exec" data-exec="' + esc(t.execution_id) + '">查看</button></td>' +
        '</tr>';
    });
    html += '</tbody></table></div>';

    // 选中任务详情 + 日志
    const selected = tasks.find((t) => t.execution_id === state.selectedExec);
    if (selected) {
      html += '<div class="panel"><div class="between mb8"><h3 class="section-title" style="margin:0">任务详情 · ' + esc(selected.node_name) + '</h3>' +
        '<button class="btn small ghost" data-action="reload-logs" data-exec="' + esc(selected.execution_id) + '">重新加载日志</button></div>' +
        '<dl class="kv mb14">' +
        '<dt>执行 ID</dt><dd class="mono">' + esc(selected.execution_id) + '</dd>' +
        '<dt>状态</dt><dd>' + badge(selected.status) + '</dd>' +
        '<dt>命令</dt><dd class="mono">' + esc(selected.command) + ' ' + esc((selected.args || []).join(' ')) + '</dd>' +
        '<dt>Worker</dt><dd class="mono">' + esc(selected.worker_id || '-') + '</dd>' +
        '<dt>重试次数</dt><dd>' + esc(selected.retry_count) + ' / ' + esc(selected.retry_limit) + '</dd>' +
        '<dt>开始时间</dt><dd>' + esc(fmtTime(selected.started_at)) + '</dd>' +
        '<dt>结束时间</dt><dd>' + esc(fmtTime(selected.finished_at)) + '</dd>' +
        '<dt>超时时间</dt><dd>' + esc(selected.timeout_seconds) + ' s</dd>' +
        '</dl>';
      const lg = state.logs[selected.execution_id];
      html += '<div class="section-title" style="font-size:13px">执行日志</div>';
      if (!lg) html += '<div class="empty">正在加载日志…</div>';
      else if (lg.error) html += '<div class="empty">加载日志失败：' + esc(lg.error) + '</div>';
      else if (!lg.logs || lg.logs.length === 0) html += '<div class="empty">暂无日志</div>';
      else html += '<div class="log-box">' + esc(lg.logs.map((l) => '[' + fmtTime(l.created_at) + '] ' + l.content).join('\n')) + '</div>';
      html += '</div>';
    }
    return html;
  }
  function selectedNodeOf(tasks, execId) {
    const t = tasks.find((x) => x.execution_id === execId);
    return t ? t.node_name : null;
  }

  function viewWorkers() {
    let html = '<div class="between mb14"><h2 class="page-title" style="margin:0">Worker 节点</h2>' +
      '<button class="btn ghost" data-action="refresh-workers">刷新</button></div><div class="panel">';
    if (state.workers.length === 0) {
      html += '<div class="empty">暂无 Worker 注册。启动 worker 容器后，每 10 秒心跳一次并出现在这里。</div>';
    } else {
      html += '<table class="table"><thead><tr><th>Worker ID</th><th>主机</th><th>gRPC 地址</th><th>状态</th><th>负载</th><th>CPU / 内存</th><th>心跳时间</th><th>心跳年龄</th></tr></thead><tbody>';
      state.workers.forEach((w) => {
        const pct = w.max_concurrency > 0 ? Math.round(w.active_tasks * 100 / w.max_concurrency) : 0;
        const age = w.heartbeat_age_seconds != null ? Number(w.heartbeat_age_seconds).toFixed(1) + ' s' : '-';
        html += '<tr>' +
          '<td><strong class="mono">' + esc(w.worker_id) + '</strong></td>' +
          '<td>' + esc(w.host || '-') + '</td>' +
          '<td class="mono">' + esc(w.addr || '-') + '</td>' +
          '<td>' + badge(w.status) + '</td>' +
          '<td><div class="flex"><div class="progress" style="width:80px"><i style="width:' + pct + '%"></i></div><span class="mono muted">' + w.active_tasks + '/' + w.max_concurrency + '</span></div></td>' +
          '<td class="muted mono">' + (w.cpu_percent != null ? Math.round(w.cpu_percent) + '%' : '-') + ' / ' + (w.mem_percent != null ? Math.round(w.mem_percent) + '%' : '-') + '</td>' +
          '<td class="muted nowrap">' + esc(fmtTime(w.last_heartbeat)) + '</td>' +
          '<td class="muted mono">' + esc(age) + '</td>' +
          '</tr>';
      });
      html += '</tbody></table>';
    }
    html += '</div>';
    return html;
  }

  // ---------------------------------------------------------------------
  // Render & navigation
  // ---------------------------------------------------------------------
  function render() {
    const app = $('#app');
    document.querySelectorAll('.nav-btn').forEach((b) => {
      const v = b.dataset.view;
      const active = v === state.view || (v === 'instances' && state.view === 'instance');
      b.classList.toggle('active', active);
    });
    let html = '';
    if (state.view === 'overview') html = viewOverview();
    else if (state.view === 'jobs') html = viewJobs();
    else if (state.view === 'instances') html = viewInstances();
    else if (state.view === 'instance') html = viewInstanceDetail();
    else if (state.view === 'workers') html = viewWorkers();
    app.innerHTML = html;
    updateLeaderPill();
  }

  async function navigate(view) {
    try {
      if (view === 'overview') {
        state.view = 'overview';
        await Promise.all([loadOverview(), loadWorkers()]);
      } else if (view === 'jobs') {
        state.view = 'jobs';
        await loadJobs();
      } else if (view === 'instances') {
        state.view = 'instances';
        await Promise.all([loadJobs(), loadInstances()]);
      } else if (view === 'workers') {
        state.view = 'workers';
        await loadWorkers();
      }
      render();
    } catch (e) {
      toast(e.message, true);
      render();
    }
  }

  function newJobModel() {
    return {
      id: null, name: '', cron_expr: '', retry_limit: 0, timeout_seconds: 300, enabled: true,
      nodes: [
        { name: 'extract', command: '/bin/sh', args: '-c\necho "extract step"; sleep 1; echo done', timeout_seconds: 0 },
        { name: 'transform', command: '/bin/sh', args: '-c\necho "transform step"; sleep 1; echo done', timeout_seconds: 0 },
      ],
      edges: [{ from: 'extract', to: 'transform' }],
    };
  }
  function jobToModel(j) {
    let spec = { nodes: [], edges: [] };
    try { spec = JSON.parse(j.dag_json) || spec; } catch (e) { /* ignore */ }
    return {
      id: j.id, name: j.name || '', cron_expr: j.cron_expr || '',
      retry_limit: j.retry_limit || 0, timeout_seconds: j.timeout_seconds || 300, enabled: !!j.enabled,
      nodes: (spec.nodes || []).map((n) => ({
        name: n.name || '', command: n.command || '',
        args: (n.args || []).join('\n'), timeout_seconds: n.timeout_seconds || 0,
      })),
      edges: (spec.edges || []).map((e) => ({ from: e.from || '', to: e.to || '' })),
    };
  }

  async function saveJob() {
    const e = state.editing;
    if (!e) return;
    const body = {
      name: (e.name || '').trim(),
      cron_expr: (e.cron_expr || '').trim(),
      retry_limit: Number(e.retry_limit) || 0,
      timeout_seconds: Number(e.timeout_seconds) || 0,
      enabled: !!e.enabled,
      dag_json: {
        nodes: e.nodes.map((n) => ({
          name: (n.name || '').trim(),
          command: (n.command || '').trim(),
          args: String(n.args || '').split('\n').map((s) => s.trim()).filter((s) => s.length > 0),
          timeout_seconds: Number(n.timeout_seconds) || 0,
        })),
        edges: e.edges.filter((x) => x.from && x.to).map((x) => ({ from: x.from, to: x.to })),
      },
    };
    try {
      if (e.id) await api('PUT', '/api/jobs/' + e.id, body);
      else await api('POST', '/api/jobs', body);
      state.editing = null;
      toast('保存成功');
      await loadJobs();
      render();
    } catch (err) {
      toast('保存失败：' + err.message, true);
    }
  }

  // ---------------------------------------------------------------------
  // Event delegation
  // ---------------------------------------------------------------------
  document.addEventListener('click', async (ev) => {
    const el = ev.target.closest('[data-action]');
    if (!el) return;
    const act = el.dataset.action;
    try {
      if (act === 'nav') {
        state.editing = null;
        state.selectedExec = null;
        await navigate(el.dataset.view);
      } else if (act === 'refresh-jobs') {
        await loadJobs(); render();
      } else if (act === 'new-job') {
        state.editing = newJobModel(); render();
      } else if (act === 'edit-job') {
        const j = state.jobs.find((x) => String(x.id) === String(el.dataset.id));
        if (j) { state.editing = jobToModel(j); render(); window.scrollTo({ top: 0, behavior: 'smooth' }); }
      } else if (act === 'cancel-edit') {
        state.editing = null; render();
      } else if (act === 'save-job') {
        await saveJob();
      } else if (act === 'add-node') {
        const i = state.editing.nodes.length + 1;
        state.editing.nodes.push({ name: 'step' + i, command: '/bin/sh', args: '-c\necho step' + i, timeout_seconds: 0 });
        render();
      } else if (act === 'del-node') {
        const idx = Number(el.dataset.idx);
        const removed = state.editing.nodes[idx];
        state.editing.nodes.splice(idx, 1);
        if (removed) state.editing.edges = state.editing.edges.filter((x) => x.from !== removed.name && x.to !== removed.name);
        render();
      } else if (act === 'add-edge') {
        state.editing.edges.push({ from: '', to: '' }); render();
      } else if (act === 'del-edge') {
        state.editing.edges.splice(Number(el.dataset.idx), 1); render();
      } else if (act === 'trigger-job') {
        el.disabled = true;
        try {
          const r = await api('POST', '/api/jobs/' + el.dataset.id + '/trigger');
          toast('已触发，实例 #' + r.instance_id);
          await loadInstances();
          await navigate('instances');
        } finally { el.disabled = false; }
      } else if (act === 'toggle-job') {
        const j = state.jobs.find((x) => String(x.id) === String(el.dataset.id));
        if (!j) return;
        let spec = { nodes: [], edges: [] };
        try { spec = JSON.parse(j.dag_json); } catch (e) { /* ignore */ }
        const body = {
          name: j.name, cron_expr: j.cron_expr || '', retry_limit: j.retry_limit, timeout_seconds: j.timeout_seconds,
          enabled: !j.enabled, dag_json: spec,
        };
        await api('PUT', '/api/jobs/' + j.id, body);
        toast(j.enabled ? '已禁用' : '已启用');
        await loadJobs(); render();
      } else if (act === 'delete-job') {
        if (!window.confirm('确认删除该任务定义？已有历史实例的任务无法删除。')) return;
        await api('DELETE', '/api/jobs/' + el.dataset.id);
        toast('已删除');
        await loadJobs(); render();
      } else if (act === 'refresh-instances') {
        await loadInstances(); render();
      } else if (act === 'open-instance') {
        state.view = 'instance';
        state.selectedExec = null;
        await loadInstanceDetail(el.dataset.id);
        render();
      } else if (act === 'dag-node') {
        const name = el.dataset.name;
        if (state.view === 'instance' && state.instanceDetail) {
          const t = (state.instanceDetail.tasks || []).find((x) => x.node_name === name);
          if (t) {
            state.selectedExec = t.execution_id;
            if (!state.logs[t.execution_id]) await loadLogs(t.execution_id);
            render();
          }
        }
      } else if (act === 'select-exec') {
        const execId = el.dataset.exec;
        state.selectedExec = execId;
        if (!state.logs[execId]) await loadLogs(execId);
        render();
      } else if (act === 'reload-logs') {
        delete state.logs[el.dataset.exec];
        await loadLogs(el.dataset.exec);
        render();
      } else if (act === 'refresh-workers') {
        await loadWorkers(); render();
      }
    } catch (err) {
      toast(err.message || String(err), true);
    }
  });

  async function handleModelInput(ev) {
    const el = ev.target.closest('[data-model]');
    if (!el) return;
    const model = el.dataset.model;
    const field = el.dataset.field;
    if (model === 'job' && state.editing) {
      if (el.type === 'checkbox') state.editing[field] = el.checked;
      else if (el.type === 'number') state.editing[field] = Number(el.value) || 0;
      else state.editing[field] = el.value;
    } else if (model === 'node' && state.editing) {
      const i = Number(el.dataset.idx);
      if (!state.editing.nodes[i]) return;
      state.editing.nodes[i][field] = el.type === 'number' ? (Number(el.value) || 0) : el.value;
      updateEditorPreview();
    } else if (model === 'edge' && state.editing) {
      const i = Number(el.dataset.idx);
      if (!state.editing.edges[i]) return;
      state.editing.edges[i][field] = el.value;
      updateEditorPreview();
    } else if (model === 'filter') {
      if (field === 'status') state.filterStatus = el.value;
      if (field === 'job_id') state.filterJob = el.value;
      if (ev.type === 'change') {
        try { await loadInstances(); render(); } catch (e) { toast(e.message, true); }
      }
    }
    // 节点名变更（失焦/回车）后，重新渲染以刷新依赖关系下拉框
    if (model === 'node' && field === 'name' && ev.type === 'change') {
      render();
    }
  }
  document.addEventListener('input', handleModelInput);
  document.addEventListener('change', handleModelInput);

  // ---------------------------------------------------------------------
  // Polling（2.5s），编辑状态下暂停，避免打断输入
  // ---------------------------------------------------------------------
  setInterval(async () => {
    if (state.editing || document.visibilityState === 'hidden') return;
    try {
      if (state.view === 'overview') {
        await Promise.all([loadOverview(), loadWorkers()]);
        render();
      } else if (state.view === 'instances') {
        await loadInstances();
        render();
      } else if (state.view === 'instance' && state.instanceDetail && state.instanceDetail.instance) {
        const id = state.instanceDetail.instance.id;
        await Promise.all([loadInstanceDetail(id), loadOverview()]);
        render();
      } else if (state.view === 'workers') {
        await loadWorkers();
        render();
      }
    } catch (e) { /* 轮询失败静默 */ }
  }, 2500);

  // 启动
  window.addEventListener('DOMContentLoaded', () => { navigate('overview'); });
  if (document.readyState === 'complete' || document.readyState === 'interactive') {
    navigate('overview');
  }
})();