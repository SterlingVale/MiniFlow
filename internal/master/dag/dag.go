// Package dag 实现 MiniFlow 的 DAG 解析、校验与拓扑分析。
//
// 设计要点：
//   - 边在触发实例时持久化到 dag_edge 表；运行时入度不持久化，始终从
//     “dag_edge + 父任务状态”在 SQL 中推导，因此 Master 重启后可完整恢复；
//   - 保存 job_def 时用 Kahn 算法做环检测（O(V+E)），有环直接拒绝保存；
//   - 节点携带要执行的命令、参数与可选超时覆盖，触发时快照进 task_execution，
//     之后修改 job_def 不会影响运行中的实例。
package dag

import (
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"sort"
	"strings"
)

// 限制常量：防止超大 DAG 拖垮解析/调度。
const (
	MaxNodes = 1000
	MaxEdges = 5000
)

var nodeNameRe = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_.-]{0,63}$`)

// NodeSpec 是 DAG 中的一个任务节点定义。
type NodeSpec struct {
	Name           string   `json:"name"`
	Command        string   `json:"command"`
	Args           []string `json:"args,omitempty"`
	TimeoutSeconds int      `json:"timeout_seconds,omitempty"` // 0 表示使用 job_def.timeout_seconds
}

// EdgeSpec 是一条有向依赖 from -> to（from 成功后 to 才能执行）。
type EdgeSpec struct {
	From string `json:"from"`
	To   string `json:"to"`
}

// Spec 是 job_def.dag_json 的完整结构。
type Spec struct {
	Nodes []NodeSpec `json:"nodes"`
	Edges []EdgeSpec `json:"edges"`
}

// Graph 是校验通过后的运行期图结构（邻接表 + 入度表）。
type Graph struct {
	Spec     Spec
	Nodes    map[string]NodeSpec
	Children map[string][]string // from -> tos
	Parents  map[string][]string // to -> froms
	Indegree map[string]int
	Order    []string // 拓扑序
}

// Parse 解析 JSON 为 Graph 并校验（含环检测）。
func Parse(raw []byte) (*Graph, error) {
	var spec Spec
	dec := json.NewDecoder(strings.NewReader(string(raw)))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&spec); err != nil {
		return nil, fmt.Errorf("DAG JSON 解析失败: %w", err)
	}
	g, err := Build(&spec)
	if err != nil {
		return nil, err
	}
	return g, nil
}

// Validate 仅校验 Spec（Console 保存前调用）。
func Validate(spec *Spec) error {
	_, err := Build(spec)
	return err
}

// Build 校验 Spec 并构建 Graph（Kahn 拓扑排序同时完成环检测）。
func Build(spec *Spec) (*Graph, error) {
	if spec == nil {
		return nil, errors.New("DAG 不能为空")
	}
	if len(spec.Nodes) == 0 {
		return nil, errors.New("DAG 至少需要一个节点")
	}
	if len(spec.Nodes) > MaxNodes {
		return nil, fmt.Errorf("DAG 节点数超过上限 %d", MaxNodes)
	}
	if len(spec.Edges) > MaxEdges {
		return nil, fmt.Errorf("DAG 边数超过上限 %d", MaxEdges)
	}

	g := &Graph{
		Spec:     *spec,
		Nodes:    make(map[string]NodeSpec, len(spec.Nodes)),
		Children: make(map[string][]string, len(spec.Nodes)),
		Parents:  make(map[string][]string, len(spec.Nodes)),
		Indegree: make(map[string]int, len(spec.Nodes)),
	}
	for i, n := range spec.Nodes {
		name := strings.TrimSpace(n.Name)
		if name == "" {
			return nil, fmt.Errorf("第 %d 个节点缺少 name", i+1)
		}
		if !nodeNameRe.MatchString(name) {
			return nil, fmt.Errorf("节点名 %q 非法：只允许字母/数字开头，包含字母、数字、_ . -，最长 64 字符", name)
		}
		if _, dup := g.Nodes[name]; dup {
			return nil, fmt.Errorf("节点名 %q 重复", name)
		}
		if strings.TrimSpace(n.Command) == "" {
			return nil, fmt.Errorf("节点 %q 缺少 command", name)
		}
		if n.TimeoutSeconds < 0 {
			return nil, fmt.Errorf("节点 %q 的 timeout_seconds 不能为负数", name)
		}
		n.Name = name
		g.Nodes[name] = n
		g.Indegree[name] = 0
	}

	seenEdge := make(map[[2]string]struct{}, len(spec.Edges))
	for _, e := range spec.Edges {
		from, to := strings.TrimSpace(e.From), strings.TrimSpace(e.To)
		if _, ok := g.Nodes[from]; !ok {
			return nil, fmt.Errorf("边 %q -> %q 引用了不存在的节点 %q", from, to, from)
		}
		if _, ok := g.Nodes[to]; !ok {
			return nil, fmt.Errorf("边 %q -> %q 引用了不存在的节点 %q", from, to, to)
		}
		if from == to {
			return nil, fmt.Errorf("节点 %q 不能依赖自己", from)
		}
		key := [2]string{from, to}
		if _, dup := seenEdge[key]; dup {
			return nil, fmt.Errorf("边 %q -> %q 重复", from, to)
		}
		seenEdge[key] = struct{}{}
		g.Children[from] = append(g.Children[from], to)
		g.Parents[to] = append(g.Parents[to], from)
		g.Indegree[to]++
	}
	for k := range g.Children {
		sort.Strings(g.Children[k])
	}
	for k := range g.Parents {
		sort.Strings(g.Parents[k])
	}

	// Kahn 算法：输出节点数 < 总节点数 => 有环。
	indeg := make(map[string]int, len(g.Indegree))
	var queue []string
	for name, d := range g.Indegree {
		indeg[name] = d
		if d == 0 {
			queue = append(queue, name)
		}
	}
	sort.Strings(queue) // 确定性拓扑序（便于测试与可视化）
	var order []string
	for len(queue) > 0 {
		cur := queue[0]
		queue = queue[1:]
		order = append(order, cur)
		for _, child := range g.Children[cur] {
			indeg[child]--
			if indeg[child] == 0 {
				queue = append(queue, child)
				sort.Strings(queue)
			}
		}
	}
	if len(order) != len(g.Nodes) {
		var cyclic []string
		for name, d := range indeg {
			if d > 0 {
				cyclic = append(cyclic, name)
			}
		}
		sort.Strings(cyclic)
		return nil, fmt.Errorf("DAG 存在环（涉及节点: %s）", strings.Join(cyclic, ", "))
	}
	g.Order = order
	return g, nil
}

// ZeroIndegree 返回所有入度为 0 的节点（实例创建后立即入队的节点）。
func (g *Graph) ZeroIndegree() []string {
	var out []string
	for name, d := range g.Indegree {
		if d == 0 {
			out = append(out, name)
		}
	}
	sort.Strings(out)
	return out
}

// NodeList 返回拓扑序排列的节点定义。
func (g *Graph) NodeList() []NodeSpec {
	out := make([]NodeSpec, 0, len(g.Order))
	for _, name := range g.Order {
		out = append(out, g.Nodes[name])
	}
	return out
}

// EdgeList 返回去重后的边列表（拓扑序友好排序）。
func (g *Graph) EdgeList() []EdgeSpec {
	out := make([]EdgeSpec, 0, len(g.Spec.Edges))
	for _, e := range g.Spec.Edges {
		out = append(out, EdgeSpec{From: strings.TrimSpace(e.From), To: strings.TrimSpace(e.To)})
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].From == out[j].From {
			return out[i].To < out[j].To
		}
		return out[i].From < out[j].From
	})
	return out
}
