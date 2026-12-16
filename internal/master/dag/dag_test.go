package dag

import (
	"strings"
	"testing"
)

func TestParseDiamond(t *testing.T) {
	raw := `{
		"nodes": [
			{"name": "extract", "command": "/bin/sh", "args": ["-c", "echo extract"]},
			{"name": "transform_a", "command": "/bin/sh", "args": ["-c", "echo a"], "timeout_seconds": 5},
			{"name": "transform_b", "command": "/bin/sh"},
			{"name": "load", "command": "/bin/sh"}
		],
		"edges": [
			{"from": "extract", "to": "transform_a"},
			{"from": "extract", "to": "transform_b"},
			{"from": "transform_a", "to": "load"},
			{"from": "transform_b", "to": "load"}
		]
	}`
	g, err := Parse([]byte(raw))
	if err != nil {
		t.Fatalf("Parse: %v", err)
	}
	if got, want := strings.Join(g.ZeroIndegree(), ","), "extract"; got != want {
		t.Fatalf("ZeroIndegree = %q, want %q", got, want)
	}
	if len(g.Order) != 4 {
		t.Fatalf("topological order length = %d, want 4", len(g.Order))
	}
	// 拓扑序必须满足每条边的 from 在 to 之前
	pos := map[string]int{}
	for i, n := range g.Order {
		pos[n] = i
	}
	for _, e := range g.Spec.Edges {
		if pos[e.From] >= pos[e.To] {
			t.Fatalf("edge %s -> %s violates topological order %v", e.From, e.To, g.Order)
		}
	}
	if pos["extract"] != 0 || pos["load"] != 3 {
		t.Fatalf("unexpected order: %v", g.Order)
	}
	if len(g.NodeList()) != 4 || len(g.EdgeList()) != 4 {
		t.Fatalf("NodeList/EdgeList lengths: %d/%d", len(g.NodeList()), len(g.EdgeList()))
	}
	if g.Nodes["transform_a"].TimeoutSeconds != 5 {
		t.Fatalf("node timeout lost: %+v", g.Nodes["transform_a"])
	}
}

func TestBuildValidationErrors(t *testing.T) {
	cases := []struct {
		name    string
		spec    *Spec
		wantErr string
	}{
		{"nil spec", nil, "不能为空"},
		{"empty nodes", &Spec{}, "至少需要一个节点"},
		{"missing name", &Spec{Nodes: []NodeSpec{{Command: "sh"}}}, "缺少 name"},
		{"invalid name", &Spec{Nodes: []NodeSpec{{Name: "bad name!", Command: "sh"}}}, "非法"},
		{"duplicate node", &Spec{Nodes: []NodeSpec{{Name: "a", Command: "sh"}, {Name: "a", Command: "sh"}}}, "重复"},
		{"missing command", &Spec{Nodes: []NodeSpec{{Name: "a"}}}, "缺少 command"},
		{"negative timeout", &Spec{Nodes: []NodeSpec{{Name: "a", Command: "sh", TimeoutSeconds: -1}}}, "不能为负数"},
		{"edge unknown from", &Spec{
			Nodes: []NodeSpec{{Name: "a", Command: "sh"}},
			Edges: []EdgeSpec{{From: "x", To: "a"}},
		}, "不存在的节点"},
		{"edge unknown to", &Spec{
			Nodes: []NodeSpec{{Name: "a", Command: "sh"}},
			Edges: []EdgeSpec{{From: "a", To: "x"}},
		}, "不存在的节点"},
		{"self loop", &Spec{
			Nodes: []NodeSpec{{Name: "a", Command: "sh"}},
			Edges: []EdgeSpec{{From: "a", To: "a"}},
		}, "不能依赖自己"},
		{"duplicate edge", &Spec{
			Nodes: []NodeSpec{{Name: "a", Command: "sh"}, {Name: "b", Command: "sh"}},
			Edges: []EdgeSpec{{From: "a", To: "b"}, {From: "a", To: "b"}},
		}, "重复"},
		{"simple cycle", &Spec{
			Nodes: []NodeSpec{{Name: "a", Command: "sh"}, {Name: "b", Command: "sh"}},
			Edges: []EdgeSpec{{From: "a", To: "b"}, {From: "b", To: "a"}},
		}, "存在环"},
		{"cycle with tail", &Spec{
			Nodes: []NodeSpec{{Name: "root", Command: "sh"}, {Name: "a", Command: "sh"}, {Name: "b", Command: "sh"}, {Name: "c", Command: "sh"}},
			Edges: []EdgeSpec{{From: "root", To: "a"}, {From: "a", To: "b"}, {From: "b", To: "a"}, {From: "b", To: "c"}},
		}, "存在环"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := Build(tc.spec)
			if err == nil {
				t.Fatalf("expected error containing %q, got nil", tc.wantErr)
			}
			if !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("error = %q, want substring %q", err.Error(), tc.wantErr)
			}
		})
	}
}

func TestParseRejectsUnknownFields(t *testing.T) {
	_, err := Parse([]byte(`{"nodes":[{"name":"a","command":"sh","bogus":1}]}`))
	if err == nil || !strings.Contains(err.Error(), "解析失败") {
		t.Fatalf("expected unknown field parse error, got %v", err)
	}
}

func TestTopologicalOrderStable(t *testing.T) {
	spec := &Spec{
		Nodes: []NodeSpec{
			{Name: "d", Command: "sh"},
			{Name: "c", Command: "sh"},
			{Name: "b", Command: "sh"},
			{Name: "a", Command: "sh"},
		},
		Edges: []EdgeSpec{
			{From: "a", To: "c"},
			{From: "b", To: "d"},
		},
	}
	for i := 0; i < 20; i++ {
		g, err := Build(spec)
		if err != nil {
			t.Fatalf("Build: %v", err)
		}
		// Kahn + 排序队列：初始零入度 a, b；弹出 a 后 c 入队 → 队列 [b, c, d?] 逐步确定
		want := []string{"a", "b", "c", "d"}
		for j := range want {
			if g.Order[j] != want[j] {
				t.Fatalf("order = %v, want %v", g.Order, want)
			}
		}
	}
}

func TestZeroIndegreeAllParallel(t *testing.T) {
	g, err := Build(&Spec{Nodes: []NodeSpec{{Name: "b", Command: "sh"}, {Name: "a", Command: "sh"}, {Name: "c", Command: "sh"}}})
	if err != nil {
		t.Fatalf("Build: %v", err)
	}
	if got := strings.Join(g.ZeroIndegree(), ","); got != "a,b,c" {
		t.Fatalf("ZeroIndegree = %q, want a,b,c", got)
	}
}
