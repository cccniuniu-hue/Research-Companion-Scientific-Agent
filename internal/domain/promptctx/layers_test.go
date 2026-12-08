package promptctx

import (
	"context"
	"strings"
	"testing"
)

// fakeSource 按 SlotKind 返回由 query 决定的内容，用来模拟"动态区会变、冻结区不变"。
type fakeSource struct {
	kinds map[SlotKind]func(q Query) []ContextItem
}

func (f fakeSource) ID() string { return "fake" }
func (f fakeSource) Supports(k SlotKind) bool {
	_, ok := f.kinds[k]
	return ok
}
func (f fakeSource) Fetch(_ context.Context, slot Slot, q Query) ([]ContextItem, error) {
	return f.kinds[slot.Kind](q), nil
}

func newLayeredAssembler(snap SnapshotProvider) *ContextAssembler {
	reg := NewSourceRegistry()
	reg.Register(fakeSource{kinds: map[SlotKind]func(Query) []ContextItem{
		SlotConstraints: func(Query) []ContextItem { return []ContextItem{{Text: "禁止执行危险命令"}} },
		SlotProfile:     func(Query) []ContextItem { return []ContextItem{{Text: "研究方向: NLP"}} },
		SlotPlanner:     func(Query) []ContextItem { return []ContextItem{{Text: "阶段: 检索文献"}} },
		SlotToolState: func(q Query) []ContextItem {
			return []ContextItem{
				{Text: "search_web — 搜索（必填 query）", Meta: map[string]string{"tool": "search_web"}},
				{Text: "近期调用 search_web [成功]: " + q.Text, Meta: map[string]string{"status": "成功"}},
			}
		},
		SlotTaskMem: func(q Query) []ContextItem { return []ContextItem{{Text: "步骤1 观察: " + q.Text}} },
		SlotRecall:  func(q Query) []ContextItem { return []ContextItem{{Text: "相关回忆: " + q.Text}} },
	}})
	a := NewAssembler(DefaultSchemas(), reg)
	a.SetSnapshotProvider(snap)
	return a
}

// 验收：相同任务连续两轮调用，冻结区和快照区字节完全一致；只有动态区变化。
func TestAssembleLayersFrozenAndSnapshotByteStable(t *testing.T) {
	a := newLayeredAssembler(func(string) string { return "- [user] 之前讨论过 Transformer\n  来源事件: evt_1" })
	ctx := context.Background()
	base := Query{Mode: "react", UserID: "u1", TaskID: "t1"}

	q1, q2 := base, base
	q1.Text, q2.Text = "第一轮问题 @10:00:01 req-111", "第二轮问题 @10:00:09 req-222"
	l1 := a.AssembleLayers(ctx, q1)
	l2 := a.AssembleLayers(ctx, q2)

	if l1.Frozen == "" || l1.Snapshot == "" || l1.Dynamic == "" {
		t.Fatalf("三段都应非空: %+v", l1)
	}
	if l1.Frozen != l2.Frozen {
		t.Fatalf("冻结区字节不一致:\n%q\n%q", l1.Frozen, l2.Frozen)
	}
	if l1.Snapshot != l2.Snapshot {
		t.Fatalf("快照区字节不一致:\n%q\n%q", l1.Snapshot, l2.Snapshot)
	}
	if l1.Dynamic == l2.Dynamic {
		t.Fatal("动态区应随本轮输入变化")
	}
	// 冻结区 / 快照区不得混入动态内容
	for _, dyn := range []string{"req-111", "req-222", "第一轮问题", "近期调用", "相关回忆", "步骤1"} {
		if strings.Contains(l1.Frozen, dyn) || strings.Contains(l1.Snapshot, dyn) {
			t.Fatalf("动态内容 %q 泄漏到稳定前缀", dyn)
		}
	}
}

func TestLayersOrderAndContent(t *testing.T) {
	a := newLayeredAssembler(func(string) string { return "- 要点A" })
	l := a.AssembleLayers(context.Background(), Query{Mode: "react", UserID: "u1", TaskID: "t1", Text: "q"})

	for _, want := range []string{"硬性约束", "用户画像", "search_web — 搜索"} {
		if !strings.Contains(l.Frozen, want) {
			t.Errorf("冻结区缺少 %q: %q", want, l.Frozen)
		}
	}
	for _, want := range []string{"阶段: 检索文献", SnapshotTitle, "要点A"} {
		if !strings.Contains(l.Snapshot, want) {
			t.Errorf("快照区缺少 %q: %q", want, l.Snapshot)
		}
	}
	for _, want := range []string{"近期调用", "步骤1", "相关回忆"} {
		if !strings.Contains(l.Dynamic, want) {
			t.Errorf("动态区缺少 %q: %q", want, l.Dynamic)
		}
	}
	full := l.String()
	if !(strings.Index(full, l.Frozen) < strings.Index(full, l.Snapshot) && strings.Index(full, l.Snapshot) < strings.Index(full, l.Dynamic)) {
		t.Fatalf("拼接顺序应为 冻结→快照→动态: %q", full)
	}
}

func TestSnapshotChangesOnlyWhenFolded(t *testing.T) {
	store := NewSnapshotStore(0)
	a := newLayeredAssembler(store.Text)
	ctx := context.Background()
	q := Query{Mode: "react", UserID: "u1", TaskID: "t1", Text: "x"}

	before := a.AssembleLayers(ctx, q).Snapshot
	store.Append("u1", "- 折叠要点\n  来源事件: evt_9")
	after := a.AssembleLayers(ctx, q).Snapshot
	if before == after || !strings.Contains(after, "evt_9") {
		t.Fatalf("折叠后快照区应更新: %q → %q", before, after)
	}
	// 其他用户互不可见
	if store.Text("u2") != "" {
		t.Fatal("快照必须按用户隔离")
	}
}

func TestSnapshotStoreCapDropsOldestBlocks(t *testing.T) {
	s := NewSnapshotStore(30)
	s.Append("u", "- 第一块内容内容内容内容")
	s.Append("u", "- 第二块内容内容内容内容")
	s.Append("u", "- 第三块")
	got := s.Text("u")
	if strings.Contains(got, "第一块") || !strings.Contains(got, "第三块") {
		t.Fatalf("应淘汰最旧块并保留最新块: %q", got)
	}
}

func TestOriginalRenderUnchanged(t *testing.T) {
	// 旧接口 Render 仍按 Schema 顺序输出，保持向后兼容。
	a := newLayeredAssembler(nil)
	rc := a.Assemble(context.Background(), Query{Mode: "chat", UserID: "u1", Text: "q"})
	if !strings.HasPrefix(rc.Render(), "【硬性约束】") {
		t.Fatalf("Render 顺序被破坏: %q", rc.Render())
	}
}
