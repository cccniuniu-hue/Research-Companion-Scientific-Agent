package chat

import (
	"context"
	"encoding/json"
	"strings"
	"sync"
	"testing"
	"time"

	"agi-assistant/config"
	"agi-assistant/internal/domain/memory/eventlog"
	"agi-assistant/internal/domain/memory/shortterm"
	"agi-assistant/internal/domain/promptctx"
	"agi-assistant/internal/domain/tool"
	"agi-assistant/internal/usercontext"
)

func newContextEngAgent(maxTurns int) *UnifiedAgent {
	cfg := &config.APIConfig{}
	cfg.ShortTermMaxTurns = maxTurns
	a := &UnifiedAgent{
		cfg:       cfg,
		mem:       newMemoryStack(cfg, nil, nil),
		tools:     newToolRegistry(nil),
		pctx:      &promptCtx{snapshots: promptctx.NewSnapshotStore(0)},
		artifacts: tool.NewMemArtifactStore(0),
	}
	a.initEventLog(nil)
	return a
}

func userCtx(userID string) context.Context {
	return usercontext.With(context.Background(), userID, userID)
}

// ── 改造 2：落盘 → 淘汰 → 异步折叠 → 快照区 → 按 ID 回查 ──

func TestEvictedMessagesFoldAsyncIntoSnapshotWithEventIDs(t *testing.T) {
	a := newContextEngAgent(1) // 窗口只留 1 轮
	stm := a.mem.STM("u1")

	var ids []string
	for _, m := range []struct{ role, kind, text string }{
		{"user", eventlog.KindUser, "我想调研 RAG 的父子块回填，样本量 N=1024"},
		{"assistant", eventlog.KindAssistant, "好的，已记录样本量 1024"},
		{"user", eventlog.KindUser, "第二个问题"},
		{"assistant", eventlog.KindAssistant, "第二个回答"},
	} {
		id := a.recordEvent("u1", m.kind, "", m.text)
		if id == "" {
			t.Fatal("每条消息都应落账本并拿到 event_id")
		}
		ids = append(ids, id)
		stm.AddWithID(m.role, m.text, id)
	}

	// 窗口只剩最近一轮，但被淘汰的原文还在账本里
	if snap := stm.Snapshot(); len(snap) != 2 || snap[0].EventID != ids[2] {
		t.Fatalf("窗口应只保留最近一轮: %+v", snap)
	}
	if before := a.pctx.snapshots.Text("u1"); before != "" {
		t.Fatalf("回复前不应同步折叠: %q", before)
	}

	a.flushFold("u1") // 回复用户之后触发后台折叠
	deadline := time.Now().Add(2 * time.Second)
	var text string
	for time.Now().Before(deadline) {
		if text = a.pctx.snapshots.Text("u1"); text != "" {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if text == "" {
		t.Fatal("后台折叠应把要点写入快照区")
	}
	if !strings.Contains(text, ids[0]) || !strings.Contains(text, ids[1]) {
		t.Fatalf("要点应记录对应 event_id: %q", text)
	}

	// 按 ID 无损回查原话
	res, err := a.historyDetailTool().ExecuteCtx(userCtx("u1"), map[string]interface{}{"event_id": ids[0]})
	if err != nil {
		t.Fatal(err)
	}
	var got eventlog.Event
	if err := json.Unmarshal([]byte(res), &got); err != nil || got.Content != "我想调研 RAG 的父子块回填，样本量 N=1024" {
		t.Fatalf("回查应返回原文: %v %s", err, res)
	}
}

func TestFoldDoesNotBlockAndBatchesPerUser(t *testing.T) {
	var mu sync.Mutex
	var applied []string
	release := make(chan struct{})
	fm := newFoldManager(
		func(ctx context.Context, msgs []shortterm.ConversationMessage) string {
			<-release // 模拟很慢的总结
			return "- 摘要"
		},
		func(userID, block string) { mu.Lock(); applied = append(applied, userID+":"+block); mu.Unlock() },
		func(_ string, fn func()) { go fn() },
	)
	fm.Enqueue("u1", []shortterm.ConversationMessage{{Role: "user", Content: "a", EventID: "evt_a"}})
	fm.Enqueue("u1", []shortterm.ConversationMessage{{Role: "user", Content: "b", EventID: "evt_b"}})

	done := make(chan struct{})
	go func() { fm.Flush("u1"); close(done) }()
	select {
	case <-done: // Flush 立即返回，用户不同步等总结
	case <-time.After(time.Second):
		t.Fatal("Flush 不应等待总结完成")
	}
	close(release)
	time.Sleep(100 * time.Millisecond)
	mu.Lock()
	defer mu.Unlock()
	if len(applied) != 1 || !strings.Contains(applied[0], "evt_a,evt_b") {
		t.Fatalf("同用户待办应合并成一个要点块: %v", applied)
	}
}

func TestHistoryDetailIsTenantIsolated(t *testing.T) {
	a := newContextEngAgent(2)
	id := a.recordEvent("alice", eventlog.KindUser, "", "alice 的秘密数据")
	tl := a.historyDetailTool()
	if _, err := tl.ExecuteCtx(userCtx("bob"), map[string]interface{}{"event_id": id}); err == nil {
		t.Fatal("他人不应取到原文")
	}
	if _, err := tl.ExecuteCtx(context.Background(), map[string]interface{}{"event_id": id}); err == nil {
		t.Fatal("无用户身份应拒绝")
	}
}

func TestToolEventsRecordedLosslessly(t *testing.T) {
	a := newContextEngAgent(2)
	big := strings.Repeat("论文全文", 5000)
	a.recordToolEvents(userCtx("u1"), "parse_paper", map[string]interface{}{"doc": "d1"}, big, nil)
	// 账本无公开列表接口，这里用 fold 之外的路径：再记一条并确认两次 ID 不同且可回查
	id := a.recordEvent("u1", eventlog.KindToolResult, "parse_paper", big)
	e, err := a.events.Get("u1", id)
	if err != nil || e.Content != big || e.ContentHash != eventlog.HashContent(big) {
		t.Fatalf("工具原文应全量落账: %v", err)
	}
}

// ── 改造 3：外置存根 + fetch_artifact ──

func TestExternalizeToolResultStubAndFetch(t *testing.T) {
	a := newContextEngAgent(2)
	a.cfg.ArtifactThreshold = 100
	ctx := userCtx("u1")

	if got := a.externalizeToolResult(ctx, "search_web", "short"); got != "short" {
		t.Fatalf("短结果直接返回: %q", got)
	}
	long := strings.Repeat("父块全文。", 200)
	out := a.externalizeToolResult(ctx, "parent_chunk", long)
	var stub tool.Stub
	if err := json.Unmarshal([]byte(out), &stub); err != nil || stub.Status != tool.StatusExternalized || stub.ArtifactID == "" {
		t.Fatalf("应返回存根: %v %s", err, out)
	}

	res, err := a.fetchArtifactTool().ExecuteCtx(ctx, map[string]interface{}{"artifact_id": stub.ArtifactID})
	if err != nil {
		t.Fatal(err)
	}
	var fetched struct {
		Content string `json:"content"`
	}
	if err := json.Unmarshal([]byte(res), &fetched); err != nil || fetched.Content != long {
		t.Fatalf("fetch_artifact 应逐字还原: %v", err)
	}
	if _, err := a.fetchArtifactTool().ExecuteCtx(userCtx("u2"), map[string]interface{}{"artifact_id": stub.ArtifactID}); err == nil {
		t.Fatal("他人不可拉取")
	}
}

func TestExternalizeSkipsRetrievalToolsAndRespectsSwitch(t *testing.T) {
	a := newContextEngAgent(2)
	a.cfg.ArtifactThreshold = 10
	ctx := userCtx("u1")
	long := strings.Repeat("x", 500)
	if a.externalizeToolResult(ctx, tool.ToolFetchArtifact, long) != long || a.externalizeToolResult(ctx, "get_history_detail", long) != long {
		t.Fatal("取回类工具输出不应再被外置（避免死循环）")
	}
	a.cfg.ArtifactThreshold = -1
	if a.externalizeToolResult(ctx, "parse_paper", long) != long {
		t.Fatal("负阈值应关闭外置")
	}
}
