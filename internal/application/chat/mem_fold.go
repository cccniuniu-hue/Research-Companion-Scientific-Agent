// mem_fold.go — 事件账本 + 后台异步折叠 + 按 ID 回查。
//
// 流程：
//  1. 每轮对话 / 每次工具调用 → recordEvent 全量写账本，得到 event_id（原文不删）。
//  2. STM 窗口要淘汰旧消息时，onEvict 把它们暂存到 foldManager（不阻塞、不丢弃）。
//  3. finalize 回复用户之后 flushFold：后台 goroutine 把这批消息压成结构化要点，
//     追加到快照区（SnapshotStore），要点里带上对应 event_id。
//  4. get_history_detail(event_id) 工具按 ID 无损取回原文。
package chat

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"sync"
	"time"

	"agi-assistant/internal/domain/memory/eventlog"
	"agi-assistant/internal/domain/memory/shortterm"
	"agi-assistant/internal/domain/tool"
	"agi-assistant/internal/infrastructure/llm"
	"agi-assistant/internal/pkg/logger"
	"agi-assistant/internal/usercontext"
)

const (
	foldBulletMaxRunes = 80 // 无 LLM 时每条要点最多保留的字数
	foldTimeout        = 60 * time.Second
)

// ─────────────────────────── 账本写入 ───────────────────────────

// recordEvent 把一条事件全量写入账本，返回 event_id；失败只记日志（账本不能拖垮主流程）。
func (a *UnifiedAgent) recordEvent(userID, kind, name, content string) string {
	if a == nil || a.events == nil || userID == "" {
		return ""
	}
	e, err := a.events.Append(eventlog.Event{UserID: userID, Kind: kind, Name: name, Content: content})
	if err != nil {
		logger.L().Warn("event log append failed", "kind", kind, "err", err)
		return ""
	}
	return e.ID
}

// recordToolEvents 记录一次工具调用：参数与原始（未外置）结果各一条。
func (a *UnifiedAgent) recordToolEvents(ctx context.Context, toolName string, params map[string]interface{}, result string, execErr error) {
	userID := usercontext.UserIDFromContext(ctx)
	if userID == "" {
		return
	}
	argsJSON, _ := json.Marshal(params)
	a.recordEvent(userID, eventlog.KindToolCall, toolName, string(argsJSON))
	if execErr != nil {
		result = "ERROR: " + execErr.Error()
	}
	a.recordEvent(userID, eventlog.KindToolResult, toolName, result)
}

// ─────────────────────────── 异步折叠 ───────────────────────────

// foldSummarizer 把一批被淘汰的消息压成一个要点块（不含 event_id 行，由调用方追加）。
type foldSummarizer func(ctx context.Context, msgs []shortterm.ConversationMessage) string

type foldManager struct {
	mu        sync.Mutex
	pending   map[string][]shortterm.ConversationMessage
	summarize foldSummarizer
	apply     func(userID, block string)
	spawn     func(name string, fn func())
}

func newFoldManager(summarize foldSummarizer, apply func(userID, block string), spawn func(name string, fn func())) *foldManager {
	return &foldManager{
		pending:   make(map[string][]shortterm.ConversationMessage),
		summarize: summarize,
		apply:     apply,
		spawn:     spawn,
	}
}

// Enqueue 暂存被淘汰的消息，立即返回。
func (f *foldManager) Enqueue(userID string, msgs []shortterm.ConversationMessage) {
	if f == nil || userID == "" || len(msgs) == 0 {
		return
	}
	f.mu.Lock()
	f.pending[userID] = append(f.pending[userID], msgs...)
	f.mu.Unlock()
}

// Flush 取走该用户的待折叠消息并在后台折叠；没有待办则什么都不做。
// 应在回复用户之后调用，用户不会同步等待总结。
func (f *foldManager) Flush(userID string) {
	if f == nil || userID == "" {
		return
	}
	f.mu.Lock()
	batch := f.pending[userID]
	delete(f.pending, userID)
	f.mu.Unlock()
	if len(batch) == 0 {
		return
	}
	f.spawn("memory.fold", func() {
		ctx, cancel := context.WithTimeout(context.Background(), foldTimeout)
		defer cancel()
		f.apply(userID, buildFoldBlock(ctx, batch, f.summarize))
	})
}

// buildFoldBlock 生成结构化要点块：要点正文 + 来源 event_id。
func buildFoldBlock(ctx context.Context, batch []shortterm.ConversationMessage, summarize foldSummarizer) string {
	body := ""
	if summarize != nil {
		body = strings.TrimSpace(summarize(ctx, batch))
	}
	if body == "" {
		body = extractiveFold(batch)
	}
	var ids []string
	for _, m := range batch {
		if m.EventID != "" {
			ids = append(ids, m.EventID)
		}
	}
	if len(ids) > 0 {
		body += "\n  来源事件: " + strings.Join(ids, ",")
	}
	return body
}

// extractiveFold 是无 LLM 时的确定性兜底：每条消息截取开头作为要点。
func extractiveFold(batch []shortterm.ConversationMessage) string {
	var lines []string
	for _, m := range batch {
		text := strings.Join(strings.Fields(m.Content), " ")
		if text == "" {
			continue
		}
		lines = append(lines, fmt.Sprintf("- [%s] %s", m.Role, firstRunes(text, foldBulletMaxRunes)))
	}
	return strings.Join(lines, "\n")
}

// llmFoldSummarizer 用快模型把对话压成要点；失败返回空串（由调用方回退到兜底）。
func (a *UnifiedAgent) llmFoldSummarizer(ctx context.Context, msgs []shortterm.ConversationMessage) string {
	if !a.cfg.IsRealLLM() {
		return ""
	}
	var b strings.Builder
	for _, m := range msgs {
		fmt.Fprintf(&b, "[%s] %s\n", m.Role, m.Content)
	}
	return a.llm.ChatContextFast(ctx,
		"你是对话压缩器。把下面的旧对话压成 3-6 条结构化要点，每条以“- ”开头，保留用户的目标、已确认的结论、关键数据和未决问题。不要编造；不要输出来源 ID。",
		[]llm.Message{{Role: "user", Content: b.String()}})
}

// initEventLog 装配账本、折叠器与淘汰回调；deps.EventLog 为 nil 时用内存账本。
func (a *UnifiedAgent) initEventLog(store eventlog.Store) {
	if store == nil {
		store = eventlog.NewMemStore()
	}
	a.events = store
	a.fold = newFoldManager(a.llmFoldSummarizer, func(userID, block string) {
		if a.pctx != nil && a.pctx.snapshots != nil {
			a.pctx.snapshots.Append(userID, block)
		}
	}, a.goSafe)
	a.mem.setEvictHook(a.fold.Enqueue)
}

// flushFold 在回复用户之后触发后台折叠。
func (a *UnifiedAgent) flushFold(userID string) {
	if a != nil && a.fold != nil {
		a.fold.Flush(userID)
	}
}

// ─────────────────────────── 按 ID 回查工具 ───────────────────────────

// historyDetailTool 构造 get_history_detail(event_id)：按账本 ID 取回原话 / 原始工具输出。
func (a *UnifiedAgent) historyDetailTool() tool.Tool {
	exec := func(ctx context.Context, params map[string]interface{}) (string, error) {
		id, _ := params["event_id"].(string)
		id = strings.TrimSpace(id)
		if id == "" {
			return "", fmt.Errorf("event_id 不能为空")
		}
		userID := usercontext.UserIDFromContext(ctx)
		if userID == "" {
			return "", fmt.Errorf("缺少可信用户身份")
		}
		if a.events == nil {
			return "", fmt.Errorf("事件账本未启用")
		}
		e, err := a.events.Get(userID, id)
		if err != nil {
			return "", fmt.Errorf("未找到事件 %s", id)
		}
		out, _ := json.Marshal(e)
		return string(out), nil
	}
	return tool.Tool{
		Name:        "get_history_detail",
		Description: "按 event_id 取回历史对话或工具调用的完整原文（无损），用于核对原话和数据",
		Parameters:  []tool.Param{{Name: "event_id", Type: "string", Description: "历史摘要里“来源事件”给出的 event_id", Required: true}},
		ExecuteCtx:  exec,
		Execute:     func(p map[string]interface{}) (string, error) { return exec(context.Background(), p) },
	}
}
