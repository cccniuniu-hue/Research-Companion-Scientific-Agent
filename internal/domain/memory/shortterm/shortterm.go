// Package shortterm 短期记忆：固定窗口的对话历史。
//
// ShortTerm 维护最近 MaxTurns 轮（每轮 user + assistant 两条）的对话上下文，
// 超出窗口时自动丢弃最早记录。不持久化——进程消亡即清空。
//
// 并发安全：所有公共方法持锁。直接读 .Messages 字段（旧代码 / JSON 序列化）请用 Snapshot()。
package shortterm

import (
	"sync"
	"time"
)

// ConversationMessage 是单条对话记录
type ConversationMessage struct {
	Role      string `json:"role"`
	Content   string `json:"content"`
	Timestamp string `json:"timestamp"`
	// EventID 是该消息在事件账本中的 ID（可为空：旧数据或未接入账本）。
	EventID string `json:"event_id,omitempty"`
}

// ShortTerm 维护最近 MaxTurns 轮的对话上下文
type ShortTerm struct {
	mu       sync.RWMutex
	Messages []ConversationMessage `json:"messages"`
	MaxTurns int                   `json:"max_turns"`

	// onEvict 在窗口淘汰旧消息时被回调（锁外调用）。淘汰不再等于丢弃：
	// 原文已在事件账本里，回调负责把这些消息交给后台折叠。
	onEvict func(evicted []ConversationMessage)
}

// New 创建短期记忆，maxTurns 为保留的最大对话轮数
func New(maxTurns int) *ShortTerm {
	return &ShortTerm{MaxTurns: max(0, maxTurns)}
}

// SetOnEvict 注册淘汰回调；传 nil 取消。
func (m *ShortTerm) SetOnEvict(fn func(evicted []ConversationMessage)) {
	m.mu.Lock()
	m.onEvict = fn
	m.mu.Unlock()
}

// Add 追加一条消息，超出窗口时淘汰最早记录（会触发 onEvict）。
func (m *ShortTerm) Add(role, content string) {
	m.AddWithID(role, content, "")
}

// AddWithID 与 Add 相同，但记录该消息对应的账本 event_id。
func (m *ShortTerm) AddWithID(role, content, eventID string) {
	evicted, cb := m.add(role, content, eventID)
	if len(evicted) > 0 && cb != nil {
		cb(evicted)
	}
}

func (m *ShortTerm) add(role, content, eventID string) ([]ConversationMessage, func([]ConversationMessage)) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.Messages = append(m.Messages, ConversationMessage{
		Role:      role,
		Content:   content,
		Timestamp: time.Now().Format("15:04:05"),
		EventID:   eventID,
	})
	max := m.MaxTurns * 2 // 每轮 = user + assistant 两条
	var evicted []ConversationMessage
	if len(m.Messages) > max {
		cut := len(m.Messages) - max
		evicted = append(evicted, m.Messages[:cut]...)
		m.Messages = m.Messages[cut:]
	}
	return evicted, m.onEvict
}

// Hydrate 从持久层批量灌入历史消息（用户首次活动时从 chat_history 表预热用）。
//
// 与 Add 的差异：
//   - 不更新 Timestamp（保留入参中的原值，反映消息真实发生时间）
//   - 直接覆盖 Messages 而非 append——调用方应该已经按时间正序裁好了 N 条
//   - 自动按 MaxTurns*2 截断，避免 PG 给的条数超过窗口
//
// 仅在桶刚创建（len(Messages)==0）时安全使用——重复 Hydrate 会丢失运行时增量。
func (m *ShortTerm) Hydrate(history []ConversationMessage) {
	m.mu.Lock()
	defer m.mu.Unlock()
	max := m.MaxTurns * 2
	if len(history) > max {
		history = history[len(history)-max:]
	}
	m.Messages = append(m.Messages[:0], history...)
}

// Snapshot 返回当前 Messages 的副本（持读锁）
func (m *ShortTerm) Snapshot() []ConversationMessage {
	m.mu.RLock()
	defer m.mu.RUnlock()
	cp := make([]ConversationMessage, len(m.Messages))
	copy(cp, m.Messages)
	return cp
}

// Count 返回当前消息数（持读锁）
func (m *ShortTerm) Count() int {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return len(m.Messages)
}
