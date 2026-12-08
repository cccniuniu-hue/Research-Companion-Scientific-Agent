// Package eventlog 是只追加的事件账本：每轮对话、每次工具调用的原文全量落盘，
// 分配唯一 event_id，原文永不删除。ShortTerm 窗口淘汰、上下文折叠都只影响
// "放进 prompt 的内容"，需要原话时按 event_id 无损回查。
package eventlog

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"sync"
	"time"
)

// 事件类型
const (
	KindUser       = "user"
	KindAssistant  = "assistant"
	KindToolCall   = "tool_call"
	KindToolResult = "tool_result"
)

// ErrNotFound 表示 event_id 不存在或不属于该用户。
var ErrNotFound = errors.New("event not found")

// Event 是账本中的一条不可变记录。
type Event struct {
	ID          string    `json:"event_id"`
	UserID      string    `json:"user_id"`
	Kind        string    `json:"kind"`
	Name        string    `json:"name,omitempty"` // 工具名（工具事件用）
	Content     string    `json:"content"`
	ContentHash string    `json:"content_hash"` // sha256(content)，用于校验原文未被改动
	CreatedAt   time.Time `json:"created_at"`
}

// Store 是账本存储抽象。实现必须保证按 userID 隔离。
type Store interface {
	// Append 写入一条事件；ID / ContentHash / CreatedAt 为空时自动补全，返回落盘后的事件。
	Append(e Event) (Event, error)
	// Get 按 event_id 取回原文；不属于该用户视为不存在。
	Get(userID, id string) (Event, error)
}

// NewID 生成唯一 event_id，形如 evt_<hex>。
func NewID() string {
	var b [8]byte
	if _, err := rand.Read(b[:]); err != nil {
		// 极端情况下退化为时间戳，仍保证单进程内基本唯一
		return "evt_" + hex.EncodeToString([]byte(time.Now().Format("150405.000000000")))
	}
	return "evt_" + hex.EncodeToString(b[:])
}

// HashContent 返回内容的 sha256 十六进制摘要。
func HashContent(content string) string {
	sum := sha256.Sum256([]byte(content))
	return hex.EncodeToString(sum[:])
}

// Normalize 补全缺省字段。
func Normalize(e Event) Event {
	if e.ID == "" {
		e.ID = NewID()
	}
	if e.CreatedAt.IsZero() {
		e.CreatedAt = time.Now()
	}
	e.ContentHash = HashContent(e.Content)
	return e
}

// MemStore 是内存实现：用于单测与无数据库场景；进程退出后丢失。
type MemStore struct {
	mu     sync.RWMutex
	events map[string]Event
}

// NewMemStore 创建内存账本。
func NewMemStore() *MemStore {
	return &MemStore{events: make(map[string]Event)}
}

// Append 实现 Store。
func (m *MemStore) Append(e Event) (Event, error) {
	if e.UserID == "" {
		return Event{}, errors.New("eventlog: user_id required")
	}
	e = Normalize(e)
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, dup := m.events[e.ID]; dup {
		return Event{}, errors.New("eventlog: duplicate event id")
	}
	m.events[e.ID] = e
	return e, nil
}

// Get 实现 Store。
func (m *MemStore) Get(userID, id string) (Event, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	e, ok := m.events[id]
	if !ok || userID == "" || e.UserID != userID {
		return Event{}, ErrNotFound
	}
	return e, nil
}
