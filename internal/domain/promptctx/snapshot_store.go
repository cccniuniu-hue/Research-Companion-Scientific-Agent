package promptctx

import (
	"strings"
	"sync"
	"unicode/utf8"
)

// DefaultSnapshotMaxRunes 是单用户折叠摘要的字符上限；超出时丢弃最旧的要点
// （原文仍在事件账本里，可按 event_id 回查）。
const DefaultSnapshotMaxRunes = 1500

// SnapshotStore 保存每个用户的折叠摘要。每个要点（block）是一段结构化文本，
// 带 event_id 引用。只有折叠完成时才 Append，因此快照区在两次折叠之间字节不变。
type SnapshotStore struct {
	mu       sync.RWMutex
	maxRunes int
	blocks   map[string][]string
}

// NewSnapshotStore 创建存储；maxRunes<=0 用默认值。
func NewSnapshotStore(maxRunes int) *SnapshotStore {
	if maxRunes <= 0 {
		maxRunes = DefaultSnapshotMaxRunes
	}
	return &SnapshotStore{maxRunes: maxRunes, blocks: make(map[string][]string)}
}

// Append 追加一个要点块，并按字符上限淘汰最旧的块。
func (s *SnapshotStore) Append(userID, block string) {
	block = strings.TrimSpace(block)
	if s == nil || userID == "" || block == "" {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	list := append(s.blocks[userID], block)
	for len(list) > 1 && totalRunes(list) > s.maxRunes {
		list = list[1:]
	}
	s.blocks[userID] = list
}

// Text 返回该用户当前摘要（块之间换行拼接）。
func (s *SnapshotStore) Text(userID string) string {
	if s == nil || userID == "" {
		return ""
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	return strings.Join(s.blocks[userID], "\n")
}

func totalRunes(list []string) int {
	n := 0
	for _, b := range list {
		n += utf8.RuneCountInString(b) + 1
	}
	return n
}
