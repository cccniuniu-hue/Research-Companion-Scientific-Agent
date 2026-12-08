package tool

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"time"
	"unicode/utf8"
)

// 大结果外置存根（Artifact Stub）。
//
// Harness 统一拦截层判断工具结果长度：
//   - 不超过阈值：原样返回；
//   - 超过阈值（论文父块、整篇解析等）：全文存成 artifact，给模型的只有一个存根
//     {status, artifact_id, summary, key_meta, hint}，需要逐字核对 / 引用时再用
//     fetch_artifact(artifact_id) 按需拉取。

// DefaultArtifactThreshold 是默认外置阈值（字符数，按 rune 计）。
const DefaultArtifactThreshold = 6000

// 外置存根相关常量
const (
	StatusExternalized = "externalized"
	ToolFetchArtifact  = "fetch_artifact"
	summaryMaxRunes    = 200
)

// ErrArtifactNotFound 表示 artifact_id 不存在或不属于该用户。
var ErrArtifactNotFound = errors.New("artifact not found")

// Artifact 是被外置的完整结果。
type Artifact struct {
	ID        string            `json:"artifact_id"`
	UserID    string            `json:"user_id"`
	ToolName  string            `json:"tool"`
	Content   string            `json:"content"`
	Meta      map[string]string `json:"key_meta,omitempty"`
	CreatedAt time.Time         `json:"created_at"`
}

// ArtifactStore 是外置结果的存储抽象（按用户隔离）。
type ArtifactStore interface {
	Put(a Artifact) (Artifact, error)
	Get(userID, id string) (Artifact, error)
}

// Stub 是给模型看的存根（序列化为 JSON 字符串返回）。
type Stub struct {
	Status     string            `json:"status"`
	ArtifactID string            `json:"artifact_id"`
	Summary    string            `json:"summary"`
	KeyMeta    map[string]string `json:"key_meta"`
	Hint       string            `json:"hint"`
}

// NewArtifactID 生成 artifact_id，形如 art_<hex>。
func NewArtifactID() string {
	var b [8]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "art_" + hex.EncodeToString([]byte(time.Now().Format("150405.000000000")))
	}
	return "art_" + hex.EncodeToString(b[:])
}

// ResolveArtifactThreshold 把配置值换算成生效阈值：0→默认，负数→关闭（返回 0）。
func ResolveArtifactThreshold(configured int) int {
	switch {
	case configured < 0:
		return 0
	case configured == 0:
		return DefaultArtifactThreshold
	default:
		return configured
	}
}

// ExternalizeResult 是统一拦截层：threshold<=0 表示关闭。
// 短结果原样返回 (payload, false)；超长结果存库并返回存根 JSON (stub, true)。
// 存储失败时退回原文，保证不丢信息。
func ExternalizeResult(store ArtifactStore, userID, toolName, payload string, threshold int) (string, bool) {
	if store == nil || userID == "" || threshold <= 0 {
		return payload, false
	}
	runes := utf8.RuneCountInString(payload)
	if runes <= threshold {
		return payload, false
	}
	meta := extractKeyMeta(payload)
	meta["tool"] = toolName
	meta["chars"] = itoa(runes)
	meta["tokens_est"] = itoa(estimateTokens(payload, runes))
	art, err := store.Put(Artifact{UserID: userID, ToolName: toolName, Content: payload, Meta: meta})
	if err != nil {
		return payload, false
	}
	stub := Stub{
		Status:     StatusExternalized,
		ArtifactID: art.ID,
		Summary:    summarize(payload),
		KeyMeta:    meta,
		Hint:       "结果过长已外置。如需逐字核对或引用原文，请调用 " + ToolFetchArtifact + "(artifact_id=\"" + art.ID + "\")。",
	}
	out, err := json.Marshal(stub)
	if err != nil {
		return payload, false
	}
	return string(out), true
}

// summarize 取开头若干字作为摘要（折叠空白）。
func summarize(payload string) string {
	text := strings.Join(strings.Fields(payload), " ")
	r := []rune(text)
	if len(r) <= summaryMaxRunes {
		return text
	}
	return string(r[:summaryMaxRunes]) + "…"
}

// estimateTokens 粗估 token 数：非 ASCII（中日韩）约 1 字≈1 token，ASCII 约 4 字符≈1 token。
func estimateTokens(payload string, runes int) int {
	ascii := 0
	for i := 0; i < len(payload); i++ {
		if payload[i] < 0x80 {
			ascii++
		}
	}
	nonASCII := runes - ascii
	if nonASCII < 0 {
		nonASCII = 0
	}
	return nonASCII + (ascii+3)/4
}

// extractKeyMeta 若载荷是 JSON 对象，提取论文 / 章节等关键元信息。
func extractKeyMeta(payload string) map[string]string {
	meta := map[string]string{}
	trimmed := strings.TrimSpace(payload)
	if !strings.HasPrefix(trimmed, "{") {
		return meta
	}
	var obj map[string]interface{}
	if json.Unmarshal([]byte(trimmed), &obj) != nil {
		return meta
	}
	for _, key := range []string{"paper", "title", "section", "doc_id", "source", "chunk_id"} {
		if v, ok := obj[key].(string); ok && v != "" {
			meta[key] = summarizeMeta(v)
		}
	}
	return meta
}

func summarizeMeta(v string) string {
	r := []rune(strings.TrimSpace(v))
	if len(r) > 80 {
		return string(r[:80]) + "…"
	}
	return string(r)
}

func itoa(n int) string {
	if n == 0 {
		return "0"
	}
	var buf [20]byte
	i := len(buf)
	for n > 0 {
		i--
		buf[i] = byte('0' + n%10)
		n /= 10
	}
	return string(buf[i:])
}

// MemArtifactStore 是内存实现（进程内；容量满时淘汰最旧项）。
type MemArtifactStore struct {
	mu    sync.RWMutex
	items map[string]Artifact
	order []string
	max   int
}

// NewMemArtifactStore 创建内存存储；maxItems<=0 表示不限量。
func NewMemArtifactStore(maxItems int) *MemArtifactStore {
	return &MemArtifactStore{items: make(map[string]Artifact), max: maxItems}
}

// Put 实现 ArtifactStore。
func (m *MemArtifactStore) Put(a Artifact) (Artifact, error) {
	if a.UserID == "" {
		return Artifact{}, errors.New("artifact: user_id required")
	}
	if a.ID == "" {
		a.ID = NewArtifactID()
	}
	if a.CreatedAt.IsZero() {
		a.CreatedAt = time.Now()
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.items[a.ID] = a
	m.order = append(m.order, a.ID)
	for m.max > 0 && len(m.order) > m.max {
		delete(m.items, m.order[0])
		m.order = m.order[1:]
	}
	return a, nil
}

// Get 实现 ArtifactStore：别的用户的 artifact 视为不存在。
func (m *MemArtifactStore) Get(userID, id string) (Artifact, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	a, ok := m.items[id]
	if !ok || userID == "" || a.UserID != userID {
		return Artifact{}, ErrArtifactNotFound
	}
	return a, nil
}
