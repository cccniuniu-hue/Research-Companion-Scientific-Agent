package promptctx

import (
	"context"
	"strings"
)

// Cache-Aware 三段式装配：按"从稳到动"排列，让前缀缓存尽量命中。
//
//	冻结区（Frozen）   ：硬性约束、用户偏好、工具定义。不含时间戳 / 请求 ID / 动态检索结果。
//	阶段快照区（Snapshot）：规划阶段进度 + 折叠后的旧对话摘要，只在阶段结束 / 折叠完成时才变。
//	动态区（Dynamic）  ：本轮任务步骤观察、近期工具调用、语义召回。
//
// 旧的 RuntimeContext.Render（按 Schema 顺序）保持不变，保证向后兼容。

// SnapshotTitle 是折叠摘要在 prompt 中的标题。
const SnapshotTitle = "历史摘要"

// Layers 是三段式装配的渲染结果，三段内部各自稳定。
type Layers struct {
	Frozen   string
	Snapshot string
	Dynamic  string
}

// String 按 Frozen → Snapshot → Dynamic 顺序拼接，跳过空段。
func (l Layers) String() string {
	parts := make([]string, 0, 3)
	for _, s := range []string{l.Frozen, l.Snapshot, l.Dynamic} {
		if s != "" {
			parts = append(parts, s)
		}
	}
	return strings.Join(parts, "\n\n")
}

type layerKind int

const (
	layerFrozen layerKind = iota
	layerSnapshot
	layerDynamic
)

// itemLayer 决定单条内容属于哪一段。
// ToolState 槽位同时含"工具定义"（稳定）和"近期调用"（动态），按 Meta["status"] 区分。
func itemLayer(kind SlotKind, item ContextItem) layerKind {
	switch kind {
	case SlotConstraints, SlotProfile:
		return layerFrozen
	case SlotToolState:
		if _, recent := item.Meta["status"]; recent {
			return layerDynamic
		}
		return layerFrozen
	case SlotPlanner:
		return layerSnapshot
	default: // SlotTaskMem / SlotRecall
		return layerDynamic
	}
}

// Layers 把已装配的槽位切成三段；snapshotText 为折叠摘要（可为空）。
func (rc *RuntimeContext) Layers(snapshotText string) Layers {
	if rc == nil {
		return Layers{Snapshot: renderSnapshotText(snapshotText)}
	}
	var buckets [3][]string
	for _, fs := range rc.Filled {
		if fs.Skipped || len(fs.Items) == 0 {
			continue
		}
		var split [3][]ContextItem
		for _, item := range fs.Items {
			l := itemLayer(fs.Kind, item)
			split[l] = append(split[l], item)
		}
		for l := range split {
			if len(split[l]) == 0 {
				continue
			}
			sub := fs
			sub.Items = split[l]
			if section := renderSlot(sub); section != "" {
				buckets[l] = append(buckets[l], section)
			}
		}
	}
	// 折叠摘要放在快照区末尾（规划进度之后）
	if s := renderSnapshotText(snapshotText); s != "" {
		buckets[layerSnapshot] = append(buckets[layerSnapshot], s)
	}
	return Layers{
		Frozen:   strings.Join(buckets[layerFrozen], "\n\n"),
		Snapshot: strings.Join(buckets[layerSnapshot], "\n\n"),
		Dynamic:  strings.Join(buckets[layerDynamic], "\n\n"),
	}
}

func renderSnapshotText(text string) string {
	text = strings.TrimSpace(text)
	if text == "" {
		return ""
	}
	return "【" + SnapshotTitle + "】\n" + text
}

// SnapshotProvider 返回某用户当前的折叠摘要（无则空串）。
type SnapshotProvider func(userID string) string

// SetSnapshotProvider 注入折叠摘要来源；nil 表示不使用。
func (a *ContextAssembler) SetSnapshotProvider(p SnapshotProvider) {
	a.snapshot = p
}

// AssembleLayers 是 Assemble 的三段式版本：返回 Frozen / Snapshot / Dynamic。
func (a *ContextAssembler) AssembleLayers(ctx context.Context, q Query) Layers {
	rc := a.Assemble(ctx, q)
	snap := ""
	if a.snapshot != nil && q.UserID != "" && ctx.Err() == nil {
		snap = a.snapshot(q.UserID)
	}
	return rc.Layers(snap)
}
