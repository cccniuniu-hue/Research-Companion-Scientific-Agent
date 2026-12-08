// tool_externalize.go — Harness 统一拦截层：超大工具结果外置成存根。
package chat

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"

	"agi-assistant/internal/domain/tool"
	"agi-assistant/internal/usercontext"
)

// maxArtifactsInMemory 内存外置存储的容量上限（条）。
const maxArtifactsInMemory = 500

// externalizeToolResult 对工具节点的结果做长度判断：短结果原样返回，超长结果换成存根。
// 阈值取自配置 harness.artifact_threshold（0=默认 6000，负数=关闭）。
// 取回类工具自身的输出永不外置，避免"拉取→又被外置"的死循环。
func (a *UnifiedAgent) externalizeToolResult(ctx context.Context, toolName, result string) string {
	if a == nil || a.artifacts == nil || isRetrievalTool(toolName) {
		return result
	}
	threshold := tool.ResolveArtifactThreshold(a.cfg.ArtifactThreshold)
	out, _ := tool.ExternalizeResult(a.artifacts, usercontext.UserIDFromContext(ctx), toolName, result, threshold)
	return out
}

func isRetrievalTool(name string) bool {
	return name == tool.ToolFetchArtifact || name == "get_history_detail"
}

// fetchArtifactTool 构造 fetch_artifact(artifact_id)：逐字取回被外置的完整结果。
func (a *UnifiedAgent) fetchArtifactTool() tool.Tool {
	exec := func(ctx context.Context, params map[string]interface{}) (string, error) {
		id, _ := params["artifact_id"].(string)
		id = strings.TrimSpace(id)
		if id == "" {
			return "", fmt.Errorf("artifact_id 不能为空")
		}
		userID := usercontext.UserIDFromContext(ctx)
		if userID == "" {
			return "", fmt.Errorf("缺少可信用户身份")
		}
		if a.artifacts == nil {
			return "", fmt.Errorf("外置存储未启用")
		}
		art, err := a.artifacts.Get(userID, id)
		if err != nil {
			return "", fmt.Errorf("未找到 artifact %s", id)
		}
		out, _ := json.Marshal(map[string]interface{}{
			"artifact_id": art.ID,
			"tool":        art.ToolName,
			"key_meta":    art.Meta,
			"content":     art.Content,
		})
		return string(out), nil
	}
	return tool.Tool{
		Name:        tool.ToolFetchArtifact,
		Description: "按 artifact_id 取回被外置的超长工具结果全文，用于逐字核对和引用",
		Parameters:  []tool.Param{{Name: "artifact_id", Type: "string", Description: "存根中给出的 artifact_id", Required: true}},
		ExecuteCtx:  exec,
		Execute:     func(p map[string]interface{}) (string, error) { return exec(context.Background(), p) },
	}
}
