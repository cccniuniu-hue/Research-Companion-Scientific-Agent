package tool

import (
	"encoding/json"
	"strings"
	"testing"
)

func decodeStub(t *testing.T, s string) Stub {
	t.Helper()
	var st Stub
	if err := json.Unmarshal([]byte(s), &st); err != nil {
		t.Fatalf("存根应为合法 JSON: %v\n%s", err, s)
	}
	return st
}

func TestShortResultPassesThrough(t *testing.T) {
	store := NewMemArtifactStore(0)
	out, ext := ExternalizeResult(store, "u1", "search_web", "short", 100)
	if ext || out != "short" {
		t.Fatalf("短结果应原样返回: %v %q", ext, out)
	}
}

func TestLongResultBecomesStubAndFetchIsLossless(t *testing.T) {
	store := NewMemArtifactStore(0)
	payload := `{"paper":"Attention Is All You Need","section":"3.2","text":"` + strings.Repeat("长文本。", 400) + `"}`
	out, ext := ExternalizeResult(store, "u1", "parent_chunk", payload, 200)
	if !ext {
		t.Fatal("超长结果应被外置")
	}
	stub := decodeStub(t, out)
	if stub.Status != StatusExternalized || !strings.HasPrefix(stub.ArtifactID, "art_") {
		t.Fatalf("存根字段异常: %+v", stub)
	}
	if stub.KeyMeta["paper"] != "Attention Is All You Need" || stub.KeyMeta["section"] != "3.2" ||
		stub.KeyMeta["tool"] != "parent_chunk" || stub.KeyMeta["tokens_est"] == "" || stub.KeyMeta["chars"] == "" {
		t.Fatalf("key_meta 缺失: %+v", stub.KeyMeta)
	}
	if !strings.Contains(stub.Hint, ToolFetchArtifact) || stub.Summary == "" {
		t.Fatalf("hint/summary 异常: %+v", stub)
	}
	if len([]rune(out)) >= len([]rune(payload)) {
		t.Fatal("存根应远短于原文")
	}
	art, err := store.Get("u1", stub.ArtifactID)
	if err != nil || art.Content != payload {
		t.Fatalf("fetch 应逐字还原原文: %v", err)
	}
}

func TestThresholdBoundaryAndConfig(t *testing.T) {
	store := NewMemArtifactStore(0)
	exact := strings.Repeat("a", 50)
	if _, ext := ExternalizeResult(store, "u1", "t", exact, 50); ext {
		t.Fatal("恰好等于阈值不外置")
	}
	if _, ext := ExternalizeResult(store, "u1", "t", exact+"b", 50); !ext {
		t.Fatal("超过阈值应外置")
	}
	if _, ext := ExternalizeResult(store, "u1", "t", strings.Repeat("a", 100000), 0); ext {
		t.Fatal("threshold<=0 表示关闭")
	}
	if ResolveArtifactThreshold(0) != DefaultArtifactThreshold || ResolveArtifactThreshold(-1) != 0 || ResolveArtifactThreshold(123) != 123 {
		t.Fatal("阈值换算错误")
	}
}

func TestArtifactTenantIsolationAndEviction(t *testing.T) {
	store := NewMemArtifactStore(2)
	a1, _ := store.Put(Artifact{UserID: "u1", Content: "one"})
	if _, err := store.Get("u2", a1.ID); err != ErrArtifactNotFound {
		t.Fatalf("他人不可取: %v", err)
	}
	store.Put(Artifact{UserID: "u1", Content: "two"})
	store.Put(Artifact{UserID: "u1", Content: "three"})
	if _, err := store.Get("u1", a1.ID); err != ErrArtifactNotFound {
		t.Fatal("超过容量应淘汰最旧项")
	}
	if _, ok := ExternalizeResult(nil, "u1", "t", strings.Repeat("x", 999), 10); ok {
		t.Fatal("无存储时不外置")
	}
}
