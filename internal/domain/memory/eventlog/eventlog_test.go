package eventlog

import (
	"strings"
	"testing"
)

func TestMemStoreAppendGetLossless(t *testing.T) {
	s := NewMemStore()
	orig := "原话：p<0.05，样本量 N=1,024。\n多行\t含特殊字符 \"引号\""
	e, err := s.Append(Event{UserID: "u1", Kind: KindUser, Content: orig})
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(e.ID, "evt_") || e.ContentHash != HashContent(orig) {
		t.Fatalf("id/hash 异常: %+v", e)
	}
	got, err := s.Get("u1", e.ID)
	if err != nil || got.Content != orig {
		t.Fatalf("回查应无损: %v %q", err, got.Content)
	}
}

func TestMemStoreIDsUniqueAndTenantIsolation(t *testing.T) {
	s := NewMemStore()
	seen := map[string]bool{}
	var first Event
	for i := 0; i < 200; i++ {
		e, err := s.Append(Event{UserID: "u1", Kind: KindAssistant, Content: "x"})
		if err != nil || seen[e.ID] {
			t.Fatalf("event_id 必须唯一: %v %s", err, e.ID)
		}
		seen[e.ID] = true
		if i == 0 {
			first = e
		}
	}
	if _, err := s.Get("u2", first.ID); err != ErrNotFound {
		t.Fatalf("他人不可见: %v", err)
	}
	if _, err := s.Get("u1", "evt_missing"); err != ErrNotFound {
		t.Fatalf("不存在应返回 ErrNotFound: %v", err)
	}
	if _, err := s.Append(Event{Content: "no user"}); err == nil {
		t.Fatal("缺少 user_id 应报错")
	}
}
