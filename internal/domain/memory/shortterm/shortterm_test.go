package shortterm

import "testing"

func TestEvictionCallbackReceivesOldMessagesAndKeepsWindow(t *testing.T) {
	st := New(1) // 窗口 = 1 轮 = 2 条
	var got []ConversationMessage
	st.SetOnEvict(func(ev []ConversationMessage) { got = append(got, ev...) })

	st.AddWithID("user", "q1", "evt_1")
	st.AddWithID("assistant", "a1", "evt_2")
	if len(got) != 0 {
		t.Fatalf("窗口未满不应淘汰: %+v", got)
	}
	st.AddWithID("user", "q2", "evt_3")
	if len(got) != 1 || got[0].EventID != "evt_1" || got[0].Content != "q1" {
		t.Fatalf("应回调被淘汰的最早消息及其 event_id: %+v", got)
	}
	snap := st.Snapshot()
	if len(snap) != 2 || snap[0].EventID != "evt_2" || snap[1].EventID != "evt_3" {
		t.Fatalf("窗口内容异常: %+v", snap)
	}
}

func TestAddWithoutCallbackStillWorks(t *testing.T) {
	st := New(1)
	for i := 0; i < 5; i++ {
		st.Add("user", "x")
	}
	if st.Count() != 2 {
		t.Fatalf("count=%d", st.Count())
	}
}
