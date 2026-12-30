package event

import (
	"strings"
	"testing"

	"github.com/hwwadmin/yomi-boot-infra/event/internal/message"
)

// TestParseAndValidate 验证事件 JSON 解析与 eventId 必填校验
func TestParseAndValidate(t *testing.T) {
	t.Run("valid with eventId", func(t *testing.T) {
		evt, ok := message.ParseAndValidate([]byte(`{"eventId":"e1","topic":"t1","payload":"{}"}`), true)
		if !ok {
			t.Fatal("expected valid")
		}
		if evt.EventID != "e1" || evt.Topic != "t1" {
			t.Fatalf("unexpected event: %+v", evt)
		}
	})

	t.Run("missing eventId when required", func(t *testing.T) {
		_, ok := message.ParseAndValidate([]byte(`{"topic":"t1","payload":"{}"}`), true)
		if ok {
			t.Fatal("expected invalid")
		}
	})

	t.Run("invalid json", func(t *testing.T) {
		_, ok := message.ParseAndValidate([]byte(`{`), true)
		if ok {
			t.Fatal("expected invalid")
		}
	})

	t.Run("eventId at column width", func(t *testing.T) {
		body := `{"eventId":"` + strings.Repeat("名", message.MaxEventIDLen) + `","topic":"t1","payload":"{}"}`
		if _, ok := message.ParseAndValidate([]byte(body), true); !ok {
			t.Fatal("列宽上限内的 eventId 应通过")
		}
	})

	t.Run("eventId over column width", func(t *testing.T) {
		body := `{"eventId":"` + strings.Repeat("e", message.MaxEventIDLen+1) + `","topic":"t1","payload":"{}"}`
		if _, ok := message.ParseAndValidate([]byte(body), true); ok {
			t.Fatal("超长 eventId 应抛弃")
		}
	})

	t.Run("topic over column width", func(t *testing.T) {
		body := `{"eventId":"e1","topic":"` + strings.Repeat("题", message.MaxTopicLen+1) + `","payload":"{}"}`
		if _, ok := message.ParseAndValidate([]byte(body), false); ok {
			t.Fatal("超长 topic 应抛弃")
		}
	})
}

func TestParseAndValidate_InvalidMessages(t *testing.T) {
	if _, ok := message.ParseAndValidate(nil, true); ok {
		t.Fatal("空消息应丢弃")
	}
	if _, ok := message.ParseAndValidate([]byte("{"), true); ok {
		t.Fatal("非法 JSON 应丢弃")
	}
	if _, ok := message.ParseAndValidate([]byte(`{"eventId":"e1"}`), true); ok {
		t.Fatal("空 topic 应丢弃")
	}
}
