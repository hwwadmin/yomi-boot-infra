// Package event 的普通消息事件接收器测试
//
// @author zwei
package integration_test

import (
	"context"
	"errors"
	"testing"

	"github.com/hwwadmin/yomi-boot-infra/event/normal"
	"github.com/hwwadmin/yomi-boot-infra/eventapi/wire"
	"github.com/hwwadmin/yomi-boot-infra/eventkafka"
	kafkaapi "github.com/hwwadmin/yomi-boot-infra/kafka/contract"
)

// TestNormalReceiverKafkaAdapter 覆盖普通消费 handler 的各分支
func TestNormalReceiverKafkaAdapter(t *testing.T) {
	ctx := context.Background()
	valid := `{"eventId":"event-1","topic":"topic","payload":"payload-1"}`

	t.Run("业务 panic 与返回错误一样确认且不阻塞下一条", func(t *testing.T) {
		calls := 0
		handle := eventkafka.Wrap(normal.NewReceiver(), func(context.Context, wire.Event) error {
			calls++
			if calls == 1 {
				panic("failed")
			}
			return nil
		})
		for i := range 2 {
			result := handle(ctx, kafkaapi.Message{Offset: int64(i), Value: []byte(valid)})
			if result != kafkaapi.AckOK() || calls != i+1 {
				t.Fatalf("offset=%d result=%v calls=%d", i, result, calls)
			}
		}
	})

	t.Run("action 未配置", func(t *testing.T) {
		r := normal.NewReceiver()
		result := eventkafka.Wrap(r, nil)(ctx, kafkaapi.Message{Value: []byte(valid)})
		if result != kafkaapi.AckDrop() {
			t.Fatalf("未配置 action 应 AckDrop，实际 %+v", result)
		}
	})

	t.Run("空消息抛弃", func(t *testing.T) {
		called := false
		r := normal.NewReceiver()
		result := eventkafka.Wrap(r, func(context.Context, wire.Event) error {
			called = true
			return nil
		})(ctx, kafkaapi.Message{Value: nil})
		if result != kafkaapi.AckDrop() {
			t.Fatalf("空消息应 AckDrop，实际 %+v", result)
		}
		if called {
			t.Fatal("空消息不应调用业务函数")
		}
	})

	t.Run("非法消息抛弃", func(t *testing.T) {
		called := false
		r := normal.NewReceiver()
		result := eventkafka.Wrap(r, func(context.Context, wire.Event) error {
			called = true
			return nil
		})(ctx, kafkaapi.Message{Value: []byte("not-json")})
		if result != kafkaapi.AckDrop() {
			t.Fatalf("非法消息应 AckDrop，实际 %+v", result)
		}
		if called {
			t.Fatal("非法消息不应调用业务函数")
		}
	})

	t.Run("正常消费", func(t *testing.T) {
		var got wire.Event
		r := normal.NewReceiver()
		result := eventkafka.Wrap(r, func(_ context.Context, evt wire.Event) error {
			got = evt
			return nil
		})(ctx, kafkaapi.Message{Value: []byte(valid)})
		if result != kafkaapi.AckOK() {
			t.Fatalf("正常消费应 AckOK，实际 %+v", result)
		}
		if got.EventID != "event-1" || got.Topic != "topic" || got.Payload != "payload-1" {
			t.Fatalf("业务函数收到的事件不符: %+v", got)
		}
	})

	t.Run("业务异常仍提交偏移量", func(t *testing.T) {
		r := normal.NewReceiver()
		result := eventkafka.Wrap(r, func(context.Context, wire.Event) error {
			return errors.New("publish failed")
		})(ctx, kafkaapi.Message{Value: []byte(valid)})
		if result != kafkaapi.AckOK() {
			t.Fatalf("业务异常不应阻塞消费，应 AckOK，实际 %+v", result)
		}
	})
}
