// Package event 的幂等消费链路补充测试
//
// @author zwei
package event

import (
	"context"
	"strings"
	"testing"

	"github.com/hwwadmin/yomi-boot-infra/database/dbtest"
	"github.com/hwwadmin/yomi-boot-infra/database/tx"
	"github.com/hwwadmin/yomi-boot-infra/distlock/redislock"
	"github.com/hwwadmin/yomi-boot-infra/event/cfg"
	"github.com/hwwadmin/yomi-boot-infra/event/internal/message"
	"github.com/hwwadmin/yomi-boot-infra/event/model"
	"github.com/hwwadmin/yomi-boot-infra/event/repo"
	"github.com/hwwadmin/yomi-boot-infra/eventapi/wire"
	"github.com/hwwadmin/yomi-boot-infra/redistest"
	"github.com/hwwadmin/yomi-boot-infra/snowflake/snowflaketest"
)

// TestReceiverGuardBranches 覆盖幂等消费的前置校验与并发分支
func TestReceiverGuardBranches(t *testing.T) {
	poolDB, cleanup := dbtest.New(t, dbtest.WithSQLFiles("sql/mysql/t_sys_event.sql"))
	defer cleanup()

	inboxRepo := repo.NewInboxRepo(poolDB)
	receiver := NewReceiver(
		inboxRepo,
		repo.NewInboxDlqRepo(poolDB),
		tx.NewLocalRunner(poolDB),
		newTestLockFactory(t),
		newTestRedisService(t),
		cfg.Runtime{ServiceName: "svc", InboxDlqMaxRetry: 3},
		snowflaketest.NewTestGenerator(),
	)
	ctx := context.Background()
	validMsg := wire.Delivery{
		Topic: "topic", Value: []byte(`{"eventId":"event-1","topic":"topic","payload":"payload-1"}`),
	}

	t.Run("action 未配置返回 Retry", func(t *testing.T) {
		if result := bindReceiver(receiver, nil)(ctx, validMsg); result != wire.Retry {
			t.Fatalf("未配置 action 应 Retry，实际 %+v", result)
		}
	})

	t.Run("空消息抛弃", func(t *testing.T) {
		handler := bindReceiver(receiver, func(context.Context, Event) error { return nil })
		if result := handler(ctx, wire.Delivery{Value: nil}); result != wire.Drop {
			t.Fatalf("空消息应 AckDrop，实际 %+v", result)
		}
	})

	t.Run("非法消息抛弃", func(t *testing.T) {
		handler := bindReceiver(receiver, func(context.Context, Event) error { return nil })
		if result := handler(ctx, wire.Delivery{Value: []byte("not-json")}); result != wire.Drop {
			t.Fatalf("非法消息应 AckDrop，实际 %+v", result)
		}
	})

	t.Run("超长 eventId 抛弃", func(t *testing.T) {
		handler := bindReceiver(receiver, func(context.Context, Event) error { return nil })
		body := []byte(`{"eventId":"` + strings.Repeat("e", message.MaxEventIDLen+1) + `","topic":"topic","payload":"p"}`)
		if result := handler(ctx, wire.Delivery{Value: body}); result != wire.Drop {
			t.Fatalf("超长 eventId 应 AckDrop，实际 %+v", result)
		}
	})

	t.Run("重复消费幂等去重", func(t *testing.T) {
		handler := bindReceiver(receiver, func(context.Context, Event) error { return nil })
		if result := handler(ctx, validMsg); result != wire.Ack {
			t.Fatalf("首次消费应 AckOK，实际 %+v", result)
		}
		if result := handler(ctx, validMsg); result != wire.Ack {
			t.Fatalf("重复消费应 AckOK，实际 %+v", result)
		}
		var count int64
		if err := poolDB.QueryRow("SELECT COUNT(*) FROM t_sys_event_inbox WHERE delete_time IS NULL AND event_id = ?", "event-1").Scan(&count); err != nil {
			t.Fatalf("查询收件箱失败: %v", err)
		}
		if count != 1 {
			t.Fatalf("重复消费不应重复入库，实际 %d 条", count)
		}
	})

	t.Run("消费锁被他人持有", func(t *testing.T) {
		factory := newTestLockFactory(t)
		receiver := NewReceiver(
			inboxRepo,
			repo.NewInboxDlqRepo(poolDB),
			tx.NewLocalRunner(poolDB),
			factory,
			newTestRedisService(t),
			cfg.Runtime{ServiceName: "svc", InboxDlqMaxRetry: 3},
			snowflaketest.NewTestGenerator(),
		)
		handler := bindReceiver(receiver, func(context.Context, Event) error { return nil })

		// 他方持锁且收件箱无记录：视为处理中，不 ack
		lock := factory.GetLock(receiver.cfg.LockKey("event-2"))
		held, err := lock.TryLock(ctx)
		if err != nil || !held {
			t.Fatalf("预占消费锁失败: held=%v err=%v", held, err)
		}
		msg := wire.Delivery{
			Topic: "topic", Value: []byte(`{"eventId":"event-2","topic":"topic","payload":"p"}`),
		}
		if result := handler(ctx, msg); result != wire.Retry {
			t.Fatalf("他人持锁且未消费应 Retry，实际 %+v", result)
		}

		// 他方持锁但收件箱已有记录：视为重复，ack 跳过
		if err := inboxRepo.Insert(ctx, &model.SysEventInbox{
			ServiceName: "svc", EventID: "event-2", Topic: "topic", Payload: "p",
		}); err != nil {
			t.Fatalf("预置收件箱记录失败: %v", err)
		}
		if result := handler(ctx, msg); result != wire.Ack {
			t.Fatalf("他人持锁但已消费应 AckOK，实际 %+v", result)
		}
		if err := lock.Unlock(ctx); err != nil {
			t.Fatalf("释放预占锁失败: %v", err)
		}
	})

	t.Run("消费锁获取失败返回 Retry", func(t *testing.T) {
		client, redisCleanup := redistest.NewClient(t)
		factory, err := redislock.NewFactory(client)
		if err != nil {
			t.Fatalf("创建分布式锁工厂失败: %v", err)
		}
		redisCleanup()
		receiver := NewReceiver(
			inboxRepo,
			repo.NewInboxDlqRepo(poolDB),
			tx.NewLocalRunner(poolDB),
			factory,
			nil,
			cfg.Runtime{ServiceName: "svc", InboxDlqMaxRetry: 3},
			snowflaketest.NewTestGenerator(),
		)
		handler := bindReceiver(receiver, func(context.Context, Event) error { return nil })
		if result := handler(ctx, validMsg); result != wire.Retry {
			t.Fatalf("Redis 不可用应 Retry，实际 %+v", result)
		}
	})
}
