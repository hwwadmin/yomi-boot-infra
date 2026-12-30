// Package event 的组件装配测试
//
// @author zwei
package integration_test

import (
	"context"
	"database/sql"
	"testing"

	"github.com/hwwadmin/yomi-boot-infra/database/tx"
	"github.com/hwwadmin/yomi-boot-infra/distlock"
	"github.com/hwwadmin/yomi-boot-infra/event"
	"github.com/hwwadmin/yomi-boot-infra/event/cfg"
	"github.com/hwwadmin/yomi-boot-infra/event/outbox"
	"github.com/hwwadmin/yomi-boot-infra/event/repo"
	"github.com/hwwadmin/yomi-boot-infra/eventapi/wire"
	"github.com/hwwadmin/yomi-boot-infra/eventkafka"
	yomikafka "github.com/hwwadmin/yomi-boot-infra/kafka"
	"github.com/hwwadmin/yomi-boot-infra/kafka/kafkatest"
	"github.com/hwwadmin/yomi-boot-infra/snowflake/snowflaketest"
	"github.com/hwwadmin/yomi-boot/errs"
)

// stubDistLockFactory 永不实际取锁的分布式锁工厂桩（仅用于启动前置校验路径）
type stubDistLockFactory struct{}

// GetLock 返回 nil 锁
func (stubDistLockFactory) GetLock(string, ...distlock.LockOption) distlock.Lock { return nil }

func TestEventRejectsKafkaWithoutBrokerAcknowledgements(t *testing.T) {
	ctx := context.Background()
	broker := kafkatest.NewMockBroker(t)
	cfgPub := broker.PublisherConfig()
	zero := 0
	cfgPub.RequiredAcks = &zero
	sender, err := yomikafka.NewPublisher(ctx, cfgPub)
	if err != nil {
		t.Fatalf("普通发布应允许零确认: %v", err)
	}
	defer func() { _ = sender.Close() }()
	pub := eventkafka.Transport{Sender: sender}
	conn := new(sql.DB) // 任何 SQL 或后台任务开始之前应完成校验
	deps := event.Deps{DB: conn, TxExecutor: tx.NewLocalRunner(conn), Transport: pub, IDGenerator: snowflaketest.NewTestGenerator()}
	for _, c := range []event.Config{{OutboxEnabled: true}, {InboxEnabled: true}} {
		if _, err := event.NewComponents(deps, c); !errs.Is(err, wire.ErrAckRequired) {
			t.Fatalf("事件组件不能使用零确认: %v", err)
		}
	}
	runtime := cfg.Runtime{ServiceName: "test"}
	r := repo.NewOutboxRepo(conn)
	dlq := outbox.NewDlqHandler(runtime, r, repo.NewOutboxDlqRepo(conn), pub, deps.TxExecutor, deps.IDGenerator)
	if p, err := outbox.NewProcessor(runtime, r, dlq, pub, deps.TxExecutor, ctx); !errs.Is(err, wire.ErrAckRequired) {
		if p != nil {
			if err := p.Close(); err != nil {
				t.Fatal(err)
			}
		}
		t.Fatalf("直接创建 Processor 应拒绝零确认: %v", err)
	}
	in := event.NewInboxDlqHandler(runtime, repo.NewInboxDlqRepo(conn), repo.NewInboxRepo(conn), pub)
	for _, start := range []func(context.Context, distlock.DistLockFactory) error{dlq.Start, in.Start} {
		if err := start(ctx, nil); !errs.Is(err, wire.ErrAckRequired) {
			t.Fatalf("死信重投应拒绝零确认: %v", err)
		}
	}
}

// TestNewComponentsValidation 覆盖装配阶段的依赖校验分支
