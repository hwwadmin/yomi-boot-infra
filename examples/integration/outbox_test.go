package integration_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	kg "github.com/segmentio/kafka-go"

	"github.com/hwwadmin/yomi-boot-infra/database/dbtest"
	"github.com/hwwadmin/yomi-boot-infra/database/tx"
	"github.com/hwwadmin/yomi-boot-infra/event/cfg"
	"github.com/hwwadmin/yomi-boot-infra/event/model"
	"github.com/hwwadmin/yomi-boot-infra/event/outbox"
	"github.com/hwwadmin/yomi-boot-infra/event/repo"
	"github.com/hwwadmin/yomi-boot-infra/eventkafka"
	"github.com/hwwadmin/yomi-boot-infra/kafka/kafkatest"
	"github.com/hwwadmin/yomi-boot-infra/snowflake"
)

// broker 已确认但回写持续失败时允许补发，旧认领不能覆盖新状态。
func TestOutboxRecoveryAfterBrokerAck(t *testing.T) {
	ctx := t.Context()
	broker := kafkatest.NewMockBroker(t, kafkatest.SeedTopics(1, "topic"))
	pub := kafkatest.NewPublisher(t, broker)
	defer func() {
		if err := pub.Close(); err != nil {
			t.Error(err)
		}
	}()
	db, cleanup := dbtest.New(t, dbtest.WithSQLFiles(eventSchema(t)))
	defer cleanup()
	runner := tx.NewLocalRunner(db)
	transport := eventkafka.Transport{Sender: pub}
	runtime := cfg.Runtime{ServiceName: "svc", SentThreadCount: 1}
	rows := repo.NewOutboxRepo(db)
	generator, err := snowflake.NewGenerator(1)
	if err != nil {
		t.Fatal(err)
	}
	dlq := outbox.NewDlqHandler(runtime, rows, repo.NewOutboxDlqRepo(db), transport, runner, generator)
	deliver := func(row model.SysEventOutbox) {
		t.Helper()
		p, err := outbox.NewProcessor(runtime, rows, dlq, transport, runner, ctx)
		if err != nil {
			t.Fatal(err)
		}
		p.Offer(ctx, row)
		if err := p.Drain(ctx); err != nil {
			t.Fatal(err)
		}
	}
	fetched := time.Now().Add(-time.Minute)
	row := model.SysEventOutbox{
		ServiceName: runtime.ServiceName, EventID: "recovery", Topic: "topic",
		Status: model.OutboxStatusFetched, FetchTime: &fetched,
	}
	row.ID = 305
	if err := dbtest.Insert(db, &row); err != nil {
		t.Fatal(err)
	}
	unavailable := errors.New("writeback unavailable")
	var failures int
	var recovered bool
	dbtest.BeforeSQL(db, func(ctx context.Context, q string) error {
		if !strings.HasPrefix(q, "UPDATE ") {
			return nil
		}
		if strings.Contains(q, "sent_time=") && !recovered {
			failures++
			return unavailable
		}
		return nil
	})
	deliver(row)
	if failures == 0 {
		t.Fatal("未触发回写失败")
	}
	recovered = true
	var stalled model.SysEventOutbox
	if err := dbtest.Read(db, &stalled, "delete_time IS NULL AND id=?", row.ID); err != nil || stalled.Status != model.OutboxStatusFetched || stalled.FetchToken == "" {
		t.Fatalf("failed claim: %+v %v", stalled, err)
	}
	if n, err := rows.ResetFetchedTimeout(ctx, row.ServiceName, time.Now().Add(time.Minute), 10); err != nil || n != 1 {
		t.Fatalf("reset: %d %v", n, err)
	}
	ids, token, err := rows.MarkFetchedBatch(ctx, []int64{row.ID}, time.Now())
	if err != nil || len(ids) != 1 || token == "" || token == stalled.FetchToken {
		t.Fatalf("reclaim: %v %v", ids, err)
	}
	if updated, err := rows.MarkSentSuccess(ctx, row.ID, time.Now(), stalled.FetchToken); err != nil || updated {
		t.Fatalf("stale write: %v %v", updated, err)
	}
	row.FetchToken = token
	deliver(row)
	var saved model.SysEventOutbox
	if err = dbtest.Read(db, &saved, "delete_time IS NULL AND id=?", row.ID); err != nil || saved.Status != model.OutboxStatusSentSuccess {
		t.Fatalf("final state: %+v %v", saved, err)
	}
	probe, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	conn, err := kg.DialLeader(probe, "tcp", broker.Addr(), row.Topic, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()
	if err = conn.SetDeadline(time.Now().Add(5 * time.Second)); err != nil {
		t.Fatal(err)
	}
	end, err := conn.ReadLastOffset()
	if err != nil || end != 2 {
		t.Fatalf("broker end offset=%d err=%v", end, err)
	}
	t.Logf("writeback failures=%d broker end offset=%d status=%s", failures, end, saved.Status)
}
