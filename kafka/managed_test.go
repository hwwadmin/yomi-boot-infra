package kafka

import (
	"context"
	"errors"
	"strings"
	"testing"

	kafkago "github.com/segmentio/kafka-go"

	kafkaapi "github.com/hwwadmin/yomi-boot-infra/kafka/contract"
	"github.com/hwwadmin/yomi-boot/app"
	"github.com/hwwadmin/yomi-boot/task"
)

func TestManagedStopDuringHandler(t *testing.T) {
	for _, tc := range []struct {
		outcome kafkaapi.ConsumeResult
		commit  bool
	}{
		{kafkaapi.ConsumeOK, true}, {kafkaapi.ConsumeDrop, true}, {kafkaapi.ConsumeRetry, false}, {kafkaapi.ConsumeRetryManaged, false},
	} {
		t.Run(tc.outcome.String(), func(t *testing.T) {
			intake, stop := context.WithCancel(t.Context())
			defer stop()
			var admitted, committed bool
			reader := &scriptedReader{onCommit: func() {
				if !admitted {
					t.Error("released admission before commit")
				}
				committed = true
			}}
			c := consumer{reader: reader, work: &task.Work{Intake: intake, Active: t.Context(), Admit: func() (func(), bool) {
				admitted = true
				return func() { admitted = false }, true
			}}}
			calls := 0
			err := c.processFetched(intake, func(ctx context.Context, _ kafkaapi.Message) kafkaapi.ConsumeResult {
				calls++
				stop()
				if ctx.Err() != nil || !admitted {
					t.Error("in-flight handler interrupted")
				}
				return tc.outcome
			}, kafkago.Message{Offset: 1})
			if calls != 1 || admitted || committed != tc.commit || (tc.commit && err != nil) || (!tc.commit && !errors.Is(err, context.Canceled)) {
				t.Fatalf("calls=%d committed=%v admitted=%v err=%v", calls, committed, admitted, err)
			}
		})
	}
}

type subscriptionWorker struct {
	manager *consumerManager
}

func (w *subscriptionWorker) Start(ctx context.Context, g task.Group) error {
	return w.manager.Subscribe(ctx, g, "orders", kafkaapi.ConsumerConfig{Topics: []string{"orders"}, GroupID: "group"}, func(context.Context, kafkaapi.Message) kafkaapi.ConsumeResult { return kafkaapi.ConsumeOK })
}

func TestDuplicateSubscriptionRollsBackBeforeReaderOpens(t *testing.T) {
	m := &consumerManager{runtimeCfg: consumerRuntime{brokers: []string{"localhost:9092"}}, entries: make(map[string]*consumerEntry)}
	for range 2 {
		r := app.New(app.Options{}, func(_ context.Context, r *app.Runtime) error {
			for _, id := range []string{"alpha", "beta"} {
				w := &subscriptionWorker{manager: m}
				r.Manage(id, app.Hooks{Entry: true, Start: w.Start})
			}
			return nil
		})
		err := r.Run(t.Context())
		if !errors.Is(err, app.ErrPhase) || !strings.Contains(err.Error(), "beta") || !strings.Contains(err.Error(), "已存在") || len(m.entries) != 0 || r.Snapshot().Tasks["alpha"] != 0 {
			t.Fatal(err, r.Snapshot())
		}
	}
}

func TestRejectedAdmissionDoesNotConsumeOrCommit(t *testing.T) {
	c := consumer{
		reader: &scriptedReader{onCommit: func() { t.Error("committed after stop") }},
		work:   &task.Work{Admit: func() (func(), bool) { return nil, false }},
	}
	err := c.processFetched(t.Context(), func(context.Context, kafkaapi.Message) kafkaapi.ConsumeResult {
		t.Error("handler ran after stop")
		return kafkaapi.ConsumeOK
	}, kafkago.Message{})
	if !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}
