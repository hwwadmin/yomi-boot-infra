package kafka_test

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	kg "github.com/segmentio/kafka-go"

	kafkaapi "github.com/hwwadmin/yomi-boot-infra/kafka/contract"
	"github.com/hwwadmin/yomi-boot-infra/kafka/kafkatest"
	"github.com/hwwadmin/yomi-boot/app"
)

// 重试前停机，重启相同消费组时仍须收到原消息。
func TestManagedKafkaStopBeforeRetry(t *testing.T) {
	const topic = "stop-before-retry"
	broker := kafkatest.NewMockBroker(t, kafkatest.SeedTopics(1, topic))
	publishRaw(t, broker, topic, "order")
	cfg := broker.ConsumerConfig([]string{topic}, "stop-retry")
	retries := 1
	cfg.MaxHandlerRetries = &retries
	ctx, cancel := context.WithTimeout(t.Context(), 25*time.Second)
	defer cancel()
	var calls atomic.Int32
	run := func(result kafkaapi.ConsumeResult) {
		t.Helper()
		var r *app.Runtime
		consumer := &managedConsumer{connection: broker.ConsumerManagerConfig(), config: cfg, handler: func(_ context.Context, msg kafkaapi.Message) kafkaapi.ConsumeResult {
			if msg.Offset != 0 {
				t.Errorf("unexpected offset %d", msg.Offset)
			}
			calls.Add(1)
			r.RequestStop(nil)
			return result
		}}
		r = app.New(app.Options{}, func(ctx context.Context, r *app.Runtime) error {
			if err := consumer.open(ctx); err != nil {
				return err
			}
			r.Manage("consumer", app.Hooks{Entry: true, Start: consumer.Start, Close: consumer.Close})
			return nil
		})
		if err := r.Run(ctx); err != nil {
			t.Fatal(err)
		}
	}
	probe := &kg.Client{Addr: kg.TCP(broker.Addr()), Timeout: 3 * time.Second}
	offset := func() int64 {
		t.Helper()
		res, err := probe.OffsetFetch(ctx, &kg.OffsetFetchRequest{GroupID: cfg.GroupID, Topics: map[string][]int{topic: {0}}})
		if err != nil || res.Error != nil || len(res.Topics[topic]) != 1 || res.Topics[topic][0].Error != nil {
			t.Fatal(err, res)
		}
		return res.Topics[topic][0].CommittedOffset
	}
	run(kafkaapi.ConsumeRetry)
	if got := offset(); got > 0 || calls.Load() != 1 {
		t.Fatalf("stopped offset=%d calls=%d", got, calls.Load())
	}
	run(kafkaapi.ConsumeOK)
	if got := offset(); got != 1 || calls.Load() != 2 {
		t.Fatalf("restarted offset=%d calls=%d", got, calls.Load())
	}
}
