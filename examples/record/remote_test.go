package record_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/hwwadmin/yomi-boot-infra/httprecord"
	"github.com/hwwadmin/yomi-boot-infra/httprecord/accesslog"
	records "github.com/hwwadmin/yomi-boot-infra/httprecord/setup"
	broker "github.com/hwwadmin/yomi-boot-infra/kafka/contract"
	kafkarecord "github.com/hwwadmin/yomi-boot-infra/recordkafka/setup"
	streamrecord "github.com/hwwadmin/yomi-boot-infra/recordstream/setup"
	stream "github.com/hwwadmin/yomi-boot-infra/redisstream/contract"
	"github.com/hwwadmin/yomi-boot/app"
	"github.com/hwwadmin/yomi-boot/task"
	"github.com/hwwadmin/yomi-boot/traceid"
)

const (
	parent  = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
	payload = `{"path":"/test","traceparent":"` + parent + `"}`
)

type kafkaSub struct{}

func (kafkaSub) Subscribe(_ context.Context, g task.Gate, id string, c broker.ConsumerConfig, handler broker.ConsumeHandler) error {
	if id != "httprecord" || len(c.Topics) != 1 || c.Topics[0] != "test-log" || c.GroupID != "worker-httprecord" || c.MaxHandlerRetries == nil || *c.MaxHandlerRetries != 0 {
		return fmt.Errorf("subscription %s %+v", id, c)
	}
	return g.Serve(id, func(w task.Work) error {
		if err := task.WaitReady(w.Intake, g.Ready()); err != nil {
			return err
		}
		if handler(w.Active, broker.Message{Value: []byte(payload)}) != broker.ConsumeOK {
			return errors.New("no Kafka ack")
		}
		<-w.Intake.Done()
		return nil
	})
}

type streamSub struct{}

func (streamSub) Subscribe(_ context.Context, g task.Gate, id string, c stream.GroupConfig, handler stream.Handler) error {
	if id != "httprecord" || c.Stream != "test-log" || c.Group != "worker-httprecord" || !strings.HasPrefix(c.Consumer, "worker-") || c.Start != "$" {
		return fmt.Errorf("subscription %s %+v", id, c)
	}
	return g.Serve(id, func(w task.Work) error {
		if err := task.WaitReady(w.Intake, g.Ready()); err != nil {
			return err
		}
		if handler(w.Active, stream.Entry{Values: map[string]string{stream.PayloadField: payload}}) != stream.HandleAck {
			return errors.New("no Stream ack")
		}
		<-w.Intake.Done()
		return nil
	})
}

func TestStandaloneRecordConsumer(t *testing.T) {
	for _, name := range []string{"kafka", "redis_stream"} {
		t.Run(name, func(t *testing.T) {
			var received bool
			runtime := app.New(app.Options{}, func(_ context.Context, r *app.Runtime) error {
				sub := records.NewSubscription("worker", httprecord.ConsumerConfig{}, func(ctx context.Context, rec *accesslog.Record) accesslog.Result {
					received = rec.Path == "/test" && traceid.FromContext(ctx) == parent
					r.RequestStop(nil)
					return accesslog.HandleOK()
				})
				if name == "kafka" {
					zero := 0
					return kafkarecord.Subscribe(r, kafkaSub{}, sub, kafkarecord.Options{Topic: "test-log", MaxRetry: &zero})
				}
				return streamrecord.Subscribe(r, streamSub{}, sub, streamrecord.Options{Stream: "test-log", StreamStart: "$"})
			})
			ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
			defer cancel()
			if err := runtime.Run(ctx); err != nil || !received {
				t.Fatal(received, err)
			}
		})
	}
}

type kafkaSender struct {
	broker.Sender
	destination string
}

func (s *kafkaSender) PublishAsync(_ context.Context, req broker.PublishRequest) error {
	s.destination = req.Topic
	return nil
}

type streamSender struct {
	stream.Sender
	destination string
}

func (s *streamSender) AddJSONAsync(_ context.Context, stream string, _ any) error {
	s.destination = stream
	return nil
}

func TestStandaloneRecordPublisher(t *testing.T) {
	k, r := &kafkaSender{}, &streamSender{}
	for _, tc := range []struct {
		service     accesslog.Service
		destination *string
	}{
		{kafkarecord.Publisher(k, kafkarecord.Options{Topic: "test-log"}), &k.destination},
		{streamrecord.Publisher(r, streamrecord.Options{Stream: "test-log"}), &r.destination},
	} {
		tc.service.Handle(t.Context(), &accesslog.Record{Path: "/test"})
		if *tc.destination != "test-log" {
			t.Fatal(*tc.destination)
		}
	}
}

func TestInvalidRecordOptions(t *testing.T) {
	neg := -1
	sub := records.NewSubscription("example", httprecord.ConsumerConfig{}, func(context.Context, *accesslog.Record) accesslog.Result { return accesslog.HandleOK() })
	if err := kafkarecord.Subscribe(nil, kafkaSub{}, sub, kafkarecord.Options{MaxRetry: &neg}); err == nil {
		t.Fatal("negative retry count accepted")
	}
	if err := streamrecord.Subscribe(nil, streamSub{}, sub, streamrecord.Options{StreamStart: "bad"}); err == nil {
		t.Fatal("invalid stream start accepted")
	}
}
