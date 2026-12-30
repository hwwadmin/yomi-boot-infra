// Package kafkarecord 通过 Kafka 发布和消费访问记录。
package kafkarecord

import (
	"context"
	"errors"
	"strings"

	"github.com/hwwadmin/yomi-boot-infra/httprecord/accesslog"
	records "github.com/hwwadmin/yomi-boot-infra/httprecord/setup"
	broker "github.com/hwwadmin/yomi-boot-infra/kafka/contract"
	"github.com/hwwadmin/yomi-boot-infra/recordkafka"
	"github.com/hwwadmin/yomi-boot/app"
	"github.com/hwwadmin/yomi-boot/task"
)

func Publisher(sender broker.Sender, opts Options) accesslog.Service {
	return recordkafka.NewKafkaHttpRecordService(sender, opts.destination())
}

func Subscribe(r *app.Runtime, sub broker.Subscriptions, s records.Subscription, opts Options) error {
	if sub == nil || s.Handler == nil {
		return errors.New("http_record: missing subscription or handler")
	}
	if n := opts.MaxRetry; n != nil && *n < 0 {
		return errors.New("http_record.backend.max_retry 不能小于 0")
	}
	retries := (recordkafka.KafkaRecordConsumerConfig{MaxRetries: opts.MaxRetry}).MaxRetriesOrDefault()
	r.Manage("httprecord-consumer", app.Hooks{
		Entry: true,
		Bind:  s.Bind,
		Start: func(ctx context.Context, g task.Group) error {
			return sub.Subscribe(ctx, g, recordkafka.KafkaConsumerID, broker.ConsumerConfig{
				Topics: []string{opts.destination()}, GroupID: s.Group, MaxHandlerRetries: &retries,
			}, recordkafka.KafkaHandler(s.Handler))
		},
	})
	return nil
}

type Options struct {
	Topic    string `mapstructure:"topic"`
	MaxRetry *int   `mapstructure:"max_retry"`
}

func (o Options) destination() string {
	if name := strings.TrimSpace(o.Topic); name != "" {
		return name
	}
	return "yomi.http.record"
}
