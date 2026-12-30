// Package kafkarecord 通过 Kafka 发布和消费访问记录。
package kafkarecord

import (
	"context"
	"errors"
	"strings"

	"github.com/hwwadmin/yomi-boot-infra/httprecord"
	"github.com/hwwadmin/yomi-boot-infra/httprecord/accesslog"
	records "github.com/hwwadmin/yomi-boot-infra/httprecord/contract"
	httprecordplugin "github.com/hwwadmin/yomi-boot-infra/httprecord/plugin"
	broker "github.com/hwwadmin/yomi-boot-infra/kafka/contract"
	"github.com/hwwadmin/yomi-boot-infra/recordkafka"
	"github.com/hwwadmin/yomi-boot/capability"
	"github.com/hwwadmin/yomi-boot/plugin"
)

func Backend() httprecordplugin.Backend {
	return httprecordplugin.Backend{Provider: "kafka", Publisher: httprecordplugin.WithOptions(publisher), Consumer: httprecordplugin.WithOptions(consumer)}
}

func publisher(_ httprecord.ConsumerConfig, opts options) (plugin.Spec, error) {
	return plugin.Value(records.Service, []capability.Port{broker.Publish.Port()}, func(_ context.Context, s plugin.Scope) (accesslog.Service, error) {
		return recordkafka.NewKafkaHttpRecordService(plugin.MustGet(s, broker.Publish), opts.destination()), nil
	}, nil), nil
}

func consumer(cfg httprecord.ConsumerConfig, opts options) (plugin.Spec, error) {
	if n := opts.MaxRetry; n != nil && *n < 0 {
		return plugin.Spec{}, errors.New("http_record.backend.max_retry 不能小于 0")
	}
	return httprecordplugin.Subscriber(broker.Consumers, cfg, func(sub broker.Subscriptions, s httprecordplugin.Subscription) plugin.StartFunc {
		retries := (recordkafka.KafkaRecordConsumerConfig{MaxRetries: opts.MaxRetry}).MaxRetriesOrDefault()
		return func(ctx context.Context, g plugin.Tasks) error {
			return sub.Subscribe(ctx, g, recordkafka.KafkaConsumerID, broker.ConsumerConfig{
				Topics: []string{opts.destination()}, GroupID: s.Group, MaxHandlerRetries: &retries,
			}, recordkafka.KafkaHandler(s.Handler))
		}
	}), nil
}

type options struct {
	Topic    string `mapstructure:"topic"`
	MaxRetry *int   `mapstructure:"max_retry"`
}

func (o options) destination() string {
	if name := strings.TrimSpace(o.Topic); name != "" {
		return name
	}
	return "yomi.http.record"
}
