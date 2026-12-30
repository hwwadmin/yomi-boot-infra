// Package kafkarecord 通过 Kafka 发布和消费访问记录。
package kafkarecord

import (
	"context"
	"errors"

	"github.com/hwwadmin/yomi-boot-infra/httprecord"
	"github.com/hwwadmin/yomi-boot-infra/httprecord/accesslog"
	records "github.com/hwwadmin/yomi-boot-infra/httprecord/contract"
	httprecordplugin "github.com/hwwadmin/yomi-boot-infra/httprecord/plugin"
	"github.com/hwwadmin/yomi-boot-infra/kafka"
	broker "github.com/hwwadmin/yomi-boot-infra/kafka/contract"
	"github.com/hwwadmin/yomi-boot-infra/recordkafka"
	"github.com/hwwadmin/yomi-boot/plugin"
)

func Backend() httprecordplugin.Backend {
	return httprecordplugin.Backend{Provider: httprecord.ProviderKafka, Publisher: publisher, Consumer: consumer}
}

func publisher(cfg httprecord.Config) (plugin.Spec, error) {
	return plugin.Value(records.Service, []plugin.Port{broker.Publish.Port()}, func(_ context.Context, s plugin.Scope) (accesslog.Service, error) {
		return recordkafka.NewKafkaHttpRecordService(plugin.MustGet(s, broker.Publish), cfg.KafkaTopicOrDefault()), nil
	}, nil), nil
}

func consumer(cfg httprecord.Config) (plugin.Spec, error) {
	if n := cfg.Consumer.MaxRetry; n != nil && *n < 0 {
		return plugin.Spec{}, errors.New("http_record.consumer.max_retry 不能小于 0")
	}
	return httprecordplugin.Subscriber(broker.Consumers, cfg.Consumer, func(sub kafka.Subscriptions, s httprecordplugin.Subscription) plugin.StartFunc {
		retries := (recordkafka.KafkaRecordConsumerConfig{MaxRetries: cfg.Consumer.MaxRetry}).MaxRetriesOrDefault()
		return func(ctx context.Context, g plugin.Tasks) error {
			return sub.Subscribe(ctx, g, recordkafka.KafkaConsumerID, kafka.ConsumerConfig{
				Topics: []string{cfg.KafkaTopicOrDefault()}, GroupID: s.Group, MaxHandlerRetries: &retries,
			}, recordkafka.KafkaHandler(s.Handler))
		}
	}), nil
}
