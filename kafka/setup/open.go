package kafkasetup

import (
	"context"

	"github.com/hwwadmin/yomi-boot-infra/kafka"
	broker "github.com/hwwadmin/yomi-boot-infra/kafka/contract"
	"github.com/hwwadmin/yomi-boot/app"
)

func OpenPublisher(ctx context.Context, r *app.Runtime, c BootConfig) (broker.Sender, error) {
	pub, err := kafka.NewPublisher(ctx, c.ToPublisherConfig())
	if err != nil {
		return nil, err
	}
	r.Manage("kafka-publisher", app.Hooks{Drain: pub.Drain, Close: func(context.Context) error { return pub.Close() }})
	return pub, nil
}

func OpenConsumer(ctx context.Context, r *app.Runtime, c BootConfig) (broker.Subscriptions, error) {
	manager, err := kafka.NewConsumerManager(ctx, c.ToConsumerManagerConfig())
	if err != nil {
		return nil, err
	}
	r.Manage("kafka-consumer", app.Hooks{Close: manager.CloseContext})
	return manager, nil
}
