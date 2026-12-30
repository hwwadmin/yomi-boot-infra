package redisstreamsetup

import (
	"context"
	"time"

	redisv9 "github.com/redis/go-redis/v9"

	"github.com/hwwadmin/yomi-boot-infra/redisstream"
	stream "github.com/hwwadmin/yomi-boot-infra/redisstream/contract"
	"github.com/hwwadmin/yomi-boot/app"
)

func OpenPublisher(ctx context.Context, r *app.Runtime, c BootConfig, client *redisv9.Client) (stream.Sender, error) {
	pub, err := redisstream.NewManagedPublisher(ctx, c.publisherConfig(), client)
	if err != nil {
		return nil, err
	}
	r.Manage("redisstream-publisher", app.Hooks{Drain: pub.Drain, Close: func(context.Context) error { return pub.Close() }})
	return pub, nil
}

func OpenConsumer(r *app.Runtime, c BootConfig, client *redisv9.Client) (stream.Subscriptions, error) {
	cfg := c.consumerConfig()
	if err := r.ValidateIntakeBlock(time.Duration(cfg.BlockMS) * time.Millisecond); err != nil {
		return nil, err
	}
	manager, err := redisstream.NewSubscriptions(cfg, client)
	if err != nil {
		return nil, err
	}
	r.Manage("redisstream-consumer", app.Hooks{Close: func(context.Context) error { return manager.Close() }})
	return manager, nil
}
