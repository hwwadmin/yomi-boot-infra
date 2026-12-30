// 从仓库根目录执行 go run ./examples/stream-worker，依赖 Redis。
package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"

	redissetup "github.com/hwwadmin/yomi-boot-infra/redis/setup"
	stream "github.com/hwwadmin/yomi-boot-infra/redisstream/contract"
	redisstreamsetup "github.com/hwwadmin/yomi-boot-infra/redisstream/setup"
	"github.com/hwwadmin/yomi-boot/app"
	"github.com/hwwadmin/yomi-boot/config"
	"github.com/hwwadmin/yomi-boot/task"
)

func build(path string, handler stream.Handler) (*app.Runtime, error) {
	var redis redissetup.BootConfig
	var cfg redisstreamsetup.BootConfig
	if err := config.Load(path, config.Bind(redissetup.SectionKey, &redis), config.Bind(redisstreamsetup.SectionKey, &cfg)); err != nil {
		return nil, err
	}
	if !redis.EnabledOrDefault() || !cfg.ConsumerEnabled {
		return nil, fmt.Errorf("orders requires redis and redis_stream.consumer_enabled")
	}
	return app.New(app.Options{}, func(ctx context.Context, r *app.Runtime) error {
		client, err := redissetup.Open(ctx, r, redis.Config)
		if err != nil {
			return err
		}
		consumers, err := redisstreamsetup.OpenConsumer(r, cfg, client)
		if err != nil {
			return err
		}
		r.Manage("orders", app.Hooks{Entry: true, Start: func(ctx context.Context, tasks task.Group) error {
			host, err := os.Hostname()
			if err != nil {
				return err
			}
			return consumers.Subscribe(ctx, tasks, "orders", stream.GroupConfig{
				Stream: "orders", Group: "order-workers", Consumer: fmt.Sprintf("%s-%d", host, os.Getpid()), Start: "0",
			}, handler)
		}})
		return nil
	}), nil
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	runtime, err := build("examples/stream-worker/config.yml", func(_ context.Context, entry stream.Entry) stream.HandleResult {
		log.Printf("processed order message %s", entry.ID)
		return stream.HandleAck
	})
	if err != nil {
		log.Fatal(err)
	}
	if err = runtime.Run(ctx); err != nil {
		log.Fatal(err)
	}
}
