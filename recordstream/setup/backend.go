// Package streamrecord 通过 Redis Stream 发布和消费访问记录。
package streamrecord

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"

	"github.com/hwwadmin/yomi-boot-infra/httprecord/accesslog"
	records "github.com/hwwadmin/yomi-boot-infra/httprecord/setup"
	"github.com/hwwadmin/yomi-boot-infra/recordstream"
	stream "github.com/hwwadmin/yomi-boot-infra/redisstream/contract"
	"github.com/hwwadmin/yomi-boot/app"
	"github.com/hwwadmin/yomi-boot/task"
)

func Publisher(sender stream.Sender, opts Options) accesslog.Service {
	return recordstream.NewRedisStreamHttpRecordService(sender, opts.destination())
}

func Subscribe(r *app.Runtime, sub stream.Subscriptions, s records.Subscription, opts Options) error {
	if sub == nil || s.Handler == nil {
		return errors.New("http_record: missing subscription or handler")
	}
	start, err := recordstream.StreamStart(opts.StreamStart)
	if err != nil {
		return err
	}
	name := redisConsumerName(s.AppName)
	r.Manage("httprecord-consumer", app.Hooks{
		Entry: true,
		Bind:  s.Bind,
		Start: func(ctx context.Context, g task.Group) error {
			return sub.Subscribe(ctx, g, recordstream.RedisStreamConsumerID, stream.GroupConfig{
				Stream: opts.destination(), Group: s.Group, Consumer: name, Start: start,
			}, recordstream.RedisStreamHandler(s.Handler))
		},
	})
	return nil
}

// redisConsumerName 生成同组内唯一的消费者名：应用名-主机名-进程号
func redisConsumerName(appName string) string {
	name := strings.TrimSpace(appName)
	if name == "" {
		name = "httprecord"
	}
	host, err := os.Hostname()
	if err != nil || host == "" {
		host = "unknown"
	}
	return fmt.Sprintf("%s-%s-%d", name, host, os.Getpid())
}

type Options struct {
	Stream      string `mapstructure:"stream"`
	StreamStart string `mapstructure:"stream_start"`
}

func (o Options) destination() string {
	if name := strings.TrimSpace(o.Stream); name != "" {
		return name
	}
	return "yomi.http.record"
}
