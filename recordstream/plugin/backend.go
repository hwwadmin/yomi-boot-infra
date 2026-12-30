// Package streamrecord 通过 Redis Stream 发布和消费访问记录。
package streamrecord

import (
	"context"
	"fmt"
	"os"
	"strings"

	"github.com/hwwadmin/yomi-boot-infra/httprecord"
	"github.com/hwwadmin/yomi-boot-infra/httprecord/accesslog"
	records "github.com/hwwadmin/yomi-boot-infra/httprecord/contract"
	httprecordplugin "github.com/hwwadmin/yomi-boot-infra/httprecord/plugin"
	"github.com/hwwadmin/yomi-boot-infra/recordstream"
	stream "github.com/hwwadmin/yomi-boot-infra/redisstream/contract"
	"github.com/hwwadmin/yomi-boot/capability"
	"github.com/hwwadmin/yomi-boot/plugin"
)

func Backend() httprecordplugin.Backend {
	return httprecordplugin.Backend{Provider: "redis_stream", Publisher: httprecordplugin.WithOptions(publisher), Consumer: httprecordplugin.WithOptions(consumer)}
}

func publisher(_ httprecord.ConsumerConfig, opts options) (plugin.Spec, error) {
	return plugin.Value(records.Service, []capability.Port{stream.Publish.Port()}, func(_ context.Context, s plugin.Scope) (accesslog.Service, error) {
		return recordstream.NewRedisStreamHttpRecordService(plugin.MustGet(s, stream.Publish), opts.destination()), nil
	}, nil), nil
}

func consumer(cfg httprecord.ConsumerConfig, opts options) (plugin.Spec, error) {
	start, err := recordstream.StreamStart(opts.StreamStart)
	if err != nil {
		return plugin.Spec{}, err
	}
	return httprecordplugin.Subscriber(stream.Consumers, cfg, func(sub stream.Subscriptions, s httprecordplugin.Subscription) plugin.StartFunc {
		name := redisConsumerName(s.AppName)
		return func(ctx context.Context, g plugin.Tasks) error {
			return sub.Subscribe(ctx, g, recordstream.RedisStreamConsumerID, stream.GroupConfig{
				Stream: opts.destination(), Group: s.Group, Consumer: name, Start: start,
			}, recordstream.RedisStreamHandler(s.Handler))
		}
	}), nil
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

type options struct {
	Stream      string `mapstructure:"stream"`
	StreamStart string `mapstructure:"stream_start"`
}

func (o options) destination() string {
	if name := strings.TrimSpace(o.Stream); name != "" {
		return name
	}
	return "yomi.http.record"
}
