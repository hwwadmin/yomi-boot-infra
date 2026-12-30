package standard

import (
	"context"
	"fmt"

	"github.com/hwwadmin/yomi-boot-infra/httprecord"
	"github.com/hwwadmin/yomi-boot-infra/httprecord/accesslog"
	records "github.com/hwwadmin/yomi-boot-infra/httprecord/setup"
	kafkarecord "github.com/hwwadmin/yomi-boot-infra/recordkafka/setup"
	streamrecord "github.com/hwwadmin/yomi-boot-infra/recordstream/setup"
	preset "github.com/hwwadmin/yomi-boot-infra/standard"
	"github.com/hwwadmin/yomi-boot/app"
	"github.com/hwwadmin/yomi-boot/config"
	"github.com/hwwadmin/yomi-boot/web"
)

// New 使用示例路由和记录处理器启动服务。业务项目可直接在 Open 返回后构造路由。
func New(c Config, routes web.Routing, handler accesslog.Handler) *app.Runtime {
	return app.New(app.Options{}, func(ctx context.Context, r *app.Runtime) error {
		s, err := Open(ctx, r, c)
		if err != nil {
			return err
		}
		service, err := s.records(r, c.Record, handler)
		if err != nil {
			return err
		}
		listener, err := preset.NewListener(c.Config, s.Services, routes, service)
		if err != nil {
			return err
		}
		web.Serve(r, listener, s.Log.BindContext)
		return nil
	})
}

func (s *Services) records(r *app.Runtime, c records.BootConfig, handler accesslog.Handler) (accesslog.Service, error) {
	if !c.Enabled && !c.Subscribe() {
		return nil, nil
	}
	if (c.Subscribe() || c.ProviderOrDefault() == httprecord.ProviderMemory) && handler == nil {
		return nil, fmt.Errorf("http_record: missing handler")
	}
	var sub records.Subscription
	if c.Subscribe() {
		sub = records.NewSubscription(s.App.Name(), c.Consumer, handler)
		sub.Bind = s.Log.BindContext
	}
	var service accesslog.Service
	var err error
	switch c.ProviderOrDefault() {
	case httprecord.ProviderMemory:
		opts, err := c.MemoryConfig()
		if err != nil {
			return nil, err
		}
		return records.OpenMemory(r, opts, handler, s.Log.BindContext)
	case "kafka":
		var opts kafkarecord.Options
		if err := config.Decode(c.Backend, &opts); err != nil {
			return nil, err
		}
		if c.Enabled {
			if s.Kafka == nil {
				return nil, fmt.Errorf("http_record requires kafka.publisher_enabled")
			}
			service = kafkarecord.Publisher(s.Kafka, opts)
		}
		if c.Subscribe() {
			err = kafkarecord.Subscribe(r, s.Consumers, sub, opts)
		}
	case "redis_stream":
		var opts streamrecord.Options
		if err := config.Decode(c.Backend, &opts); err != nil {
			return nil, err
		}
		if c.Enabled {
			if s.Streams == nil {
				return nil, fmt.Errorf("http_record requires redis_stream.publisher_enabled")
			}
			service = streamrecord.Publisher(s.Streams, opts)
		}
		if c.Subscribe() {
			err = streamrecord.Subscribe(r, s.Readers, sub, opts)
		}
	default:
		return nil, fmt.Errorf("http_record: unsupported provider %q", c.Provider)
	}
	return service, err
}
