// Package standard 演示如何将基础设施显式装配到标准 HTTP 服务中。
package standard

import (
	dbplugin "github.com/hwwadmin/yomi-boot-infra/database/plugin"
	lockplugin "github.com/hwwadmin/yomi-boot-infra/distlock/plugin"
	eventplugin "github.com/hwwadmin/yomi-boot-infra/event/plugin"
	eventkafkaplugin "github.com/hwwadmin/yomi-boot-infra/eventkafka/plugin"
	httprecordplugin "github.com/hwwadmin/yomi-boot-infra/httprecord/plugin"
	"github.com/hwwadmin/yomi-boot-infra/httprecord/recordhttp"
	idempotencyplugin "github.com/hwwadmin/yomi-boot-infra/idempotency/plugin"
	kafkaplugin "github.com/hwwadmin/yomi-boot-infra/kafka/plugin"
	ossplugin "github.com/hwwadmin/yomi-boot-infra/oss/plugin"
	pprofplugin "github.com/hwwadmin/yomi-boot-infra/pprof/plugin"
	redisratelimitplugin "github.com/hwwadmin/yomi-boot-infra/ratelimit/plugin"
	kafkarecord "github.com/hwwadmin/yomi-boot-infra/recordkafka/plugin"
	streamrecord "github.com/hwwadmin/yomi-boot-infra/recordstream/plugin"
	redisplugin "github.com/hwwadmin/yomi-boot-infra/redis/plugin"
	redisstreamplugin "github.com/hwwadmin/yomi-boot-infra/redisstream/plugin"
	snowflakeplugin "github.com/hwwadmin/yomi-boot-infra/snowflake/plugin"
	tokenapi "github.com/hwwadmin/yomi-boot-infra/token/contract"
	tokenplugin "github.com/hwwadmin/yomi-boot-infra/token/plugin"
	"github.com/hwwadmin/yomi-boot/app"
	"github.com/hwwadmin/yomi-boot/boot"
	"github.com/hwwadmin/yomi-boot/boot/base"
	"github.com/hwwadmin/yomi-boot/capability"
	"github.com/hwwadmin/yomi-boot/plugin"
	"github.com/hwwadmin/yomi-boot/web"
)

// New 演示跨组件装配。实际应用仅注册自身需要的配置与定义。
func New(opts app.Options) (*app.Builder, error) {
	b, err := boot.New(opts)
	if err != nil {
		return nil, err
	}
	if err := b.Section(
		dbplugin.ConfigSection,
		redisplugin.ConfigSection,
		kafkaplugin.ConfigSection,
		redisstreamplugin.ConfigSection,
		tokenplugin.ConfigSection,
		httprecordplugin.HTTPConfigSection(web.Layers),
		eventplugin.ConfigSection,
		snowflakeplugin.ConfigSection,
		idempotencyplugin.ConfigSection,
		redisratelimitplugin.ConfigSection,
		ossplugin.ConfigSection,
		pprofplugin.ConfigSection,
	); err != nil {
		return nil, err
	}
	services := []plugin.Definition{
		pprofplugin.Definition(),
		dbplugin.Definition(),
		redisplugin.ClientDefinition(),
		redisplugin.ServiceDefinition(),
		lockplugin.Definition(),
		redisratelimitplugin.Definition(),
		kafkaplugin.PublisherDefinition(),
		eventkafkaplugin.Definition(),
		kafkaplugin.ConsumerDefinition(),
		redisstreamplugin.PublisherDefinition(),
		redisstreamplugin.ConsumerDefinition(),
		snowflakeplugin.Definition(),
		ossplugin.Definition(),
		dbplugin.TxDefinition(),
		idempotencyplugin.Definition(),
		tokenplugin.Definition(),
		eventplugin.PublisherDefinition(),
		eventplugin.ReceiverDefinition(),
		eventplugin.SchedulerDefinition(),
	}
	services = append(services, httprecordplugin.Definitions(kafkarecord.Backend(), streamrecord.Backend())...)
	for n := range services {
		services[n].Context = []capability.Key[capability.ContextBinder]{base.Log}
	}
	services = append(services, recordhttp.Definition(tokenapi.SessionIdentity), tokenplugin.Middleware(nil))
	if err = b.Use(services...); err != nil {
		return nil, err
	}
	return b, nil
}
