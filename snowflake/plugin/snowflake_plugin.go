package snowflakeplugin

import (
	"context"

	"github.com/hwwadmin/yomi-boot-infra/snowflake"
	ids "github.com/hwwadmin/yomi-boot-infra/snowflake/contract"
	"github.com/hwwadmin/yomi-boot/plugin"
)

const Name = "snowflake"

func Definition() plugin.Definition {
	return plugin.Configured(Name, SectionKey, func(c *BootConfig) plugin.Spec {
		return plugin.Value(ids.Primary, nil, func(context.Context, plugin.Scope) (snowflake.Generator, error) {
			return snowflake.NewGenerator(int64(c.ToConfig().WorkerID))
		}, nil)
	})
}
