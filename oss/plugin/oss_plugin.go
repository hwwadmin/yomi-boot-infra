package ossplugin

import (
	"context"

	"github.com/hwwadmin/yomi-boot-infra/oss"
	storage "github.com/hwwadmin/yomi-boot-infra/oss/contract"
	"github.com/hwwadmin/yomi-boot/plugin"
)

const Name = "oss"

func Definition() plugin.Definition {
	return plugin.Configured(Name, SectionKey, func(c *BootConfig) plugin.Spec {
		if !c.EnabledOrDefault() {
			return plugin.Disabled(SectionKey + ".enabled=false")
		}
		return plugin.Value(storage.Primary, nil, func(context.Context, plugin.Scope) (storage.Storage, error) { return oss.New(c.ToConfig()) }, nil)
	}).ActivatedBy(SectionKey + ".enabled")
}
