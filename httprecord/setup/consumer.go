package httprecordsetup

import (
	"context"
	"strings"

	"github.com/hwwadmin/yomi-boot-infra/httprecord"
	"github.com/hwwadmin/yomi-boot-infra/httprecord/accesslog"
	"github.com/hwwadmin/yomi-boot/traceid"
)

// Subscription 将应用名、消费组和链路信息交给具体订阅端。
type Subscription struct {
	AppName string
	Group   string
	Handler accesslog.Handler
	Bind    func(context.Context) context.Context
}

func NewSubscription(name string, cfg httprecord.ConsumerConfig, handler accesslog.Handler) Subscription {
	return Subscription{AppName: name, Group: resolveConsumerGroupID(cfg.GroupID, name), Handler: withTraceparent(handler)}
}

// withTraceparent 把记录中的 TraceParent 注入消费上下文，便于业务日志串联链路
func withTraceparent(handler accesslog.Handler) accesslog.Handler {
	if handler == nil {
		return nil
	}
	return func(ctx context.Context, record *accesslog.Record) accesslog.Result {
		if record != nil && record.TraceParent != "" {
			ctx = traceid.ContextWithTraceparent(ctx, record.TraceParent)
		}
		return handler(ctx, record)
	}
}

// resolveConsumerGroupID 返回消费组：显式配置优先，未配置按 应用名-httprecord 派生
func resolveConsumerGroupID(configured, appName string) string {
	if groupID := strings.TrimSpace(configured); groupID != "" {
		return groupID
	}
	if name := strings.TrimSpace(appName); name != "" {
		return name + "-httprecord"
	}
	return "httprecord"
}
