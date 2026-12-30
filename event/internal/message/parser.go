// Package message 提供消息队列事件解析能力
//
// @author zwei
package message

import (
	"context"
	"encoding/json"
	"unicode/utf8"

	"github.com/hwwadmin/yomi-boot-infra/eventapi/wire"
	"github.com/hwwadmin/yomi-boot/errs"
	"github.com/hwwadmin/yomi-boot/logger"
)

// ParseAndValidate 解析并校验消息队列事件
//
// requireEventID 为 true 时 eventId 必填；校验失败时 valid=false，调用方应丢弃消息
func ParseAndValidate(message []byte, requireEventID bool) (wire.Event, bool) {
	if len(message) == 0 {
		logger.WarnWithoutCtx("[消息队列事件]消息为空，已被抛弃")
		return wire.Event{}, false
	}

	var evt wire.Event
	if err := json.Unmarshal(message, &evt); err != nil {
		logger.ErrorWithoutCtx("[消息队列事件]反序列化异常，已被抛弃", "message", string(message), "error", err)
		return wire.Event{}, false
	}
	if evt.Topic == "" {
		logger.ErrorWithoutCtx("[消息队列事件] topic 为空，已被抛弃", "message", string(message))
		return wire.Event{}, false
	}
	if utf8.RuneCountInString(evt.Topic) > MaxTopicLen {
		logger.ErrorWithoutCtx("[消息队列事件] topic 超过列宽，已被抛弃",
			"topicLen", utf8.RuneCountInString(evt.Topic), "max", MaxTopicLen)
		return wire.Event{}, false
	}
	if requireEventID && evt.EventID == "" {
		logger.ErrorWithoutCtx("[消息队列事件] eventId 为空，已被抛弃", "message", string(message))
		return wire.Event{}, false
	}
	if utf8.RuneCountInString(evt.EventID) > MaxEventIDLen {
		logger.ErrorWithoutCtx("[消息队列事件] eventId 超过列宽，已被抛弃",
			"eventIdLen", utf8.RuneCountInString(evt.EventID), "max", MaxEventIDLen)
		return wire.Event{}, false
	}
	return evt, true
}

// Invoke 调用业务处理函数并捕获 panic，转为可记账的普通错误
func Invoke(fn func(ctx context.Context, evt wire.Event) error, ctx context.Context, evt wire.Event) (err error) {
	defer func() {
		if r := recover(); r != nil {
			err = errs.Newf("事件处理 panic: %v", r)
		}
	}()
	return fn(ctx, evt)
}

const (
	MaxEventIDLen = 100
	MaxTopicLen   = 200
)
