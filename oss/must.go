// Package oss Fail Fast 初始化
//
// @author zwei
package oss

import (
	storage "github.com/hwwadmin/yomi-boot-infra/oss/contract"
	"github.com/hwwadmin/yomi-boot/logger"
)

// MustNew 创建 Storage，失败时 log + panic
func MustNew(cfg Config) storage.Storage {
	store, err := New(cfg)
	if err != nil {
		logger.ErrorWithoutCtx("oss 初始化失败", "error", err)
		panic(err)
	}
	return store
}
