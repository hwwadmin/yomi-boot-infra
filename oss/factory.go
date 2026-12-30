// Package oss New 构造函数：按 provider 分发实现。
//
// @author zwei
package oss

import (
	storage "github.com/hwwadmin/yomi-boot-infra/oss/contract"
	"github.com/hwwadmin/yomi-boot/errs"
)

// New 根据配置创建 Storage
func New(cfg Config) (storage.Storage, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	switch cfg.Provider {
	case ProviderRustFS:
		return newRustFSStorage(cfg)
	case ProviderS3:
		return newS3Client(cfg, cfg.S3, "S3")
	case ProviderAliOSS:
		return newAliOSSStorage(cfg)
	default:
		// validate 已覆盖，此处为防御
		return nil, errs.Sentinel(storage.ErrInvalidArgument)
	}
}
