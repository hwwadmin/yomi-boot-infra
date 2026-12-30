// Package storage 定义对象存储相关的 sentinel 错误。
//
// @author zwei
package storage

import "github.com/hwwadmin/yomi-boot/errs"

var (
	// ErrNotFound 对象不存在（GetObject / StatObject）
	ErrNotFound = errs.NewNoStack("oss: 对象不存在")

	// ErrInvalidArgument 参数无效（空 bucket/key/uri、expiry 非法、public_base_url 未配置等）
	ErrInvalidArgument = errs.NewNoStack("oss: 参数无效")
)
