package aes

import "github.com/hwwadmin/yomi-boot/errs"

// ErrOpen 表示解密失败（认证失败、密文过短或 padding 非法）
var ErrOpen = errs.NewNoStack("aes: open failed")
