package aes

import (
	"github.com/hwwadmin/yomi-boot-infra/crypto/internal/pkcs7"
	"github.com/hwwadmin/yomi-boot/errs"
)

// pkcs7Pad 按 PKCS7 填充到 blockSize 整数倍
func pkcs7Pad(plain []byte, blockSize int) ([]byte, error) {
	out, err := pkcs7.Pad(plain, blockSize)
	if err != nil {
		return nil, errs.Wrap(err, "aes: pad")
	}
	return out, nil
}

// pkcs7Unpad 去除 PKCS7 填充
func pkcs7Unpad(data []byte, blockSize int) ([]byte, error) {
	out, err := pkcs7.Unpad(data, blockSize)
	if err != nil {
		return nil, errs.Sentinel(ErrOpen)
	}
	return out, nil
}
