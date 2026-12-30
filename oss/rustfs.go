package oss

import (
	"strings"

	storage "github.com/hwwadmin/yomi-boot-infra/oss/contract"
)

const rustfsDefaultRegion = "us-east-1"

// newRustFSStorage 使用 RustFS 的默认区域、端点及路径寻址规则。
func newRustFSStorage(cfg Config) (storage.Storage, error) {
	r := cfg.RustFS
	region := strings.TrimSpace(r.Region)
	if region == "" {
		region = rustfsDefaultRegion
	}
	return newS3Client(cfg, S3Config{
		Region: region, Endpoint: rustFSEndpoint(r.Endpoint, r.UseSSL),
		AccessKeyID: r.AccessKeyID, SecretAccessKey: r.SecretAccessKey, UsePathStyle: true,
	}, "RustFS")
}

// rustFSEndpoint 归一化 RustFS 端点：未带 scheme 时按 useSSL 补 http/https
func rustFSEndpoint(endpoint string, useSSL bool) string {
	endpoint = strings.TrimSpace(endpoint)
	if strings.Contains(endpoint, "://") {
		return endpoint
	}
	if useSSL {
		return "https://" + endpoint
	}
	return "http://" + endpoint
}
