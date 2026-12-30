// HTTP 访问记录配置默认值与校验的单元测试
//
// @author zwei
package httprecord

import (
	"testing"
)

func intPtr(v int) *int    { return &v }
func boolPtr(v bool) *bool { return &v }

// TestConsumerAndMemoryDefaults 验证消费者与内存队列默认值
func TestConsumerAndMemoryDefaults(t *testing.T) {
	if (ConsumerConfig{}).EnabledOrDefault() {
		t.Fatal("未配置 Enabled 默认应为 false")
	}
	if !(ConsumerConfig{Enabled: boolPtr(true)}).EnabledOrDefault() {
		t.Fatal("Enabled=true 应生效")
	}
	if (ConsumerConfig{Enabled: boolPtr(false)}).EnabledOrDefault() {
		t.Fatal("Enabled=false 应生效")
	}
	if got := (MemoryConfig{}).QueueSizeOrDefault(); got != 1024 {
		t.Fatalf("QueueSize 默认期望 1024，实际 %d", got)
	}
	if got := (MemoryConfig{QueueSize: 8}).QueueSizeOrDefault(); got != 8 {
		t.Fatalf("QueueSize 覆盖期望 8，实际 %d", got)
	}
	if got := (MemoryConfig{}).WorkersOrDefault(); got != 2 {
		t.Fatalf("Workers 默认期望 2，实际 %d", got)
	}
	if got := (MemoryConfig{Workers: 5}).WorkersOrDefault(); got != 5 {
		t.Fatalf("Workers 覆盖期望 5，实际 %d", got)
	}
}

// TestResolveBodySizeLimit 验证体积上限解析：nil 与非正数用默认 1MB，正值透传
func TestResolveBodySizeLimit(t *testing.T) {
	if got := (Config{}).MaxRequestBodySizeOrDefault(); got != defaultHTTPRecordMaxRequestBodySize {
		t.Fatalf("未配置请求体上限期望 %d，实际 %d", defaultHTTPRecordMaxRequestBodySize, got)
	}
	if got := (Config{MaxRequestBodySize: intPtr(0)}).MaxRequestBodySizeOrDefault(); got != defaultHTTPRecordMaxRequestBodySize {
		t.Fatalf("显式 0 应回落到默认上限，实际 %d", got)
	}
	if got := (Config{MaxResponseBodySize: intPtr(16)}).MaxResponseBodySizeOrDefault(); got != 16 {
		t.Fatalf("显式 16 期望透传，实际 %d", got)
	}
}

// TestConfigValidateBranches 验证配置校验的各错误分支
func TestConfigValidateBranches(t *testing.T) {
	valid := Config{}
	if err := valid.Validate(); err != nil {
		t.Fatalf("合法配置不应报错: %v", err)
	}

	cases := []struct {
		name string
		cfg  Config
	}{
		{name: "skip_paths 含首尾空格", cfg: Config{SkipPaths: []string{" /a"}}},
		{name: "请求体上限为负", cfg: Config{MaxRequestBodySize: intPtr(-1)}},
		{name: "请求体上限为 0", cfg: Config{MaxRequestBodySize: intPtr(0)}},
		{name: "响应体上限为负", cfg: Config{MaxResponseBodySize: intPtr(-1)}},
		{name: "响应体上限为 0", cfg: Config{MaxResponseBodySize: intPtr(0)}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if err := tc.cfg.Validate(); err == nil {
				t.Fatalf("%s 应返回错误", tc.name)
			}
		})
	}
}

func TestMemoryConfigValidate(t *testing.T) {
	for _, cfg := range []MemoryConfig{{QueueSize: -1}, {Workers: -1}} {
		if err := cfg.Validate(); err == nil {
			t.Fatalf("invalid memory config: %+v", cfg)
		}
	}
}
