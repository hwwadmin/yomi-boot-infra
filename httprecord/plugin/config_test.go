package httprecordplugin

import (
	"testing"

	"github.com/hwwadmin/yomi-boot-infra/httprecord"
)

// TestConfigProviderOrDefault 验证提供商默认值与规范化
func TestConfigProviderOrDefault(t *testing.T) {
	cases := []struct {
		provider string
		want     string
	}{
		{provider: "", want: httprecord.ProviderMemory},
		{provider: "  ", want: httprecord.ProviderMemory},
		{provider: "Kafka", want: "kafka"},
		{provider: " redis_stream ", want: "redis_stream"},
	}
	for _, tc := range cases {
		if got := (BootConfig{Provider: tc.provider}).ProviderOrDefault(); got != tc.want {
			t.Fatalf("Provider=%q 期望 %q，实际 %q", tc.provider, tc.want, got)
		}
	}
}
