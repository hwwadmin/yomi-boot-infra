package tokenhttp

import (
	"testing"

	"github.com/hwwadmin/yomi-boot-infra/token"
)

// TestShouldSkipValidate 验证跳过校验路径的规范化匹配
func TestShouldSkipValidate(t *testing.T) {
	m := &TokenMiddleware{authConfig: token.Config{SkipValidatePaths: []string{"/public", " /health ", "/"}}}

	cases := []struct {
		path string
		want bool
	}{
		{path: "/public", want: true},
		{path: "/public/", want: true},
		{path: "/health", want: true},
		{path: "/", want: true},
		{path: "", want: false},
		{path: ".", want: false},
		{path: "/api/secure", want: false},
		{path: "/public/other", want: false},
	}
	for _, tc := range cases {
		if got := m.shouldSkipValidate(tc.path); got != tc.want {
			t.Fatalf("shouldSkipValidate(%q) 期望 %v，实际 %v", tc.path, tc.want, got)
		}
	}

	blank := &TokenMiddleware{authConfig: token.Config{SkipValidatePaths: []string{"", "."}}}
	if blank.shouldSkipValidate("/") {
		t.Fatal("空字符串和 . 不能当作根路径 /")
	}
}

// TestExtractToken 验证 Bearer 令牌提取的大小写、空白与裸令牌处理
func TestExtractToken(t *testing.T) {
	cases := []struct {
		header string
		want   string
	}{
		{header: "Bearer abc", want: "abc"},
		{header: "bearer abc", want: "abc"},
		{header: "  Bearer   abc  ", want: "abc"},
		{header: "raw-token", want: "raw-token"},
		{header: "", want: ""},
		{header: "   ", want: ""},
		{header: "Bearer", want: "Bearer"},
		{header: "Bearer    ", want: "Bearer"}, // 无空格分隔按裸令牌返回
	}
	for _, tc := range cases {
		if got := extractToken(tc.header); got != tc.want {
			t.Fatalf("extractToken(%q) 期望 %q，实际 %q", tc.header, tc.want, got)
		}
	}
}
