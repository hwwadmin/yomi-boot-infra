package redisratelimit

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	yomiredis "github.com/hwwadmin/yomi-boot-infra/redis"
	"github.com/hwwadmin/yomi-boot-infra/redistest"
	booterrors "github.com/hwwadmin/yomi-boot/errs"
)

// stubRedis 仅实现 RunScript，用于策略单测
type stubRedis struct {
	allowed bool
	err     error
	calls   atomic.Int64
}

// RunScript 实现 RunScript 接口（测试桩）
func (s *stubRedis) RunScript(context.Context, string, []string, ...any) (any, error) {
	s.calls.Add(1)
	if s.allowed {
		return int64(1), s.err
	}
	return int64(0), s.err
}

// testCfg 构造限流测试配置
func testCfg() Config {
	return Config{KeyPrefix: "yomi:rl"}
}

// testRule 构造带故障策略的测试规则
func testRule(policy string) Rule {
	return Rule{Limit: 10, Window: time.Minute, RedisErrorPolicy: policy}
}

// TestNewNoop 验证 Noop 限流器恒放行
func TestNewNoop(t *testing.T) {
	lim := NewNoop()
	if err := lim.Allow(context.Background(), "login:ip:1_2_3_4", Rule{Limit: 1, Window: time.Minute}); err != nil {
		t.Fatalf("Noop 应恒成功: %v", err)
	}
}

// TestNew_InvalidConfig 验证非法配置创建时 panic
func TestNew_InvalidConfig(t *testing.T) {
	defer func() {
		if recover() == nil {
			t.Fatal("非法 Key 前缀应 panic")
		}
	}()
	New(&stubRedis{}, Config{KeyPrefix: "YOMI"})
}

// TestNew_DefaultConfig 验证零值与空白配置按默认值正常构造
func TestNew_DefaultConfig(t *testing.T) {
	if New(&stubRedis{}, Config{}) == nil {
		t.Fatal("零值配置应正常构造")
	}
	if New(&stubRedis{}, Config{KeyPrefix: "  "}) == nil {
		t.Fatal("空白配置应按默认值正常构造")
	}
}

// TestAllow_RateLimited 验证触发限流返回 ErrRateLimited
func TestAllow_RateLimited(t *testing.T) {
	stub := &stubRedis{allowed: false}
	lim := New(stub, testCfg())
	err := lim.Allow(context.Background(), "login:ip:1_2_3_4", testRule(""))
	if !booterrors.Is(err, ErrRateLimited) {
		t.Fatalf("期望 ErrRateLimited，实际 %v", err)
	}
}

// TestAllow_FailOpen 验证 Redis 故障且调用方 ctx 仍有效时 fail_open 放行
func TestAllow_FailOpen(t *testing.T) {
	stub := &stubRedis{err: errors.New("redis down")}
	lim := New(stub, testCfg())
	if err := lim.Allow(context.Background(), "login:ip:1_2_3_4", testRule(RedisErrorPolicyFailOpen)); err != nil {
		t.Fatalf("fail_open 应放行: %v", err)
	}
}

// TestAllow_FailClosed 验证 Redis 故障时 fail_closed 拒绝
func TestAllow_FailClosed(t *testing.T) {
	stub := &stubRedis{err: errors.New("redis down")}
	lim := New(stub, testCfg())
	if err := lim.Allow(context.Background(), "login:ip:1_2_3_4", testRule(RedisErrorPolicyFailClosed)); err == nil {
		t.Fatal("fail_closed 应返回错误")
	}
}

// TestAllow_DefaultPolicyFailClosed 验证空白故障策略按 fail_closed 拒绝
func TestAllow_DefaultPolicyFailClosed(t *testing.T) {
	stub := &stubRedis{err: errors.New("redis down")}
	lim := New(stub, testCfg())
	if err := lim.Allow(context.Background(), "login:ip:1_2_3_4", testRule("  ")); err == nil {
		t.Fatal("空白策略应按 fail_closed 返回错误")
	}
}

// TestAllow_InvalidPolicy 验证非法故障策略不调用 Redis
func TestAllow_InvalidPolicy(t *testing.T) {
	stub := &stubRedis{allowed: true}
	lim := New(stub, testCfg())
	if err := lim.Allow(context.Background(), "login:ip:1_2_3_4", testRule("failopen")); err == nil {
		t.Fatal("非法故障策略应失败")
	}
	if stub.calls.Load() != 0 {
		t.Fatal("非法故障策略不应调用 Redis")
	}
}

// TestAllow_InvalidKey 验证非法 key 不调用 Redis
func TestAllow_InvalidKey(t *testing.T) {
	stub := &stubRedis{allowed: true}
	lim := New(stub, testCfg())
	if err := lim.Allow(context.Background(), "Login:IP", testRule(RedisErrorPolicyFailOpen)); err == nil {
		t.Fatal("大写 key 应失败")
	}
	if err := lim.Allow(context.Background(), "login:ip:1.2.3.4", testRule(RedisErrorPolicyFailOpen)); err == nil {
		t.Fatal("带点的 key 应失败")
	}
	if stub.calls.Load() != 0 {
		t.Fatal("非法 key 不应调用 Redis")
	}
}

// TestAllow_CanceledCtx 验证调用方已取消时不放行、不调用 Redis
func TestAllow_CanceledCtx(t *testing.T) {
	stub := &stubRedis{err: errors.New("redis down")}
	lim := New(stub, testCfg())
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	err := lim.Allow(ctx, "login:ip:1_2_3_4", testRule(RedisErrorPolicyFailOpen))
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("已取消应返回 context.Canceled，实际 %v", err)
	}
	if stub.calls.Load() != 0 {
		t.Fatal("已取消不应调用 Redis")
	}
}

// TestAllow_DeadlineExceeded 验证调用方截止时间已到时不放行
func TestAllow_DeadlineExceeded(t *testing.T) {
	stub := &stubRedis{allowed: true}
	lim := New(stub, testCfg())
	ctx, cancel := context.WithTimeout(context.Background(), time.Nanosecond)
	defer cancel()
	time.Sleep(time.Millisecond)
	err := lim.Allow(ctx, "login:ip:1_2_3_4", testRule(RedisErrorPolicyFailOpen))
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("截止时间已到应返回 context.DeadlineExceeded，实际 %v", err)
	}
	if stub.calls.Load() != 0 {
		t.Fatal("截止时间已到不应调用 Redis")
	}
}

// cancelOnCall 在原语返回时结束调用方 ctx，用来覆盖调用过程中被取消
type cancelOnCall struct {
	stubRedis
	cancel context.CancelFunc
}

func (s *cancelOnCall) RunScript(context.Context, string, []string, ...any) (any, error) {
	s.calls.Add(1)
	s.cancel()
	return nil, context.Canceled
}

// TestAllow_CanceledDuringCall 验证调用过程中 ctx 被取消时不按 fail_open 放行
func TestAllow_CanceledDuringCall(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	stub := &cancelOnCall{cancel: cancel}
	lim := New(stub, testCfg())
	err := lim.Allow(ctx, "login:ip:1_2_3_4", testRule(RedisErrorPolicyFailOpen))
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("调用过程中取消应返回 context.Canceled，实际 %v", err)
	}
	if stub.calls.Load() != 1 {
		t.Fatalf("应调用一次 Redis，实际 %d", stub.calls.Load())
	}
}

// TestAllow_CommandTimeoutStillFailOpen 验证调用方 ctx 仍有效时，Redis 超时按 fail_open 放行
func TestAllow_CommandTimeoutStillFailOpen(t *testing.T) {
	stub := &stubRedis{err: context.DeadlineExceeded}
	lim := New(stub, testCfg())
	if err := lim.Allow(context.Background(), "login:ip:1_2_3_4", testRule(RedisErrorPolicyFailOpen)); err != nil {
		t.Fatalf("调用方 ctx 仍有效时，Redis 超时应按 fail_open 放行: %v", err)
	}
}

// TestAllowN_AboveMax 验证超过单次上限时 fail_open 也不放行、不调用 Redis
func TestAllowN_AboveMax(t *testing.T) {
	stub := &stubRedis{allowed: true}
	lim := New(stub, testCfg())
	rule := Rule{
		Limit:            MaxRateLimitN + 10,
		Window:           time.Minute,
		RedisErrorPolicy: RedisErrorPolicyFailOpen,
	}
	err := lim.AllowN(context.Background(), "login:ip:1_2_3_4", MaxRateLimitN+1, rule)
	if err == nil {
		t.Fatal("n 超过单次上限应返回错误")
	}
	if booterrors.Is(err, ErrRateLimited) {
		t.Fatal("n 超过单次上限不是限流结果")
	}
	if stub.calls.Load() != 0 {
		t.Fatal("n 超过单次上限不应调用 Redis")
	}
}

// TestAllow_Integration 验证 Redis 集成限流计数
func TestAllow_Integration(t *testing.T) {
	client, cleanup := redistest.NewClient(t)
	defer cleanup()

	helper := yomiredis.NewRedisHelper(client)
	lim := New(helper, testCfg())
	ctx := context.Background()
	rule := Rule{Limit: 2, Window: time.Minute}
	key := "login:ip:203_0_113_1"

	if err := lim.Allow(ctx, key, rule); err != nil {
		t.Fatalf("第 1 次应成功: %v", err)
	}
	if err := lim.Allow(ctx, key, rule); err != nil {
		t.Fatalf("第 2 次应成功: %v", err)
	}
	if err := lim.Allow(ctx, key, rule); !booterrors.Is(err, ErrRateLimited) {
		t.Fatalf("第 3 次应限流，实际 %v", err)
	}
}

func TestWindowQuotaAndInvalidInputs(t *testing.T) {
	client, done := redistest.NewClient(t)
	defer done()
	l := New(yomiredis.NewRedisHelper(client), testCfg())
	ctx := t.Context()
	for _, tc := range []struct {
		key      string
		limit, n int64
		window   time.Duration
	}{
		{"  ", 10, 1, time.Minute},
		{"k", 0, 1, time.Minute},
		{"k", 10, 0, time.Minute},
		{"k", 10, 1, 0},
		{"k", 10, 1, 500 * time.Microsecond},
		{"k", 100, MaxRateLimitN + 1, time.Minute},
	} {
		if err := l.AllowN(ctx, tc.key, tc.n, Rule{Limit: tc.limit, Window: tc.window}); err == nil || errors.Is(err, ErrRateLimited) {
			t.Fatalf("非法参数 %+v: %v", tc, err)
		}
	}
	rule := Rule{Limit: MaxRateLimitN, Window: time.Minute}
	if err := l.AllowN(ctx, "max_quota", MaxRateLimitN, rule); err != nil {
		t.Fatal(err)
	}
	if err := l.Allow(ctx, "max_quota", rule); !errors.Is(err, ErrRateLimited) {
		t.Fatalf("配额用尽后应拒绝: %v", err)
	}
	if err := l.AllowN(ctx, "quota", 3, Rule{Limit: 2, Window: time.Minute}); !errors.Is(err, ErrRateLimited) {
		t.Fatalf("超额请求应拒绝: %v", err)
	}
}
