package redisratelimit

import (
	"context"
	"fmt"

	"github.com/google/uuid"
)

// MaxRateLimitN 限制单次脚本循环次数，避免长时间占用 Redis。
const MaxRateLimitN = 1000

// ScriptRunner 复用应用的 Redis 连接和命令超时。
type ScriptRunner interface {
	RunScript(context.Context, string, []string, ...any) (any, error)
}

func (l *limiter) consume(ctx context.Context, key string, n int64, rule Rule) (bool, error) {
	if n > rule.Limit {
		return false, nil
	}
	result, err := l.redis.RunScript(ctx, luaRateLimitAllow, []string{key},
		rule.Limit, n, rule.Window.Milliseconds(), uuid.NewString())
	if err != nil {
		return false, err
	}
	switch result {
	case int64(1), 1:
		return true, nil
	case int64(0), 0:
		return false, nil
	default:
		return false, fmt.Errorf("限流脚本返回值异常: %v", result)
	}
}

// luaRateLimitAllow 滑动窗口限流：清理过期成员后尝试消耗 n 次配额
// KEYS[1] = 限流键
// ARGV[1] = limit（窗口内最大次数）
// ARGV[2] = n（本次消耗次数）
// ARGV[3] = windowMs（窗口毫秒）
// ARGV[4] = uniquePrefix（本次请求唯一前缀，保证 ZSET member 不碰撞）
// 返回 1 表示放行，0 表示超限
const luaRateLimitAllow = `
local key = KEYS[1]
local limit = tonumber(ARGV[1])
local n = tonumber(ARGV[2])
local windowMs = tonumber(ARGV[3])
local uniquePrefix = ARGV[4]

local t = redis.call('TIME')
local nowMs = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
local minScore = nowMs - windowMs

redis.call('ZREMRANGEBYSCORE', key, '-inf', minScore)
local count = redis.call('ZCARD', key)
if (count + n) > limit then
  return 0
end

for i = 1, n do
  redis.call('ZADD', key, nowMs, uniquePrefix .. ':' .. i)
end
redis.call('PEXPIRE', key, windowMs)
return 1
`
