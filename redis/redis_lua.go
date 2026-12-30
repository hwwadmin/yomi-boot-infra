// Package redis 提供 Redis Lua 脚本定义
//
// @author zwei
package redis

// luaHashSetWithExpire 原子写入 Hash 字段并按需设置过期时间
// KEYS[1] = Hash 键，ARGV[1] = 过期时间（毫秒，0 表示不过期），ARGV[2..n] = 字段名与值交替排列
const luaHashSetWithExpire = `
for i = 2, #ARGV, 2 do
    redis.call('HSET', KEYS[1], ARGV[i], ARGV[i + 1])
end
local ttlMs = tonumber(ARGV[1])
if ttlMs > 0 then
    redis.call('PEXPIRE', KEYS[1], ttlMs)
else
    redis.call('PERSIST', KEYS[1])
end
return 1
`
