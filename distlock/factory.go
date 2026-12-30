package distlock

// DistLockFactory 按 Key 创建 Lock 实例
type DistLockFactory interface {
	// GetLock 返回绑定 key 的 Lock，同一 key 可多次创建且彼此独立
	GetLock(key string, opts ...LockOption) Lock
}
