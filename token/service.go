// Package token 提供令牌签发与校验能力
//
// @author zwei
package token

import (
	"context"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/hwwadmin/yomi-boot-infra/distlock"
	tokenapi "github.com/hwwadmin/yomi-boot-infra/token/contract"
	"github.com/hwwadmin/yomi-boot/errs"
)

const issueLockKeySuffix = ":lock:issue:user:"

// Service 表示令牌基础服务
type Service struct {
	generator       Generator
	store           tokenapi.Store
	authConfig      Config
	ttl             time.Duration
	distLockFactory distlock.DistLockFactory
}

var _ tokenapi.TokenService = (*Service)(nil)

// NewService 创建令牌基础服务；generator、store 为 nil，或单点登录模式下 distLockFactory 为 nil 时 panic
func NewService(
	generator Generator,
	store tokenapi.Store,
	authConfig Config,
	distLockFactory distlock.DistLockFactory,
) *Service {
	if generator == nil {
		panic("令牌生成器未初始化: generator 为 nil")
	}
	if store == nil {
		panic("令牌存储未初始化: store 为 nil")
	}
	if !authConfig.AllowMultiLogin && distLockFactory == nil {
		panic("单点登录模式需要分布式锁工厂: distLockFactory 为 nil")
	}

	return &Service{
		generator:       generator,
		store:           store,
		authConfig:      authConfig,
		ttl:             authConfig.TokenTTL(),
		distLockFactory: distLockFactory,
	}
}

// Issue 签发新的访问令牌
func (s *Service) Issue(ctx context.Context, session *tokenapi.TokenSession) (string, error) {
	if err := validateTokenTTLMinutes(s.authConfig.TokenTTLMinutes); err != nil {
		return "", err
	}
	if session == nil {
		session = &tokenapi.TokenSession{}
	}

	now := time.Now()
	if session.IssuedAt.IsZero() {
		session.IssuedAt = now
	}
	if session.ExpireAt.IsZero() {
		session.ExpireAt = session.IssuedAt.Add(s.ttl)
	}
	session.AllowMultiLogin = s.authConfig.AllowMultiLogin
	if err := tokenapi.ValidateSessionSnapshot(session); err != nil {
		return "", errs.Wrap(err, "令牌会话不合法")
	}
	if s.authConfig.AllowMultiLogin {
		return s.issueToken(ctx, session)
	}

	lock := s.distLockFactory.GetLock(
		issueLockKey(s.authConfig.StorePrefix, session.UserID),
		distlock.WithWatchdog(false),
		distlock.WithTTL(30*time.Second),
	)

	var tokenValue string
	err := distlock.RunWithLock(ctx, lock, func(runCtx context.Context) error {
		var innerErr error
		tokenValue, innerErr = s.issueToken(runCtx, session)
		return innerErr
	})
	if err != nil {
		return "", err
	}

	return tokenValue, nil
}

// issueToken 生成新令牌并持久化。
// 单点登录把写新会话和删旧会话放进同一次 Lua 提交，新会话未写入时不会清掉旧会话；调用方须持有 userID 锁。
func (s *Service) issueToken(ctx context.Context, session *tokenapi.TokenSession) (string, error) {
	tokenValue, err := s.generator.NewToken()
	if err != nil {
		return "", err
	}

	if !s.authConfig.AllowMultiLogin {
		if err := s.store.ReplaceUserSession(ctx, s.authConfig.StorePrefix, tokenValue, session, s.ttl); err != nil {
			return "", err
		}
		return tokenValue, nil
	}

	if err := s.store.Save(ctx, s.authConfig.StorePrefix, tokenValue, session, s.ttl); err != nil {
		return "", err
	}

	return tokenValue, nil
}

// issueLockKey 生成单点登录签发流程的 userID 维度分布式锁 Key
func issueLockKey(storePrefix string, userID int64) string {
	return storePrefix + issueLockKeySuffix + strconv.FormatInt(userID, 10)
}

// Validate 校验令牌并返回会话快照
func (s *Service) Validate(ctx context.Context, token string) (*tokenapi.TokenSession, error) {
	if token == "" {
		return nil, errs.Sentinel(tokenapi.ErrTokenInvalid)
	}

	session, err := s.store.Load(ctx, s.authConfig.StorePrefix, token)
	if err != nil {
		return nil, err
	}
	if session == nil {
		return nil, errs.Sentinel(tokenapi.ErrTokenInvalid)
	}
	if err := tokenapi.ValidateSessionSnapshot(session); err != nil {
		return nil, errs.Sentinel(tokenapi.ErrTokenInvalid)
	}
	if session.Expired() {
		_ = s.store.Delete(ctx, s.authConfig.StorePrefix, token)
		return nil, errs.Sentinel(tokenapi.ErrTokenInvalid)
	}

	return session, nil
}

// ListByUserID 根据用户ID读取全部有效令牌及其会话快照；返回的 TokenHash 可配合 RevokeByTokenHash 撤销对应会话
func (s *Service) ListByUserID(ctx context.Context, userID int64) ([]*tokenapi.UserTokenSession, error) {
	if userID <= 0 {
		return nil, errs.Sentinel(errs.ErrInvalidInput)
	}

	tokens, err := s.store.ListByUserID(ctx, s.authConfig.StorePrefix, userID)
	if err != nil {
		return nil, err
	}

	sort.Slice(tokens, func(i int, j int) bool {
		leftIssuedAt := time.Time{}
		rightIssuedAt := time.Time{}
		if tokens[i] != nil && tokens[i].Session != nil {
			leftIssuedAt = tokens[i].Session.IssuedAt
		}
		if tokens[j] != nil && tokens[j].Session != nil {
			rightIssuedAt = tokens[j].Session.IssuedAt
		}
		if leftIssuedAt.Equal(rightIssuedAt) {
			return tokens[i].TokenHash < tokens[j].TokenHash
		}

		return leftIssuedAt.After(rightIssuedAt)
	})

	return tokens, nil
}

// Revoke 使指定令牌立即失效
func (s *Service) Revoke(ctx context.Context, token string) error {
	if token == "" {
		return errs.Sentinel(tokenapi.ErrTokenInvalid)
	}

	return s.store.Delete(ctx, s.authConfig.StorePrefix, token)
}

// RevokeByTokenHash 撤销指定存储哈希对应的令牌；tokenHash 为 ListByUserID 返回的 TokenHash 值，不是明文令牌
func (s *Service) RevokeByTokenHash(ctx context.Context, tokenHash string) error {
	if strings.TrimSpace(tokenHash) == "" {
		return errs.Sentinel(tokenapi.ErrTokenInvalid)
	}

	return s.store.DeleteByTokenHash(ctx, s.authConfig.StorePrefix, tokenHash)
}

// RevokeByUserID 使指定用户的全部令牌立即失效
func (s *Service) RevokeByUserID(ctx context.Context, userID int64) error {
	if userID <= 0 {
		return errs.Sentinel(errs.ErrInvalidInput)
	}

	return s.store.DeleteByUserID(ctx, s.authConfig.StorePrefix, userID)
}
