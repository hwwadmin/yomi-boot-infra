package tokenapi

import (
	"context"

	"github.com/hwwadmin/yomi-boot/errs"
)

// ErrTokenInvalid 令牌无效或已过期
var ErrTokenInvalid = errs.NewNoStack("TOKEN_INVALID")

// TokenService 表示令牌服务能力接口
type TokenService interface {
	// Issue 签发新的访问令牌
	Issue(ctx context.Context, session *TokenSession) (string, error)
	// Validate 校验令牌并返回会话快照
	Validate(ctx context.Context, token string) (*TokenSession, error)
	// Revoke 使指定令牌立即失效
	Revoke(ctx context.Context, token string) error
	// RevokeByTokenHash 撤销 ListByUserID 返回的指定存储哈希对应的令牌；入参是 TokenHash，不是明文令牌
	RevokeByTokenHash(ctx context.Context, tokenHash string) error
	// RevokeByUserID 使指定用户的全部令牌立即失效
	RevokeByUserID(ctx context.Context, userID int64) error
}
