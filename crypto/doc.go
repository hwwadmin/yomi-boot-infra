// Package crypto 提供独立的密码学工具。
//
// 子包一览：
//   - github.com/hwwadmin/yomi-boot-infra/crypto/passwd：密码单向哈希与校验（bcrypt，≤72 字节）
//   - github.com/hwwadmin/yomi-boot-infra/crypto/random：密码学安全随机数
//   - github.com/hwwadmin/yomi-boot-infra/crypto/hash：MD5 / SHA-1（遗留兼容）/ SHA-256 / SHA-512 摘要（禁止用于密码）
//   - github.com/hwwadmin/yomi-boot-infra/crypto/sm3：SM3 摘要（国密；禁止用于密码）
//   - github.com/hwwadmin/yomi-boot-infra/crypto/hmacsha：HMAC-SHA1（遗留）/ HMAC-SHA256 / HMAC-SHA512 消息认证
//   - github.com/hwwadmin/yomi-boot-infra/crypto/aes：AES-GCM（推荐，支持 AAD）/ AES-CBC / AES-ECB（仅遗留，新业务禁止）
//   - github.com/hwwadmin/yomi-boot-infra/crypto/sm4：SM4-GCM（推荐，支持 AAD）/ SM4-CBC / SM4-ECB（仅遗留，国密）
//   - github.com/hwwadmin/yomi-boot-infra/crypto/rsa：RSA PEM（PKIX/PKCS#1 公钥、证书、带密码私钥）、OAEP 加解密
//   - github.com/hwwadmin/yomi-boot-infra/crypto/sha256withrsa：SHA256withRSA（PKCS#1 v1.5 + SHA-256）签名验签
//   - github.com/hwwadmin/yomi-boot-infra/crypto/rsapss：RSASSA-PSS + SHA-256 签名验签
//   - github.com/hwwadmin/yomi-boot-infra/crypto/ecdsap256：ECDSA P-256 + SHA-256 签名验签与密钥 PEM（JWT ES256）
//   - github.com/hwwadmin/yomi-boot-infra/crypto/ecdsap384：ECDSA P-384 + SHA-384 签名验签与密钥 PEM（JWT ES384）
//   - github.com/hwwadmin/yomi-boot-infra/crypto/ed25519：Ed25519 签名验签与密钥 PEM（JWT EdDSA）
//   - github.com/hwwadmin/yomi-boot-infra/crypto/sm2：SM2 PEM、加解密、签名验签（国密）
//
// 红线：
//   - 不输出业务 BizCode；不承载密码强度等业务规则。
//   - 密码只用 passwd；勿用 hash/sm3/hmacsha 存密码。
//   - 新加密优先 aes.GCM；国密优先 sm4.GCM + sm2；ECB 仅对接遗留系统。
//   - 大数据勿直接 RSA/SM2 加密（应 AES/SM4 内容密钥 + RSA/SM2 封密钥）。
//   - 无 DES；不挂载到 plugin 插件链。
//
// @author zwei
package crypto
