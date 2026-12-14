package common

import (
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/golang-jwt/jwt/v4"
	"github.com/google/uuid"
)

// 默认配置常量
const (
	DefaultTokenSecret     = "game" // 默认加密密钥
	DefaultAccessTokenTTL  = 24     // 小时 - 默认访问令牌有效期
	DefaultRefreshTokenTTL = 7 * 24 // 小时 - 默认刷新令牌有效期
)

// ==================== Claims 定义 ====================

type CustomClaims interface {
	jwt.Claims
	GetId() string
	GetUserId() int64
	GetUsername() string
	GetDeviceId() string
	SetJwtClaims(claims jwt.RegisteredClaims)
}

type CustomClaimsImpl struct {
	UserId   int64  `json:"userId"`
	UserName string `json:"userName"`
	ClientIp string `json:"client_ip"` // 客户端IP
	DeviceId string `json:"device_id"` // 设备ID
	jwt.RegisteredClaims
}

func (c *CustomClaimsImpl) GetId() string       { return c.ID }
func (c *CustomClaimsImpl) GetUserId() int64    { return c.UserId }
func (c *CustomClaimsImpl) GetUsername() string { return c.UserName }
func (c *CustomClaimsImpl) GetDeviceId() string { return c.DeviceId }

func (c *CustomClaimsImpl) SetJwtClaims(claims jwt.RegisteredClaims) {
	c.RegisteredClaims = claims
}

// RefreshClaims 刷新令牌的声明
type RefreshClaims struct {
	Uid         int64  `json:"uid"`
	DeviceId    string `json:"device_id"`    // 设备ID
	OriginalJti string `json:"original_jti"` // 原始访问令牌的JTI
	jwt.RegisteredClaims
}

// ==================== 单例 & 闭包服务 ====================

// JwtOption 函数式选项，用于按需配置 Jwt
type JwtOption func(*Jwt)

// Jwt JWT 服务（闭包单例）
type Jwt struct {
	secret         []byte
	accessTokenTTL time.Duration
	refreshTTL     time.Duration
	issuer         string
}

// WithSecret 配置密钥
func WithSecret(secret string) JwtOption {
	return func(s *Jwt) {
		s.secret = []byte(secret)
	}
}

// WithAccessTokenTTL 配置访问令牌有效期
func WithAccessTokenTTL(ttl time.Duration) JwtOption {
	return func(s *Jwt) {
		s.accessTokenTTL = ttl
	}
}

// WithRefreshTokenTTL 配置刷新令牌有效期
func WithRefreshTokenTTL(ttl time.Duration) JwtOption {
	return func(s *Jwt) {
		s.refreshTTL = ttl
	}
}

// WithIssuer 配置签发者标识
func WithIssuer(issuer string) JwtOption {
	return func(s *Jwt) {
		s.issuer = issuer
	}
}

var (
	jwtOnce     sync.Once
	jwtInstance *Jwt
)

// InitJwt 初始化 JWT 单例（服务启动时调用一次），支持传入配置选项覆盖默认值。
// 多次调用安全，仅首次生效；后续通过 GetJwt() 获取实例。
func InitJwt(opts ...JwtOption) *Jwt {
	jwtOnce.Do(func() {
		jwtInstance = &Jwt{
			secret:         []byte(DefaultTokenSecret),
			accessTokenTTL: DefaultAccessTokenTTL * time.Hour,
			refreshTTL:     DefaultRefreshTokenTTL * time.Hour,
			issuer:         "common-jwt-service",
		}
		for _, opt := range opts {
			opt(jwtInstance)
		}
	})
	return jwtInstance
}

// GetJwt 获取 JWT 单例实例。若未初始化则使用默认配置自动初始化。
func GetJwt() *Jwt {
	if jwtInstance == nil {
		return InitJwt()
	}
	return jwtInstance
}

// ==================== JwtService 方法 ====================

// GenerateToken 根据传入的 Claims 生成签名令牌
func (s *Jwt) GenerateToken(claims jwt.Claims) (string, error) {
	tokenClaims := jwt.NewWithClaims(jwt.SigningMethodHS256, claims)
	token, err := tokenClaims.SignedString(s.secret)
	if err != nil {
		return "", err
	}
	return token, nil
}

// GenerateAccessToken 生成访问令牌，返回 (token, jti, error)
func (s *Jwt) GenerateAccessToken(uid int64, username string, deviceId string, clientIp string) (string, string, error) {
	now := time.Now()
	expireTime := now.Add(s.accessTokenTTL)

	claims := CustomClaimsImpl{
		UserId:   uid,
		UserName: username,
		ClientIp: clientIp,
		DeviceId: deviceId,
	}
	claims.SetJwtClaims(jwt.RegisteredClaims{
		ExpiresAt: jwt.NewNumericDate(expireTime),
		IssuedAt:  jwt.NewNumericDate(now),
		NotBefore: jwt.NewNumericDate(now),
		Issuer:    s.issuer,
		Subject:   fmt.Sprintf("user_%d", uid),
		ID:        uuid.NewString(),
	})

	token, err := s.GenerateToken(claims)
	return token, claims.GetId(), err
}

// GenerateRefreshToken 生成刷新令牌
func (s *Jwt) GenerateRefreshToken(uid int64, originalJti string, deviceId string) (string, error) {
	now := time.Now()
	expireTime := now.Add(s.refreshTTL)

	claims := RefreshClaims{
		Uid:         uid,
		DeviceId:    deviceId,
		OriginalJti: originalJti,
		RegisteredClaims: jwt.RegisteredClaims{
			ExpiresAt: jwt.NewNumericDate(expireTime),
			IssuedAt:  jwt.NewNumericDate(now),
			NotBefore: jwt.NewNumericDate(now),
			Issuer:    s.issuer,
			Subject:   fmt.Sprintf("refresh_user_%d", uid),
		},
	}

	return s.GenerateToken(claims)
}

// GenerateTokenPairWithClaims 基于自定义 Claims 生成访问令牌和刷新令牌对
func (s *Jwt) GenerateTokenPairWithClaims(claims CustomClaims) (accessToken string, refreshToken string, err error) {
	accessToken, err = s.GenerateToken(claims)
	if err != nil {
		return
	}
	refreshToken, err = s.GenerateRefreshToken(claims.GetUserId(), claims.GetId(), claims.GetDeviceId())
	return
}

// GenerateTokenPair 生成访问令牌和刷新令牌对
func (s *Jwt) GenerateTokenPair(uid int64, username string, deviceId string, clientIp string) (accessToken string, refreshToken string, err error) {
	now := time.Now()
	expireTime := now.Add(s.accessTokenTTL)

	claims := CustomClaimsImpl{
		UserId:   uid,
		UserName: username,
		ClientIp: clientIp,
		DeviceId: deviceId,
	}
	claims.SetJwtClaims(jwt.RegisteredClaims{
		ExpiresAt: jwt.NewNumericDate(expireTime),
		IssuedAt:  jwt.NewNumericDate(now),
		NotBefore: jwt.NewNumericDate(now),
		Issuer:    s.issuer,
		Subject:   fmt.Sprintf("user_%d", uid),
		ID:        uuid.NewString(),
	})

	return s.GenerateTokenPairWithClaims(&claims)
}

// parseClaims 内部通用解析，返回填充后的 claims
func (s *Jwt) parseClaims(token string, claims jwt.Claims) error {
	tokenClaims, err := jwt.ParseWithClaims(token, claims, func(t *jwt.Token) (interface{}, error) {
		if _, ok := t.Method.(*jwt.SigningMethodHMAC); !ok {
			return nil, fmt.Errorf("unexpected signing method: %v", t.Header["alg"])
		}
		return s.secret, nil
	})
	if err != nil {
		return err
	}
	if !tokenClaims.Valid {
		return errors.New("invalid token")
	}
	return nil
}

// Secret 返回当前配置的密钥（供包级泛型函数使用）
func (s *Jwt) Secret() []byte {
	return s.secret
}

// ParseAccessToken 解析访问令牌（使用默认 Claims 类型）
func (s *Jwt) ParseAccessToken(token string) (*CustomClaimsImpl, error) {
	claims := &CustomClaimsImpl{}
	if err := s.parseClaims(token, claims); err != nil {
		return nil, err
	}
	return claims, nil
}

// ValidateAccessToken 验证访问令牌是否有效（使用默认 Claims 类型）
func (s *Jwt) ValidateAccessToken(token string) (*CustomClaimsImpl, error) {
	return s.ParseAccessToken(token)
}

// ParseRefreshToken 解析刷新令牌
func (s *Jwt) ParseRefreshToken(token string) (*RefreshClaims, error) {
	tokenClaims, err := jwt.ParseWithClaims(token, &RefreshClaims{}, func(token *jwt.Token) (interface{}, error) {
		if _, ok := token.Method.(*jwt.SigningMethodHMAC); !ok {
			return nil, fmt.Errorf("unexpected signing method: %v", token.Header["alg"])
		}
		return s.secret, nil
	})
	if err != nil {
		return nil, err
	}
	claims, ok := tokenClaims.Claims.(*RefreshClaims)
	if !ok || !tokenClaims.Valid {
		return nil, errors.New("invalid refresh token")
	}
	return claims, nil
}

// ValidateRefreshToken 验证刷新令牌是否有效
func (s *Jwt) ValidateRefreshToken(token string) (*RefreshClaims, error) {
	claims, err := s.ParseRefreshToken(token)
	if err != nil {
		return nil, err
	}
	if err := claims.Valid(); err != nil {
		return nil, errors.New("refresh token has expired")
	}
	return claims, nil
}

// RefreshAccessToken 使用刷新令牌获取新的访问令牌
func (s *Jwt) RefreshAccessToken(refreshTokenStr string, claimsFunc func(*RefreshClaims) CustomClaims) (newAccessToken string, newRefreshToken string, err error) {
	refreshClaims, err := s.ValidateRefreshToken(refreshTokenStr)
	if err != nil {
		return
	}
	claims := claimsFunc(refreshClaims)
	newAccessToken, newRefreshToken, err = s.GenerateTokenPairWithClaims(claims)
	return
}

// GetUserInfoFromToken 从令牌中提取用户信息
func (s *Jwt) GetUserInfoFromToken(token string) (int64, string, error) {
	claims, err := s.ValidateAccessToken(token)
	if err != nil {
		return 0, "", err
	}
	return claims.UserId, claims.UserName, nil
}

// GetUidFromToken 从令牌中提取用户ID
func (s *Jwt) GetUidFromToken(token string) (int64, error) {
	claims, err := s.ValidateAccessToken(token)
	if err != nil {
		return 0, err
	}
	return claims.UserId, nil
}

// GetUsernameFromToken 从令牌中提取用户名
func (s *Jwt) GetUsernameFromToken(token string) (string, error) {
	claims, err := s.ValidateAccessToken(token)
	if err != nil {
		return "", err
	}
	return claims.UserName, nil
}

// ==================== 包级别兼容函数（委托至单例） ====================
func GetTokenFormGinContext(c *gin.Context) string {
	// 获取Authorization头
	authHeader := c.GetHeader("Authorization")
	if authHeader == "" {
		return ""
	}

	// 检查Bearer前缀
	if !strings.HasPrefix(authHeader, "Bearer ") {
		return ""
	}

	return strings.TrimPrefix(authHeader, "Bearer ")
}

// GenerateClaimsToken 包级别快捷函数，委托至 Jwt 单例
func GenerateClaimsToken(claims jwt.Claims) (string, error) {
	return GetJwt().GenerateToken(claims)
}

// GenerateAccessToken 包级别快捷函数，委托至 Jwt 单例
func GenerateAccessToken(uid int64, username string, deviceId string, clientIp string) (string, string, error) {
	return GetJwt().GenerateAccessToken(uid, username, deviceId, clientIp)
}

// GenerateRefreshToken 包级别快捷函数，委托至 Jwt 单例
func GenerateRefreshToken(uid int64, originalJti string, deviceId string) (string, error) {
	return GetJwt().GenerateRefreshToken(uid, originalJti, deviceId)
}

// GenerateTokenPairWithClaims 包级别快捷函数，委托至 Jwt 单例
func GenerateTokenPairWithClaims(claims CustomClaims) (string, string, error) {
	return GetJwt().GenerateTokenPairWithClaims(claims)
}

// GenerateTokenPair 包级别快捷函数，委托至 Jwt 单例
func GenerateTokenPair(uid int64, username string, deviceId string, clientIp string) (string, string, error) {
	return GetJwt().GenerateTokenPair(uid, username, deviceId, clientIp)
}

// ParseAccessToken 包级别快捷函数，委托至 Jwt 单例
func ParseAccessToken(token string) (*CustomClaimsImpl, error) {
	return GetJwt().ParseAccessToken(token)
}

// ValidateAccessToken 包级别快捷函数，委托至 Jwt 单例
func ValidateAccessToken(token string) (*CustomClaimsImpl, error) {
	return GetJwt().ValidateAccessToken(token)
}

// ParseAccessTokenWithClaims 包级别泛型函数，支持自定义 Claims 实体解析
func ParseAccessTokenWithClaims[T CustomClaims](token string, claims T) (T, error) {
	svc := GetJwt()
	tokenClaims, err := jwt.ParseWithClaims(token, claims, func(t *jwt.Token) (interface{}, error) {
		if _, ok := t.Method.(*jwt.SigningMethodHMAC); !ok {
			return nil, fmt.Errorf("unexpected signing method: %v", t.Header["alg"])
		}
		return svc.Secret(), nil
	})
	if err != nil {
		var zero T
		return zero, err
	}
	c, ok := tokenClaims.Claims.(T)
	if !ok || !tokenClaims.Valid {
		var zero T
		return zero, errors.New("invalid token")
	}
	return c, nil
}

// ValidateAccessTokenWithClaims 包级别泛型函数，验证访问令牌并支持自定义 Claims 实体
func ValidateAccessTokenWithClaims[T CustomClaims](token string, claims T) (T, error) {
	return ParseAccessTokenWithClaims(token, claims)
}

// ParseRefreshToken 包级别快捷函数，委托至 Jwt 单例
func ParseRefreshToken(token string) (*RefreshClaims, error) {
	return GetJwt().ParseRefreshToken(token)
}

// ValidateRefreshToken 包级别快捷函数，委托至 Jwt 单例
func ValidateRefreshToken(token string) (*RefreshClaims, error) {
	return GetJwt().ValidateRefreshToken(token)
}

// RefreshAccessToken 包级别快捷函数，委托至 Jwt 单例
func RefreshAccessToken(refreshTokenStr string, claimsFunc func(*RefreshClaims) CustomClaims) (string, string, error) {
	return GetJwt().RefreshAccessToken(refreshTokenStr, claimsFunc)
}

// GetUserInfoFromToken 包级别快捷函数，委托至 Jwt 单例
func GetUserInfoFromToken(token string) (int64, string, error) {
	return GetJwt().GetUserInfoFromToken(token)
}

// GetUidFromToken 包级别快捷函数，委托至 Jwt 单例
func GetUidFromToken(token string) (int64, error) {
	return GetJwt().GetUidFromToken(token)
}

// GetUsernameFromToken 包级别快捷函数，委托至 Jwt 单例
func GetUsernameFromToken(token string) (string, error) {
	return GetJwt().GetUsernameFromToken(token)
}
