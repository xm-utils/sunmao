package common

import (
	"sync"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v4"
)

// resetJwtSingleton 重置包级单例状态，使各单例测试相互独立。
// 因 jwtOnce / jwtInstance 为包级变量且测试同属 common 包，可直接复位。
func resetJwtSingleton() {
	jwtOnce = sync.Once{}
	jwtInstance = nil
}

// ==================== Functional Options 测试 ====================

func TestJwtOptions(t *testing.T) {
	// 直接构造实例并逐个应用选项，验证闭包是否正确写入字段。
	s := &Jwt{}

	WithSecret("my-secret")(s)
	if string(s.secret) != "my-secret" {
		t.Errorf("WithSecret 失败: got %q", string(s.secret))
	}

	WithAccessTokenTTL(2 * time.Hour)(s)
	if s.accessTokenTTL != 2*time.Hour {
		t.Errorf("WithAccessTokenTTL 失败: got %v", s.accessTokenTTL)
	}

	WithRefreshTokenTTL(72 * time.Hour)(s)
	if s.refreshTTL != 72*time.Hour {
		t.Errorf("WithRefreshTokenTTL 失败: got %v", s.refreshTTL)
	}

	WithIssuer("my-app")(s)
	if s.issuer != "my-app" {
		t.Errorf("WithIssuer 失败: got %q", s.issuer)
	}
}

// ==================== 默认配置测试 ====================

func TestJwtDefaultConfig(t *testing.T) {
	resetJwtSingleton()

	s := InitJwt()
	if s == nil {
		t.Fatal("InitJwt 返回 nil")
	}

	if string(s.secret) != DefaultTokenSecret {
		t.Errorf("默认密钥不符: got %q, want %q", string(s.secret), DefaultTokenSecret)
	}
	if s.accessTokenTTL != DefaultAccessTokenTTL*time.Hour {
		t.Errorf("默认访问有效期不符: got %v", s.accessTokenTTL)
	}
	if s.refreshTTL != DefaultRefreshTokenTTL*time.Hour {
		t.Errorf("默认刷新有效期不符: got %v", s.refreshTTL)
	}
	if s.issuer != "common-jwt-service" {
		t.Errorf("默认签发者不符: got %q", s.issuer)
	}
}

// ==================== 自定义配置测试 ====================

func TestJwtCustomConfig(t *testing.T) {
	resetJwtSingleton()

	s := InitJwt(
		WithSecret("prod-secret"),
		WithAccessTokenTTL(30*time.Minute),
		WithRefreshTokenTTL(48*time.Hour),
		WithIssuer("gateway"),
	)

	if string(s.secret) != "prod-secret" {
		t.Errorf("自定义密钥不符: got %q", string(s.secret))
	}
	if s.accessTokenTTL != 30*time.Minute {
		t.Errorf("自定义访问有效期不符: got %v", s.accessTokenTTL)
	}
	if s.refreshTTL != 48*time.Hour {
		t.Errorf("自定义刷新有效期不符: got %v", s.refreshTTL)
	}
	if s.issuer != "gateway" {
		t.Errorf("自定义签发者不符: got %q", s.issuer)
	}
}

// ==================== sync.Once 重复初始化测试 ====================

func TestJwtSingletonOnce(t *testing.T) {
	resetJwtSingleton()

	first := InitJwt(WithSecret("first"))
	second := InitJwt(WithSecret("second"))

	if first != second {
		t.Error("sync.Once 失效: 两次 InitJwt 返回了不同实例")
	}
	// 首次初始化生效，后续调用不应覆盖配置。
	if string(first.secret) != "first" {
		t.Errorf("重复初始化覆盖了配置: got %q, want %q", string(first.secret), "first")
	}
}

func TestGetJwtLazyInit(t *testing.T) {
	resetJwtSingleton()

	// 未显式 Init 时，GetJwt 应使用默认配置自动初始化。
	s := GetJwt()
	if s == nil {
		t.Fatal("GetJwt 返回 nil")
	}
	if string(s.secret) != DefaultTokenSecret {
		t.Errorf("GetJwt 懒加载未按默认配置初始化: got %q", string(s.secret))
	}

	// 再次调用应返回同一实例。
	if GetJwt() != s {
		t.Error("GetJwt 多次调用返回了不同实例")
	}
}

func TestInitAfterGetJwtKeepsInstance(t *testing.T) {
	resetJwtSingleton()

	got := GetJwt() // 懒加载默认配置
	again := InitJwt(WithSecret("ignored"))

	if got != again {
		t.Error("GetJwt 初始化后，InitJwt 应返回同一实例")
	}
	// sync.Once 已执行，后续 InitJwt 的选项应被忽略。
	if string(got.secret) != DefaultTokenSecret {
		t.Errorf("InitJwt 选项不应覆盖已初始化的单例: got %q", string(got.secret))
	}
}

func TestJwtConcurrentInit(t *testing.T) {
	resetJwtSingleton()

	var wg sync.WaitGroup
	results := make([]*Jwt, 50)
	for i := 0; i < len(results); i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			results[idx] = InitJwt(WithSecret("concurrent"))
		}(i)
	}
	wg.Wait()

	for i, s := range results {
		if s != results[0] {
			t.Fatalf("并发初始化返回了不同实例: index %d", i)
		}
	}
}

// ==================== Secret 访问器测试 ====================

func TestJwtSecretAccessor(t *testing.T) {
	resetJwtSingleton()

	s := InitJwt(WithSecret("accessor-secret"))
	if string(s.Secret()) != "accessor-secret" {
		t.Errorf("Secret() 未返回配置密钥: got %q", string(s.Secret()))
	}
}

// ==================== 端到端功能测试 ====================

func TestJwtAccessTokenRoundTrip(t *testing.T) {
	resetJwtSingleton()

	s := InitJwt(
		WithSecret("roundtrip-secret"),
		WithAccessTokenTTL(time.Hour),
		WithIssuer("test"),
	)

	token, jti, err := s.GenerateAccessToken(1001, "alice", "device-1", "127.0.0.1")
	if err != nil {
		t.Fatalf("生成访问令牌失败: %v", err)
	}
	if token == "" || jti == "" {
		t.Fatal("生成的 token 或 jti 为空")
	}

	claims, err := s.ValidateAccessToken(token)
	if err != nil {
		t.Fatalf("验证访问令牌失败: %v", err)
	}
	if claims.UserId != 1001 || claims.UserName != "alice" {
		t.Errorf("解析出的用户信息不符: uid=%d name=%q", claims.UserId, claims.UserName)
	}
	if claims.GetId() != jti {
		t.Errorf("jti 不匹配: got %q, want %q", claims.GetId(), jti)
	}
	if claims.Issuer != "test" {
		t.Errorf("issuer 不符: got %q", claims.Issuer)
	}
}

func TestJwtTokenPairAndRefresh(t *testing.T) {
	resetJwtSingleton()

	s := InitJwt(WithSecret("pair-secret"), WithRefreshTokenTTL(2*time.Hour))

	access, refresh, err := s.GenerateTokenPair(2002, "bob", "device-2", "10.0.0.2")
	if err != nil {
		t.Fatalf("生成令牌对失败: %v", err)
	}
	if access == "" || refresh == "" {
		t.Fatal("令牌对存在空值")
	}

	rc, err := s.ValidateRefreshToken(refresh)
	if err != nil {
		t.Fatalf("验证刷新令牌失败: %v", err)
	}
	if rc.Uid != 2002 {
		t.Errorf("刷新令牌 uid 不符: got %d", rc.Uid)
	}

	newAccess, newRefresh, err := s.RefreshAccessToken(refresh, func(c *RefreshClaims) CustomClaims {
		now := time.Now()
		claims := &CustomClaimsImpl{
			UserId:   c.Uid,
			UserName: "bob",
			DeviceId: c.DeviceId,
		}
		claims.SetJwtClaims(jwt.RegisteredClaims{
			IssuedAt:  jwt.NewNumericDate(now),
			NotBefore: jwt.NewNumericDate(now),
			ExpiresAt: jwt.NewNumericDate(now.Add(30 * time.Minute)),
			Issuer:    "test",
		})
		return claims
	})
	if err != nil {
		t.Fatalf("刷新访问令牌失败: %v", err)
	}
	if newAccess == "" || newRefresh == "" {
		t.Fatal("刷新后的令牌对存在空值")
	}
}

func TestJwtSecretIsolation(t *testing.T) {
	// 使用不同密钥的实例分别构造，验证跨密钥令牌无法通过校验。
	a := &Jwt{secret: []byte("secret-A"), accessTokenTTL: time.Hour, issuer: "t"}
	b := &Jwt{secret: []byte("secret-B"), accessTokenTTL: time.Hour, issuer: "t"}

	token, _, err := a.GenerateAccessToken(1, "x", "d", "ip")
	if err != nil {
		t.Fatalf("A 实例生成令牌失败: %v", err)
	}

	if _, err := b.ValidateAccessToken(token); err == nil {
		t.Error("B 实例不应校验通过 A 密钥签发的令牌")
	}

	// A 自身应校验通过。
	if _, err := a.ValidateAccessToken(token); err != nil {
		t.Errorf("A 实例应校验通过自身令牌: %v", err)
	}
}

func TestJwtExpiredAccessToken(t *testing.T) {
	// 有效期设为负值，生成即过期，验证应被拒绝。
	s := &Jwt{secret: []byte("exp"), accessTokenTTL: -time.Hour, issuer: "t"}

	token, _, err := s.GenerateAccessToken(1, "x", "d", "ip")
	if err != nil {
		t.Fatalf("生成令牌失败: %v", err)
	}
	if _, err := s.ValidateAccessToken(token); err == nil {
		t.Error("过期令牌不应通过校验")
	}
}
