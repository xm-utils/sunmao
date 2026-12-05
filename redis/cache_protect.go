package redis

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"sync"
	"time"

	"github.com/go-redis/redis/v8"
	"golang.org/x/sync/singleflight"
)

// CacheProtect 缓存防护配置，用于应对缓存穿透、缓存击穿、缓存雪崩等极端场景。
// zero value 是安全的：各字段为零值时对应防护策略自动关闭。
type CacheProtect struct {
	// TTL 正常值缓存过期时间（秒），<=0 时表示写入不过期
	TTL int64
	// NullTTL 空值缓存过期时间（秒）。>0 时，数据源返回不存在（loader 返回 ErrCacheNotFound
	// 或 redis.Nil）会写入空值标记，短期内直接拦截相同 key 的请求，防止缓存穿透。
	// 建议取 30~300 秒，明显短于 TTL
	NullTTL int64
	// Jitter 过期时间随机抖动上限（秒），实际过期时间在 TTL 基础上增加 [0, Jitter]
	// 的随机值，避免大批 key 同时失效造成缓存雪崩。<=0 时不抖动
	Jitter int64
	// Mutex 是否启用互斥重建。>0 时缓存未命中仅允许一个请求回源，其余请求等待后
	// 重试缓存，防止热点 key 过期瞬间大量请求涌向数据源（缓存击穿）。
	// 值为首选回源等待毫秒数：0 表示默认 100ms；>0 表示首选等待时长并自动兜底 100ms
	Mutex int64
	// MutexKey 互斥锁 key 前缀，为空时使用默认前缀
	MutexKey string
}

type loaderFunc[T any] func(ctx context.Context) (T, error)

// ErrCacheNotFound 数据源中不存在该记录的标准错误。
// loader 返回此错误（或 redis.Nil）时将触发空值缓存（需配置 NullTTL > 0）。
var ErrCacheNotFound = errors.New("cache: data source record not found")

// nullSentinel 空值标记，写入缓存代表"数据源确认不存在"，反序列化时按缓存未命中处理
const nullSentinel = "__SUNMAO_CACHE_NIL__"

// 默认空值标记的 JSON 形态，用于识别历史或其他写入方留下的标记
const nullSentinelJSON = `"` + nullSentinel + `"`

const defaultMutexWait = 100 * time.Millisecond

// cacheProtectGroups 进程级共享的 singleflight 分组，保证同 key 并发回源只发生一次
var cacheProtectGroups sync.Map // map[string]*singleflight.Group

func (p *CacheProtect) ttl() time.Duration {
	return time.Duration(p.TTL) * time.Second
}

func (p *CacheProtect) nullTTL() time.Duration {
	return time.Duration(p.NullTTL) * time.Second
}

// randomTTL 在基础 TTL 上叠加 [0, Jitter] 的随机抖动
func (p *CacheProtect) randomTTL() time.Duration {
	d := p.ttl()
	if p.Jitter > 0 {
		d += time.Duration(rand.Int63n(p.Jitter)) * time.Second
	}
	return d
}

func (p *CacheProtect) mutexWait() time.Duration {
	if p.Mutex <= 0 {
		return defaultMutexWait
	}
	return time.Duration(p.Mutex) * time.Millisecond
}

func (p *CacheProtect) mutexPrefix() string {
	if p.MutexKey != "" {
		return p.MutexKey
	}
	return "__mutex:"
}

// groupFor 获取（或惰性创建）指定互斥前缀对应的 singleflight 分组
func (p *CacheProtect) groupFor() *singleflight.Group {
	name := associate(p.mutexPrefix())
	if v, ok := cacheProtectGroups.Load(name); ok {
		return v.(*singleflight.Group)
	}
	group := &singleflight.Group{}
	actual, loaded := cacheProtectGroups.LoadOrStore(name, group)
	if loaded {
		return actual.(*singleflight.Group)
	}
	return group
}

// isNullSentinel 判断缓存原始值是否为空值标记
func isNullSentinel(raw string) bool {
	return raw == nullSentinel || raw == nullSentinelJSON || raw == "null"
}

// isNotFound 判断 loader 错误是否代表数据源不存在该记录
func isNotFound(err error) bool {
	return errors.Is(err, ErrCacheNotFound) || errors.Is(err, redis.Nil)
}

// GetOrLoad 带缓存防护的读取工具：优先读缓存，未命中时通过 loader 回源并写入缓存。
//
// 内置三类极端场景防护（均可通过 cfg 独立开关）：
//   - 缓存穿透：loader 返回 ErrCacheNotFound（或 redis.Nil）时写入空值标记（cfg.NullTTL），
//     短期内相同 key 的请求不再打到数据源；
//   - 缓存击穿：cfg.Mutex 启用时，通过 SetNX 互斥标记 + singleflight 保证同 key 并发
//     回源只发生一次，其余请求等待后重试缓存；
//   - 缓存雪崩：cfg.Jitter 为过期时间叠加随机抖动，避免大批 key 同时失效。
//
// 缓存值反序列化失败时视为未命中并自动回源重建。loader 返回的其他错误原样返回，
// 不会污染缓存。
func GetOrLoad[T any](ctx context.Context, key string, loader loaderFunc[T], cfg *CacheProtect) (val T, err error) {
	if cfg == nil {
		cfg = &CacheProtect{TTL: 300}
	}

	// 先取原始值：既用于识别空值标记（字符串类型下标记本身可被解码为有效值），
	// 也用于区分“ key 不存在”与“值损坏”
	raw, err := client.Get(ctx, associate(key)).Result()
	if errors.Is(err, redis.Nil) {
		return cacheRemember[T](ctx, key, loader, cfg)
	}
	if err != nil {
		var zero T
		return zero, err
	}
	if isNullSentinel(raw) {
		var zero T
		return zero, redis.Nil
	}
	val, err = decodeVal[T](raw)
	if err == nil {
		return val, nil
	}
	// 缓存值存在但解码失败：按未命中处理，回源重建
	val = *new(T)
	return cacheRemember[T](ctx, key, loader, cfg)
}

// cacheRemember 缓存未命中后的回源路径：互斥控制 -> 双重检查 -> loader -> 写回缓存
func cacheRemember[T any](ctx context.Context, key string, loader loaderFunc[T], cfg *CacheProtect) (val T, err error) {
	if cfg.Mutex > 0 {
		res, err, _ := cfg.groupFor().Do(key, func() (interface{}, error) {
			return loadUnderMutex(ctx, key, loader, cfg)
		})
		if err != nil {
			var zero T
			return zero, err
		}
		v, ok := res.(T)
		if !ok {
			var zero T
			return zero, fmt.Errorf("cache: unexpected loader result type %T", res)
		}
		return v, nil
	}
	return loadValueDirect(ctx, key, loader, cfg)
}

// loadValueDirect 无互斥要求的直接回源路径：调用数据源并写回缓存；
// 数据源不存在时按 NullTTL 写入空值标记
func loadValueDirect[T any](ctx context.Context, key string, loader loaderFunc[T], cfg *CacheProtect) (T, error) {
	val, err := loader(ctx)
	if err != nil {
		var zero T
		if isNotFound(err) && cfg.NullTTL > 0 {
			if setErr := writeNullSentinel(ctx, key, cfg); setErr != nil {
				return zero, setErr
			}
		}
		return zero, err
	}
	if err := setWithJitter(ctx, key, val, cfg); err != nil {
		return val, err
	}
	return val, nil
}

// loadUnderMutex 抢互斥标记：抢到者回源，未抢到者短暂等待后重试缓存，
// 仍无值则兜底直接回源（标记过期丢失等异常场景下不阻塞业务）
func loadUnderMutex[T any](ctx context.Context, key string, loader loaderFunc[T], cfg *CacheProtect) (interface{}, error) {
	markKey := cfg.mutexPrefix() + key
	locked, err := SetnxExpire(ctx, markKey, time.Now().Unix(), cfg.mutexWaitSeconds())
	if err != nil {
		// Redis 异常时不阻塞，直接回源
		return loadValue(ctx, key, loader, cfg)
	}
	if !locked {
		select {
		case <-time.After(cfg.mutexWait()):
		case <-ctx.Done():
			return nil, ctx.Err()
		}
		if v, err := Get[T](ctx, key); err == nil {
			return v, nil
		}
		return loadValue(ctx, key, loader, cfg)
	}
	defer Delete(ctx, markKey)
	return loadValue(ctx, key, loader, cfg)
}

// loadValue 调用数据源并写回缓存（无类型版本，供 singleflight 回调使用）
func loadValue[T any](ctx context.Context, key string, loader loaderFunc[T], cfg *CacheProtect) (interface{}, error) {
	val, err := loader(ctx)
	if err != nil {
		if isNotFound(err) && cfg.NullTTL > 0 {
			if setErr := writeNullSentinel(ctx, key, cfg); setErr != nil {
				return nil, setErr
			}
		}
		return nil, err
	}
	if err := setWithJitter(ctx, key, val, cfg); err != nil {
		return nil, err
	}
	return val, nil
}

// writeNullSentinel 写入空值标记
func writeNullSentinel(ctx context.Context, key string, cfg *CacheProtect) error {
	return client.Set(ctx, associate(key), nullSentinel, cfg.nullTTL()).Err()
}

func (p *CacheProtect) mutexWaitSeconds() int64 {
	secs := p.Mutex / 1000
	if p.Mutex%1000 > 0 {
		secs++
	}
	if secs <= 0 {
		secs = 1
	}
	return secs
}

// setWithJitter 写入缓存值并应用随机抖动过期时间
func setWithJitter(ctx context.Context, key string, val interface{}, cfg *CacheProtect) error {
	str, err := encode(val)
	if err != nil {
		return err
	}
	return client.Set(ctx, associate(key), str, cfg.randomTTL()).Err()
}

// Remember 带防雪崩抖动的缓存写入：TTL 上叠加 [0, jitter] 秒随机值后写入 key。
// 适合批量预热/回填缓存时使用，避免大批 key 在同一秒集中失效。
func Remember(ctx context.Context, key string, val interface{}, ttl, jitter int64) error {
	cfg := &CacheProtect{TTL: ttl, Jitter: jitter}
	return setWithJitter(ctx, key, val, cfg)
}

// CacheRemember 读取缓存，未命中（或命中空值标记）时回源、写回并返回。
// 与 GetOrLoad 的区别：命中空值标记时同样触发回源重建，适用于"先占位后更新"的场景。
func CacheRemember[T any](ctx context.Context, key string, loader loaderFunc[T], cfg *CacheProtect) (val T, err error) {
	if cfg == nil {
		cfg = &CacheProtect{TTL: 300}
	}

	raw, getErr := client.Get(ctx, associate(key)).Result()
	if getErr == nil && raw != "" && !isNullSentinel(raw) {
		v, decodeErr := decodeVal[T](raw)
		if decodeErr == nil {
			return v, nil
		}
	}

	return cacheRemember[T](ctx, key, loader, cfg)
}
