package redis

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/go-redis/redis/v8"
)

// TestGetOrLoadHit 命中缓存时不回源
func TestGetOrLoadHit(t *testing.T) {
	//mr := setupMiniredis(t)

	ctx, cannel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cannel()
	// 字符串类型存储时不经过 JSON，直接写入原始值
	Set(ctx, "protect-test:hit", "cached", 0)

	loaded := 0
	val, err := GetOrLoad(ctx, "hit", func(ctx context.Context) (string, error) {
		loaded++
		return "from-db", nil
	}, &CacheProtect{TTL: 60})
	if err != nil {
		t.Fatal(err)
	}
	if val != "cached" {
		t.Fatalf("val = %q, want %q", val, "cached")
	}
	if loaded != 0 {
		t.Fatalf("loader called %d times, want 0", loaded)
	}
}

// TestGetOrLoadMiss 未命中时回源并写回缓存，二次读取直接命中
func TestGetOrLoadMiss(t *testing.T) {
	ctx, cannel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cannel()

	loaded := 0
	loader := func(ctx context.Context) (int, error) {
		loaded++
		return 42, nil
	}

	cfg := &CacheProtect{TTL: 60}
	val, err := GetOrLoad(ctx, "miss", loader, cfg)
	if err != nil {
		t.Fatal(err)
	}
	if val != 42 || loaded != 1 {
		t.Fatalf("val = %d, loaded = %d, want 42, 1", val, loaded)
	}

	// 第二次应命中缓存
	val, err = GetOrLoad(ctx, "miss", loader, cfg)
	if err != nil {
		t.Fatal(err)
	}
	if val != 42 || loaded != 1 {
		t.Fatalf("val = %d, loaded = %d, want 42, 1 (cache hit)", val, loaded)
	}
}

// TestGetOrLoadPenetration 防穿透：数据源不存在时写入空值标记，TTL 内不再回源
func TestGetOrLoadPenetration(t *testing.T) {
	ctx, cannel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cannel()

	loaded := 0
	loader := func(ctx context.Context) (string, error) {
		loaded++
		return "", ErrCacheNotFound
	}

	cfg := &CacheProtect{TTL: 60, NullTTL: 30}
	if _, err := GetOrLoad(ctx, "ghost", loader, cfg); !errors.Is(err, ErrCacheNotFound) {
		t.Fatalf("err = %v, want ErrCacheNotFound", err)
	}

	// 后续相同 key 请求应被空值标记拦截，仍返回未命中但不再回源
	for i := 0; i < 10; i++ {
		if _, err := GetOrLoad(ctx, "ghost", loader, cfg); !errors.Is(err, redis.Nil) && !errors.Is(err, ErrCacheNotFound) {
			t.Fatalf("req %d: unexpected err %v", i, err)
		}
	}
	if loaded != 1 {
		t.Fatalf("loader called %d times, want 1 (null sentinel should block)", loaded)
	}
}

// TestGetOrLoadBreakdown 防击穿：并发未命中时通过互斥回源只发生一次
func TestGetOrLoadBreakdown(t *testing.T) {
	ctx, cannel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cannel()

	var mu sync.Mutex
	loaded := 0
	release := make(chan struct{})
	loader := func(ctx context.Context) (string, error) {
		mu.Lock()
		loaded++
		mu.Unlock()
		<-release // 模拟慢查询，放大并发窗口
		return "value", nil
	}

	cfg := &CacheProtect{TTL: 60, Mutex: 500}
	const workers = 20
	var wg sync.WaitGroup
	results := make([]string, workers)
	errs := make([]error, workers)
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			results[i], errs[i] = GetOrLoad(ctx, "hot", loader, cfg)
		}(i)
	}

	time.Sleep(50 * time.Millisecond) // 让所有 goroutine 进入回源等待
	close(release)
	wg.Wait()

	for i := 0; i < workers; i++ {
		if errs[i] != nil {
			t.Fatalf("worker %d: err = %v", i, errs[i])
		}
		if results[i] != "value" {
			t.Fatalf("worker %d: val = %q, want %q", i, results[i], "value")
		}
	}
	if loaded > workers/2 {
		t.Fatalf("loader called %d times, singleflight/mutex should collapse concurrency", loaded)
	}
}

// TestGetOrLoadAvalancheJitter 防雪崩：过期时间在 TTL 与 TTL+Jitter 区间内浮动
func TestGetOrLoadAvalancheJitter(t *testing.T) {
	ctx, cannel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cannel()

	cfg := &CacheProtect{TTL: 100, Jitter: 50}
	ttls := make(map[time.Duration]bool)
	for i := 0; i < 20; i++ {
		key := time.Now().String()
		cur := i
		loader := func(ctx context.Context) (int, error) {
			return cur, nil
		}
		if _, err := GetOrLoad(ctx, key, loader, cfg); err != nil {
			t.Fatal(err)
		}
		ttl, _ := TTL(ctx, "protect-test:"+key)
		if ttl < 100*time.Second || ttl > 150*time.Second {
			t.Fatalf("ttl = %v, want in [100s, 150s]", ttl)
		}
		ttls[ttl] = true
	}
	if len(ttls) < 2 {
		t.Fatal("jitter produced identical TTL for all keys, want randomized")
	}
}

// TestGetOrLoadLoaderError 数据源其他错误不污染缓存
func TestGetOrLoadLoaderError(t *testing.T) {
	ctx, cannel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cannel()

	want := errors.New("db down")
	_, err := GetOrLoad(ctx, "errkey", func(ctx context.Context) (string, error) {
		return "", want
	}, &CacheProtect{TTL: 60, NullTTL: 30})
	if !errors.Is(err, want) {
		t.Fatalf("err = %v, want %v", err, want)
	}
	if IsExist(ctx, "protect-test:errkey") {
		t.Fatal("loader error should not write anything to cache")
	}
}

// TestGetOrLoadDecodeErrorRebuild 缓存值损坏时视为未命中并回源重建
func TestGetOrLoadDecodeErrorRebuild(t *testing.T) {
	ctx, cannel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cannel()

	type profile struct {
		Name string `json:"name"`
	}

	Set(ctx, "protect-test:broken", `{not json`, 0)

	loaded := 0
	val, err := GetOrLoad(ctx, "broken", func(ctx context.Context) (profile, error) {
		loaded++
		return profile{Name: "rebuilt"}, nil
	}, &CacheProtect{TTL: 60})
	if err != nil {
		t.Fatal(err)
	}
	if loaded != 1 || val.Name != "rebuilt" {
		t.Fatalf("loaded = %d, val = %+v, want 1, {Name: rebuilt}", loaded, val)
	}
}

// TestRemember Remember 写入带抖动 TTL 的缓存
func TestRemember(t *testing.T) {
	ctx, cannel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cannel()

	if err := Remember(ctx, "warm", "v", 100, 20); err != nil {
		t.Fatal(err)
	}
	ttl, _ := TTL(ctx, "protect-test:warm")
	if ttl < 100*time.Second || ttl > 120*time.Second {
		t.Fatalf("ttl = %v, want in [100s, 120s]", ttl)
	}
}

// TestCacheRememberSentinelRebuild 占位标记命中时 CacheRemember 应回源重建
func TestCacheRememberSentinelRebuild(t *testing.T) {
	ctx, cannel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cannel()

	Set(ctx, "protect-test:placeholder", nullSentinel, 0)

	val, err := CacheRemember(ctx, "placeholder", func(ctx context.Context) (string, error) {
		return "fresh", nil
	}, &CacheProtect{TTL: 60})
	if err != nil {
		t.Fatal(err)
	}
	if val != "fresh" {
		t.Fatalf("val = %q, want %q", val, "fresh")
	}
}
