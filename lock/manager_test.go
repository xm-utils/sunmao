package lock

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// localManager 用进程内 Local 作后端工厂,把 PollInterval 调短以便阻塞等待类用例快速收敛。
func localManager(t *testing.T, opts ...ManagerOption) *Manager {
	t.Helper()
	m, err := NewManager(func(key string) (Mutex, error) {
		return New(Config{Key: key, PollInterval: 2 * time.Millisecond})
	}, opts...)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	t.Cleanup(func() { _ = m.Close() })
	return m
}

func TestManager_DifferentKeysIndependent(t *testing.T) {
	m := localManager(t)
	ctx := context.Background()

	if err := m.Lock(ctx, "a"); err != nil {
		t.Fatal(err)
	}
	if err := m.Lock(ctx, "b"); err != nil {
		t.Fatal(err)
	}
	if got := fmt.Sprint(m.Keys()); got != "[a b]" {
		t.Fatalf("两键应并存,实际 %s", got)
	}

	// 释放 a 不影响 b;refcount 让 a 用完后自清理
	if err := m.Unlock(ctx, "a"); err != nil {
		t.Fatal(err)
	}
	if got := fmt.Sprint(m.Keys()); got != "[b]" {
		t.Fatalf("a 应已摘除,实际 %s", got)
	}
	if m.Held("a") {
		t.Fatal("a 不应仍持有")
	}
	_ = m.Unlock(ctx, "b")
}

func TestManager_SameKeyBusyAcrossGoroutines(t *testing.T) {
	m := localManager(t)
	ctx := context.Background()

	if err := m.Lock(ctx, "x"); err != nil { // 主 goroutine 持有
		t.Fatal(err)
	}

	busy := make(chan error, 1)
	go func() { busy <- m.TryLock(ctx, "x") }() // 跨 goroutine 应撞 busy

	if err := <-busy; !errors.Is(err, ErrBusy) {
		t.Fatalf("另一 goroutine 应得 ErrBusy,实际 %v", err)
	}
	// 失败的那次 TryLock 已就地归还引用,主持有者仍握着同一实例
	if !m.Held("x") {
		t.Fatal("主持有者应仍持有")
	}
	if err := m.Unlock(ctx, "x"); err != nil {
		t.Fatal(err)
	}
	if len(m.Keys()) != 0 {
		t.Fatalf("全部释放后缓存应为空,残留 %v", m.Keys())
	}
}

func TestManager_ReentrantSameGoroutine(t *testing.T) {
	m := localManager(t)
	ctx := context.Background()

	if err := m.Lock(ctx, "x"); err != nil {
		t.Fatal(err)
	}
	if err := m.Lock(ctx, "x"); err != nil { // 同 goroutine 重入
		t.Fatalf("同 goroutine 应可重入,实际 %v", err)
	}

	// 内层释放只减一层:实例仍在缓存、仍处于持有
	if err := m.Unlock(ctx, "x"); err != nil {
		t.Fatal(err)
	}
	if len(m.Keys()) != 1 || !m.Held("x") {
		t.Fatalf("重入内层释放后外层仍应持有,keys=%v", m.Keys())
	}
	// 外层释放:深度归零、引用清零 → 自清理
	if err := m.Unlock(ctx, "x"); err != nil {
		t.Fatal(err)
	}
	if len(m.Keys()) != 0 {
		t.Fatalf("外层释放后应为空,残留 %v", m.Keys())
	}
}

// TestManager_RespectsBlocker 验证阻塞等待者不会被"释放在飞实例"半路抛弃:
// 主持有者 Unlock 时,等待者的 transient ref 仍 >0,实例必须存活并让等待者平滑接管。
func TestManager_RespectsBlocker(t *testing.T) {
	m := localManager(t)
	ctx := context.Background()

	if err := m.Lock(ctx, "x"); err != nil {
		t.Fatal(err)
	}

	done := make(chan error, 1)
	go func() {
		if err := m.Lock(ctx, "x"); err != nil { // 阻塞排队
			done <- err
			return
		}
		done <- m.Unlock(ctx, "x") // 同 goroutine 自行释放
	}()

	time.Sleep(30 * time.Millisecond) // 让等待者进入轮询
	if err := m.Unlock(ctx, "x"); err != nil {
		t.Fatalf("主持有者释放失败: %v", err)
	}

	if err := <-done; err != nil {
		t.Fatalf("等待者应平滑接管并自行释放,却得到: %v", err)
	}
	if len(m.Keys()) != 0 {
		t.Fatalf("全部释放后应为空,残留 %v", m.Keys())
	}
}

func TestManager_MaxHoldForceRelease(t *testing.T) {
	m := localManager(t, WithMaxHold(50*time.Millisecond))
	ctx := context.Background()

	if err := m.Lock(ctx, "leak"); err != nil { // 取锁后故意不 Unlock
		t.Fatal(err)
	}
	if len(m.Keys()) != 1 {
		t.Fatalf("持锁期间应有一个活跃键,实际 %v", m.Keys())
	}

	// 等待 MaxHold 到点,管理器应强制回收:摘出 map + Close(停看门狗、归还租约)
	deadline := time.Now().Add(2 * time.Second)
	for len(m.Keys()) != 0 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if len(m.Keys()) != 0 {
		t.Fatalf("MaxHold 后应已强制回收,残留 %v", m.Keys())
	}
	if m.Held("leak") {
		t.Fatal("强制回收后不应仍持有")
	}

	// 漏掉的那次 Unlock 现在拿不到实例 → ErrNotHeld(而非 panic 或误释放他人)
	if err := m.Unlock(ctx, "leak"); !errors.Is(err, ErrNotHeld) {
		t.Fatalf("被强制回收后 Unlock 应报 ErrNotHeld,实际 %v", err)
	}
	// 同一 key 重新可获取:证明锁没被永久卡死
	if err := m.TryLock(ctx, "leak"); err != nil {
		t.Fatalf("强制回收后应可重新获取: %v", err)
	}
	_ = m.Unlock(ctx, "leak")
}

func TestManager_UnlockUnpaired(t *testing.T) {
	m := localManager(t)
	if err := m.Unlock(context.Background(), "never-locked"); !errors.Is(err, ErrNotHeld) {
		t.Fatalf("无配对的 Unlock 应报 ErrNotHeld,实际 %v", err)
	}
}

func TestManager_CloseRejectsAndReleases(t *testing.T) {
	m := localManager(t)
	ctx := context.Background()
	if err := m.Lock(ctx, "x"); err != nil {
		t.Fatal(err)
	}

	if err := m.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if len(m.Keys()) != 0 {
		t.Fatalf("Close 后缓存应清空,残留 %v", m.Keys())
	}
	// 关闭后一律 ErrClosed;重复 Close 幂等
	if err := m.Lock(ctx, "y"); !errors.Is(err, ErrClosed) {
		t.Fatalf("关闭后 Lock 应报 ErrClosed,实际 %v", err)
	}
	if err := m.TryLock(ctx, "y"); !errors.Is(err, ErrClosed) {
		t.Fatalf("关闭后 TryLock 应报 ErrClosed,实际 %v", err)
	}
	if err := m.Close(); err != nil {
		t.Fatalf("重复 Close 应为 nil,实际 %v", err)
	}
}

func TestManager_Do(t *testing.T) {
	m := localManager(t)
	ctx := context.Background()

	var ran bool
	err := m.Do(ctx, "x", func() error {
		ran = true
		if !m.Held("x") {
			t.Error("Do 的 fn 执行时应处于持锁状态")
		}
		return nil
	})
	if err != nil || !ran {
		t.Fatalf("Do 正常路径: err=%v ran=%v", err, ran)
	}
	if len(m.Keys()) != 0 {
		t.Fatalf("Do 结束后应已释放并自清理,残留 %v", m.Keys())
	}
}

func TestManager_DoErrorReleases(t *testing.T) {
	m := localManager(t)
	sentinel := errors.New("业务失败")
	err := m.Do(context.Background(), "x", func() error { return sentinel })
	if !errors.Is(err, sentinel) {
		t.Fatalf("Do 应透传 fn 错误,实际 %v", err)
	}
	if len(m.Keys()) != 0 {
		t.Fatalf("fn 出错也应释放,残留 %v", m.Keys())
	}
}

func TestManager_DoPanicReleases(t *testing.T) {
	m := localManager(t)
	func() {
		defer func() {
			if r := recover(); r == nil {
				t.Error("Do 应把 fn 的 panic 原样抛回")
			}
		}()
		_ = m.Do(context.Background(), "x", func() error { panic("boom") })
	}()
	// panic 路径也必须归还锁:可再次获取即证明没漏
	if err := m.TryLock(context.Background(), "x"); err != nil {
		t.Fatalf("panic 后应已释放,重新获取失败: %v", err)
	}
	_ = m.Unlock(context.Background(), "x")
}

func TestManager_InvalidConfig(t *testing.T) {
	if _, err := NewManager(nil); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("nil 工厂应报 ErrInvalidConfig,实际 %v", err)
	}
	if _, err := NewManager(func(string) (Mutex, error) { return nil, nil },
		WithMaxHold(-time.Second)); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("负 MaxHold 应报 ErrInvalidConfig,实际 %v", err)
	}
}

// TestManager_ConcurrentManyKeys 多 goroutine 抢少数几个键:验证进程内互斥(每个键的
// 临界区不并发)与 refcount 在 -race 下无数据竞争,跑完缓存清空。
func TestManager_ConcurrentManyKeys(t *testing.T) {
	m := localManager(t)
	ctx := context.Background()

	const (
		keys    = 3
		waiters = 8
	)
	var (
		inside  int32 // 同一时刻处于临界区的 goroutine 数(按全局看应 ≤ keys,这里逐键更严)
		maxNest int32 // 观测到的最大并发进入数(应为 1:同键串行)
		perKey  = make([]int32, keys)
		done    sync.WaitGroup
	)

	for k := 0; k < keys; k++ {
		key := fmt.Sprintf("k%d", k)
		for w := 0; w < waiters; w++ {
			done.Add(1)
			go func(k int, key string) {
				defer done.Done()
				err := m.Do(ctx, key, func() error {
					cur := atomic.AddInt32(&perKey[k], 1)
					for {
						old := atomic.LoadInt32(&maxNest)
						if cur <= old || atomic.CompareAndSwapInt32(&maxNest, old, cur) {
							break
						}
					}
					atomic.AddInt32(&inside, 1)
					atomic.AddInt32(&inside, -1)
					atomic.AddInt32(&perKey[k], -1)
					return nil
				})
				if err != nil {
					t.Errorf("Do(%s): %v", key, err)
				}
			}(k, key)
		}
	}
	done.Wait()

	if maxNest != 1 {
		t.Fatalf("同键临界区不应并发,最大重入并发 = %d", maxNest)
	}
	if len(m.Keys()) != 0 {
		t.Fatalf("全部完成后缓存应为空,残留 %v", m.Keys())
	}
}

func ExampleManager() {
	mgr, _ := NewManager(func(key string) (Mutex, error) {
		return New(Config{Key: key})
	})
	defer mgr.Close()
	ctx := context.Background()

	// 一个管理器同时托管多个业务键,各键互不干扰
	_ = mgr.Lock(ctx, "job:report")
	_ = mgr.TryLock(ctx, "job:cleanup")
	fmt.Println("活跃键 =", mgr.Keys())
	fmt.Println("report 持有中 =", mgr.Held("job:report"))

	_ = mgr.Unlock(ctx, "job:report")
	_ = mgr.Unlock(ctx, "job:cleanup")
	fmt.Println("释放后活跃键 =", mgr.Keys())

	// Do 收敛加解锁配对:闭包内持锁,返回即释放并自清理
	err := mgr.Do(ctx, "order:1001", func() error {
		fmt.Println("订单处理持锁中 =", mgr.Held("order:1001"))
		return nil
	})
	fmt.Println("Do err =", err, "Do 结束后活跃键 =", mgr.Keys())
	// Output:
	// 活跃键 = [job:cleanup job:report]
	// report 持有中 = true
	// 释放后活跃键 = []
	// 订单处理持锁中 = true
	// Do err = <nil> Do 结束后活跃键 = []
}
