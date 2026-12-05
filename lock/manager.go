// Package lock
// manager.go 提供「单实例多锁」的顶层入口 Manager:
// 按 key 惰性创建后端 Mutex,用引用计数托管其生命周期——refs 归零即 Close 并从
// map 摘除,于是高基数业务键也不会让缓存无限膨胀;复用时对
// Local / redisstore / consulstore 三端一致(通过工厂函数注入,管理器本身后端无关)。
//
// 为什么不直接把 key 参数塞进 Mutex 契约:
//   - 零破坏:Mutex / Fencer / Holder / Refresher / Statser 契约与 Config.Key 语义原封不动,
//     已发布的 lock/v0.0.x 调用方与 metrics/adapter/lock 均不受影响;
//   - 天然正确:每 key 一份独立租约 + 一个看门狗,恰好对应后端「一实例=一锁」的既定形态,
//     无需把单条续期改造成「一个 goroutine 扫描多条租约」这种易错结构;
//   - 自清理:空闲且无引用的实例用完即焚,不引入后台清扫 goroutine。
//
// 关键前提:三后端在「未持锁」状态下都不占后台资源——看门狗只在持锁期间存活
// (首次 acquire 起、深度归零或 Close 停),Consul 会话同样惰性建/销毁。
// 因此缓存一个未持有的 Mutex 只是几十字节的结构体。
package lock

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"sync"
	"time"
)

// ManagerOption 是 NewManager 的可选参数。
type ManagerOption func(*Manager)

// WithMaxHold 给「单次连续持锁」加一个硬上限:超过则管理器强制 Close 该 per-key
// Mutex(底层看门狗随之停止、服务端租约被归还),并把条目从 map 摘除;漏掉的那次
// Unlock 之后会拿到 ErrNotHeld。默认 0 表示不启用。
//
// 它专门兜住最容易在 Manager 模式下放大的泄漏形态:调用方持锁后忘了 Unlock
// (panic 被吞、逻辑分支漏放),缓存让这把 Mutex 常驻、看门狗便永续续期,锁再也无人能拿。
// 正常路径靠 defer Unlock 或 Do 即可归还,无需开启本项;d<=0 视为关闭。
func WithMaxHold(d time.Duration) ManagerOption {
	return func(m *Manager) { m.maxHold = d }
}

// entry 是按 key 缓存的 per-key Mutex 及其托管状态。
// refs 统计「正在持锁」与「正在阻塞等待」两类在飞调用者;两者都退出才允许销毁,
// 从而保证阻塞 Lock 的等待者不会在交接瞬间被扔到一把已 Close 的锁上。
type entry struct {
	mu      Mutex
	refs    int         // 活跃引用数:持锁者 + 在飞等待者
	holders int         // 已成功获取、尚未释放的持锁数(用于 MaxHold 计时边界)
	timer   *time.Timer // MaxHold 到点触发 forceRelease
}

// Manager 单实例多锁管理器:对外是「一个对象管一堆 key」,对内每个 key 一把后端 Mutex。
// 可被多个 goroutine 并发使用。契约:
//
//   - 同 key + 同 goroutine 可重入(依赖后端 Mutex 的 goroutine 绑定 Owner);
//   - 同 key + 跨 goroutine 互斥(ErrBusy 或阻塞等待);不同 key 完全独立;
//   - 某 key 的 refs 归 0 且无持锁时,自动 Close 并从缓存摘除,不留空闲实例;
//   - Close 一次性回收全部 per-key Mutex,可重复调用;关闭后 Lock/TryLock 报 ErrClosed。
//
// 需要「一次操作同一 key 多次」的批处理请复用同一个 Manager,以摊薄建实例成本;
// 高基数键(如每请求一个 ID)同样安全——用完即焚,缓存规模始终等于当前活跃 key 数。
type Manager struct {
	newLock func(key string) (Mutex, error)
	maxHold time.Duration

	mu     sync.Mutex
	locks  map[string]*entry
	closed bool
}

// NewManager 创建多锁管理器。newLock 需在给定 key 时返回一个「Config.Key 已绑定为该
// key」的后端 Mutex;工厂返回的 error 会原样透出且不落缓存。典型接法:
//
//	// 进程内
//	mgr, _ := lock.NewManager(func(key string) (lock.Mutex, error) {
//	    return lock.New(lock.Config{Key: key, TTL: 30 * time.Second})
//	})
//	// Redis 后端(工厂里闭包捕获 client)
//	mgr, _ := lock.NewManager(func(key string) (lock.Mutex, error) {
//	    return redisstore.New(redisstore.Config{Client: rc, Config: lock.Config{Key: key}})
//	})
//
// newLock 为 nil 或 WithMaxHold 传了负值,返回包装 ErrInvalidConfig 的 error,不 panic。
func NewManager(newLock func(key string) (Mutex, error), opts ...ManagerOption) (*Manager, error) {
	if newLock == nil {
		return nil, fmt.Errorf("%w: newLock 工厂函数不能为 nil", ErrInvalidConfig)
	}
	m := &Manager{newLock: newLock, locks: make(map[string]*entry)}
	for _, opt := range opts {
		opt(m)
	}
	if m.maxHold < 0 {
		return nil, fmt.Errorf("%w: MaxHold 不能为负, 当前 %v", ErrInvalidConfig, m.maxHold)
	}
	return m, nil
}

// pin 取得(或惰性创建)该 key 的 entry 并占用一次引用。工厂在 m.mu 之外调用,
// 免得 user 提供的闭包偶发阻塞把其它 key 的操作一并卡住;并发首建时以先到者为准,
// 后到的重复实例就地 Close 丢弃。
func (m *Manager) pin(key string) (*entry, error) {
	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return nil, fmt.Errorf("%w: key=%s", ErrClosed, key)
	}
	if e, ok := m.locks[key]; ok {
		e.refs++
		m.mu.Unlock()
		return e, nil
	}
	m.mu.Unlock()

	mu, err := m.newLock(key)
	if err != nil {
		return nil, err
	}

	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		_ = mu.Close()
		return nil, fmt.Errorf("%w: key=%s", ErrClosed, key)
	}
	if existing, ok := m.locks[key]; ok {
		// 竞态:另一 goroutine 已建好实例,丢弃本次新建的
		existing.refs++
		m.mu.Unlock()
		_ = mu.Close()
		return existing, nil
	}
	e := &entry{mu: mu, refs: 1}
	m.locks[key] = e
	m.mu.Unlock()
	return e, nil
}

// unpin 释放一次引用。wasHeld=true 表示这是持锁者的收尾(需减 holders、视情况停计时)。
// 仅当「refs 归 0 且 map 里仍指向本 entry」时才 Close 并摘除——那个 map 归属判断
// 让它与 forceRelease 互斥:谁把条目从 map 摘走,谁才负责且只负责 Close 一次。
func (m *Manager) unpin(key string, e *entry, wasHeld bool) {
	m.mu.Lock()
	if wasHeld {
		e.holders--
		if e.holders == 0 && e.timer != nil {
			e.timer.Stop()
			e.timer = nil
		}
	}
	e.refs--
	dispose := e.refs <= 0 && m.locks[key] == e
	if dispose {
		delete(m.locks, key)
	}
	m.mu.Unlock()
	if dispose {
		// Close 放到 m.mu 之外:后端 Close 可能触达网络 IO,不能抱着管理器全局锁做
		_ = e.mu.Close()
	}
}

// markHeld 在一次成功获取后调用:登记持锁者;若启用了 MaxHold 且这是「从无人持有可能
// 变为持有」的第一次,起一个到点强制回收的定时器。重入不会重复起表(以首个持锁计时)。
func (m *Manager) markHeld(key string, e *entry) {
	m.mu.Lock()
	first := e.holders == 0
	e.holders++
	if first && m.maxHold > 0 && e.timer == nil {
		e.timer = time.AfterFunc(m.maxHold, func() { m.forceRelease(key, e) })
	}
	m.mu.Unlock()
}

// forceRelease 是 MaxHold 到点的兜底:把 entry 摘出 map 并 Close(停看门狗、归还租约),
// 使被漏掉 Unlock 的锁不再被无限续期。若条目已被正常释放(此刻不在 map 上),直接返回。
func (m *Manager) forceRelease(key string, e *entry) {
	m.mu.Lock()
	if m.locks[key] != e {
		m.mu.Unlock()
		return
	}
	delete(m.locks, key)
	e.timer = nil
	m.mu.Unlock()

	_ = e.mu.Close()
}

// Lock 阻塞获取指定 key 的锁,语义同后端 Mutex.Lock:成功、ctx 取消/超时、
// WaitTimeout 到点或后端故障分别返回对应结果。获取失败会自动归还本次引用,
// 不留悬空 entry。成功持锁后必须成对调用 Unlock。
func (m *Manager) Lock(ctx context.Context, key string) error {
	e, err := m.pin(key)
	if err != nil {
		return err
	}
	if err := e.mu.Lock(ctx); err != nil {
		m.unpin(key, e, false)
		return err
	}
	m.markHeld(key, e)
	return nil
}

// TryLock 非阻塞获取指定 key;被占用返回包装 ErrBusy 的 error(此时已就地归还引用)。
// 适合「有副本在做就本轮跳过」的定时任务。成功后须成对 Unlock。
func (m *Manager) TryLock(ctx context.Context, key string) error {
	e, err := m.pin(key)
	if err != nil {
		return err
	}
	if err := e.mu.TryLock(ctx); err != nil {
		m.unpin(key, e, false)
		return err
	}
	m.markHeld(key, e)
	return nil
}

// Unlock 释放指定 key 的锁,须与一次成功的 Lock/TryLock 配对。释放后该 key 的引用归零
// 且无人持有时,对应 Mutex 会被 Close 并从缓存摘除。找不到 entry(未持锁、已被
// MaxHold 强制回收、或管理器已关闭)返回包装 ErrNotHeld 的 error。
// 底层 Unlock 的错误(ErrLost/ErrNotHeld)原样透出,引用照常归还。
func (m *Manager) Unlock(ctx context.Context, key string) error {
	m.mu.Lock()
	e, ok := m.locks[key]
	m.mu.Unlock()
	if !ok {
		return fmt.Errorf("%w: key=%s 无对应锁实例(未持锁、已被强制回收或管理器已关闭)", ErrNotHeld, key)
	}
	err := e.mu.Unlock(ctx)
	m.unpin(key, e, true)
	return err
}

// Do 把「获取-执行-释放」收敛成一次调用,保证错误分支与 panic 都不会把锁漏在半路
// (语义与包级 Do 对齐,只是多了 key 维度)。fn 为 nil 返回 ErrInvalidConfig。
func (m *Manager) Do(ctx context.Context, key string, fn func() error) error {
	if fn == nil {
		return fmt.Errorf("%w: fn 不能为 nil", ErrInvalidConfig)
	}
	if err := m.Lock(ctx, key); err != nil {
		return err
	}

	var fnErr error
	func() {
		defer func() {
			if r := recover(); r != nil {
				// 临界区炸了也要先把锁还回去,否则他人得等满租期(或被 MaxHold 兜底)
				_ = m.Unlock(ctx, key)
				panic(r)
			}
		}()
		fnErr = fn()
	}()

	unlockErr := m.Unlock(ctx, key)
	if fnErr != nil {
		return errors.Join(fnErr, unlockErr)
	}
	return unlockErr
}

// Held 报告指定 key 在本管理器视图下是否被持有。后端不支持 Holder 或无对应实例时返回 false。
func (m *Manager) Held(key string) bool {
	e, ok := m.lookup(key)
	if !ok {
		return false
	}
	h, ok := e.mu.(Holder)
	return ok && h.Held()
}

// Fence 返回指定 key 本轮持锁的栅栏值;后端不支持 Fencer、未持锁或无对应实例时返回 0。
func (m *Manager) Fence(key string) uint64 {
	e, ok := m.lookup(key)
	if !ok {
		return 0
	}
	f, ok := e.mu.(Fencer)
	if !ok {
		return 0
	}
	return f.Fence()
}

// Stats 返回指定 key 的运行快照(后端需实现 Statser)。无对应实例或不支持时 ok=false。
func (m *Manager) Stats(key string) (st Stats, ok bool) {
	e, exist := m.lookup(key)
	if !exist {
		return Stats{}, false
	}
	s, ok := e.mu.(Statser)
	if !ok {
		return Stats{}, false
	}
	return s.Stats(), true
}

// StatsAll 返回当前缓存中所有 key 的运行快照,按 key 升序排列,供巡检/metrics 逐键取数。
// 只纳入实现了 Statser 的后端实例(Local/redisstore/consulstore 均已实现)。
func (m *Manager) StatsAll() []Stats {
	m.mu.Lock()
	entries := make([]*entry, 0, len(m.locks))
	for _, e := range m.locks {
		entries = append(entries, e)
	}
	m.mu.Unlock()

	out := make([]Stats, 0, len(entries))
	for _, e := range entries {
		if s, ok := e.mu.(Statser); ok {
			out = append(out, s.Stats())
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Key < out[j].Key })
	return out
}

// Keys 返回当前缓存中的全部 key(升序),主要用于测试与观测活跃锁集合。
func (m *Manager) Keys() []string {
	m.mu.Lock()
	keys := make([]string, 0, len(m.locks))
	for k := range m.locks {
		keys = append(keys, k)
	}
	m.mu.Unlock()
	sort.Strings(keys)
	return keys
}

// lookup 返回 key 对应的 entry(不占用引用,仅读观测)。
func (m *Manager) lookup(key string) (*entry, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	e, ok := m.locks[key]
	return e, ok
}

// Close 回收全部 per-key Mutex(停止各自看门狗、归还仍持有的租约)并拒绝后续获取。
// 可重复调用。仍在阻塞等待的调用者会在其下一轮尝试时收到 ErrClosed。
func (m *Manager) Close() error {
	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return nil
	}
	m.closed = true
	entries := m.locks
	m.locks = make(map[string]*entry)
	m.mu.Unlock()

	var errs []error
	for _, e := range entries {
		if e.timer != nil {
			e.timer.Stop()
		}
		if err := e.mu.Close(); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}
