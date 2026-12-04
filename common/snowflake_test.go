package common

import (
	"fmt"
	"sync"
	"testing"
)

func TestSnowflakeGenerateOrderNo(t *testing.T) {
	// 初始化雪花算法
	err := InitSnowflake(1, 0)
	if err != nil {
		t.Fatalf("初始化失败: %v", err)
	}

	// 生成订单号
	orderNo := GenerateOrderNo("SKD")
	t.Logf("生成的订单号: %s", orderNo)

	// 验证格式
	if len(orderNo) < 10 {
		t.Errorf("订单号长度异常: %s", orderNo)
	}

	// 验证前缀
	if orderNo[:3] != "SKD" {
		t.Errorf("订单号前缀错误: %s", orderNo)
	}
}

func TestSnowflakeUniqueness(t *testing.T) {
	// 重新初始化（测试环境）
	snowflakeOnce = sync.Once{}
	err := InitSnowflake(1, 0)
	if err != nil {
		t.Fatalf("初始化失败: %v", err)
	}

	// 生成大量订单号，检查是否重复
	count := 100000
	orderNos := make(map[string]bool)

	for i := 0; i < count; i++ {
		orderNo := GenerateOrderNo("TEST")
		if orderNos[orderNo] {
			t.Errorf("发现重复订单号: %s (第 %d 次生成)", orderNo, i+1)
		}
		orderNos[orderNo] = true
	}

	t.Logf("成功生成 %d 个唯一订单号", count)
}

func TestSnowflakeConcurrency(t *testing.T) {
	// 重新初始化
	snowflakeOnce = sync.Once{}
	err := InitSnowflake(1, 0)
	if err != nil {
		t.Fatalf("初始化失败: %v", err)
	}

	// 并发测试
	goroutines := 10
	perGoroutine := 10000
	totalCount := goroutines * perGoroutine

	orderNos := make(chan string, totalCount)
	var wg sync.WaitGroup

	// 启动多个 goroutine 同时生成订单号
	for i := 0; i < goroutines; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for j := 0; j < perGoroutine; j++ {
				orderNo := GenerateOrderNo(fmt.Sprintf("G%d", id))
				orderNos <- orderNo
			}
		}(i)
	}

	// 等待所有 goroutine 完成
	go func() {
		wg.Wait()
		close(orderNos)
	}()

	// 检查重复
	uniqueNos := make(map[string]bool)
	duplicates := 0

	for orderNo := range orderNos {
		if uniqueNos[orderNo] {
			t.Errorf("发现重复订单号: %s", orderNo)
			duplicates++
		}
		uniqueNos[orderNo] = true
	}

	if duplicates > 0 {
		t.Errorf("总共发现 %d 个重复订单号", duplicates)
	} else {
		t.Logf("并发测试通过: %d 个订单号全部唯一", totalCount)
	}
}

func TestSnowflakeTimeOrder(t *testing.T) {
	// 重新初始化
	snowflakeOnce = sync.Once{}
	err := InitSnowflake(1, 0)
	if err != nil {
		t.Fatalf("初始化失败: %v", err)
	}

	// 生成一系列订单号，验证趋势递增
	count := 100
	var prevID uint64 = 0

	for i := 0; i < count; i++ {
		id := snowflake.GenerateID()
		if id <= prevID {
			t.Errorf("ID 不是递增的: prev=%d, current=%d", prevID, id)
		}
		prevID = id
	}

	t.Log("时间顺序测试通过：ID 趋势递增")
}

func BenchmarkSnowflakeGenerate(b *testing.B) {
	// 重新初始化
	snowflakeOnce = sync.Once{}
	InitSnowflake(1, 0)

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		GenerateOrderNo("BENCH")
	}
}
