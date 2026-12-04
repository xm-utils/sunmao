package common

import (
	"fmt"
	"sync"
	"time"
)

// Snowflake 雪花算法生成器
// 结构: 0 | 41位时间戳 | 10位机器ID | 12位序列号
type Snowflake struct {
	mu           sync.Mutex
	epoch        int64 // 起始时间戳（毫秒）
	machineID    int64 // 机器ID (0-1023)
	datacenterID int64 // 数据中心ID (0-31)
	sequence     int64 // 序列号 (0-4095)
	lastTime     int64 // 上次生成时间
}

const (
	// 位数分配
	timeBits       = 41
	machineBits    = 10
	datacenterBits = 5
	sequenceBits   = 12

	// 最大值
	maxMachine    = -1 ^ (-1 << machineBits)    // 1023
	maxDatacenter = -1 ^ (-1 << datacenterBits) // 31
	maxSequence   = -1 ^ (-1 << sequenceBits)   // 4095

	// 位移
	timeShift       = machineBits + datacenterBits + sequenceBits
	datacenterShift = machineBits + sequenceBits
	machineShift    = sequenceBits
)

var (
	snowflakeOnce sync.Once
	snowflake     *Snowflake
)

// InitSnowflake 初始化雪花算法（服务启动时调用一次）
// machineID: 机器ID (0-1023)
// datacenterID: 数据中心ID (0-31)
func InitSnowflake(machineID, datacenterID int64) error {
	if machineID < 0 || machineID > maxMachine {
		return fmt.Errorf("machineID must be between 0 and %d", maxMachine)
	}
	if datacenterID < 0 || datacenterID > maxDatacenter {
		return fmt.Errorf("datacenterID must be between 0 and %d", maxDatacenter)
	}

	var initErr error
	snowflakeOnce.Do(func() {
		// 使用自定义起始时间（2024-01-01 00:00:00）
		epoch := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC).UnixMilli()

		snowflake = &Snowflake{
			epoch:        epoch,
			machineID:    machineID,
			datacenterID: datacenterID,
			sequence:     0,
			lastTime:     0,
		}
	})

	return initErr
}

// GenerateID 生成唯一ID（返回 uint64 避免负数问题）
func (s *Snowflake) GenerateID() uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()

	now := time.Now().UnixMilli()

	// 时钟回拨检测
	if now < s.lastTime {
		// 如果时钟回拨，抛出异常或等待
		panic(fmt.Sprintf("clock moved backwards! Refusing to generate id for %d milliseconds", s.lastTime-now))
	}

	// 如果是同一毫秒内，序列号递增
	if now == s.lastTime {
		s.sequence = (s.sequence + 1) & maxSequence
		// 如果序列号溢出，等待下一毫秒
		if s.sequence == 0 {
			for now <= s.lastTime {
				now = time.Now().UnixMilli()
			}
		}
	} else {
		s.sequence = 0
	}

	s.lastTime = now

	// 组合ID（使用 uint64 避免符号位问题）
	id := uint64((now-s.epoch))<<timeShift |
		uint64(s.datacenterID)<<datacenterShift |
		uint64(s.machineID)<<machineShift |
		uint64(s.sequence)

	return id
}

// GenerateOrderNo 生成订单号
// prefix: 订单前缀（如 SKD, DFD, VAD）
func GenerateOrderNo(prefix string) string {
	if snowflake == nil {
		panic("snowflake not initialized, call InitSnowflake first")
	}

	id := snowflake.GenerateID()
	// 使用 %d 格式化 uint64
	return fmt.Sprintf("%s%d", prefix, id)
}

// GetMachineInfo 获取机器信息（用于调试）
func GetMachineInfo() (machineID, datacenterID int64) {
	if snowflake == nil {
		return 0, 0
	}
	return snowflake.machineID, snowflake.datacenterID
}
