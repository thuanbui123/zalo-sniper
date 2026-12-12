package main

import (
	"sync/atomic"
	"time"
)

const (
	dedupTableSize   = 4096
	dedupMask        = dedupTableSize - 1
	dedupMaxProbe    = 16
	rateRingSize     = 1024
	rateRingMask     = rateRingSize - 1
	slotStateEmpty   = 0
	slotStateWriting = 1
	slotStateReady   = 2
)

type dedupSlot struct {
	state     atomic.Uint32
	h1        uint64
	h2        uint64
	expiresNS int64
}

// LockFreeMsgDedup chống trùng msgId bằng bảng băm vòng kích thước cố định & atomic CAS (0-alloc, không Mutex).
type LockFreeMsgDedup struct {
	ttlNS int64
	slots [dedupTableSize]dedupSlot
}

func NewLockFreeMsgDedup(ttl time.Duration) *LockFreeMsgDedup {
	return &LockFreeMsgDedup{
		ttlNS: ttl.Nanoseconds(),
	}
}

// Claim trả về true nếu msgID chưa xuất hiện (hoặc đã hết hạn TTL), false nếu trùng.
func (d *LockFreeMsgDedup) Claim(msgID string, nowNS int64) bool {
	if msgID == "" {
		return true
	}
	h1, h2 := hashMsgID128(msgID)
	exp := nowNS + d.ttlNS
	start := int(h1 & dedupMask)

	for i := 0; i < dedupMaxProbe; i++ {
		idx := (start + i) & dedupMask
		slot := &d.slots[idx]
		st := slot.state.Load()

		if st == slotStateReady {
			if slot.h1 == h1 && slot.h2 == h2 && nowNS < slot.expiresNS {
				return false
			}
			if nowNS >= slot.expiresNS && slot.state.CompareAndSwap(slotStateReady, slotStateWriting) {
				slot.h1 = h1
				slot.h2 = h2
				slot.expiresNS = exp
				slot.state.Store(slotStateReady)
				return true
			}
			continue
		}

		if st == slotStateEmpty && slot.state.CompareAndSwap(slotStateEmpty, slotStateWriting) {
			slot.h1 = h1
			slot.h2 = h2
			slot.expiresNS = exp
			slot.state.Store(slotStateReady)
			return true
		}
	}

	// Fallback evict slot đầu tiên nếu toàn bộ cửa sổ probe bị lấp đầy
	slot := &d.slots[start]
	for {
		st := slot.state.Load()
		if st == slotStateWriting {
			continue
		}
		if slot.state.CompareAndSwap(st, slotStateWriting) {
			if st == slotStateReady && slot.h1 == h1 && slot.h2 == h2 && nowNS < slot.expiresNS {
				slot.state.Store(slotStateReady)
				return false
			}
			slot.h1 = h1
			slot.h2 = h2
			slot.expiresNS = exp
			slot.state.Store(slotStateReady)
			return true
		}
	}
}

func hashMsgID128(s string) (uint64, uint64) {
	const (
		offset64 = 14695981039346656037
		prime64  = 1099511628211
	)
	var h1 uint64 = offset64
	var h2 uint64 = 0x9e3779b97f4a7c15
	for i := 0; i < len(s); i++ {
		c := uint64(s[i])
		h1 ^= c
		h1 *= prime64
		h2 = (h2 << 7) | (h2 >> 57)
		h2 ^= c + 0x517cc1b727220a95
	}
	h2 ^= uint64(len(s))
	h2 *= 0xbf58476d1ce4e5b9
	h2 ^= h2 >> 31
	return h1, h2
}

// SafetyGuard dùng hoàn toàn atomic + ring buffer cố định cho tốc độ < 100 ns trên luồng nóng.
type SafetyGuard struct {
	killed                  atomic.Bool
	mode                    atomic.Int32
	consecutiveFailures     atomic.Int32
	maxOrdersPerHour        atomic.Int32
	minSendIntervalNS       atomic.Int64
	circuitBreakerThreshold atomic.Int32

	lastSendNS  atomic.Int64
	head        atomic.Uint64
	tail        atomic.Uint64
	activeCount atomic.Int64
	ring        [rateRingSize]atomic.Int64
}

func NewSafetyGuard(mode RunMode, maxOrdersPerHour int) *SafetyGuard {
	sg := &SafetyGuard{}
	sg.mode.Store(int32(mode))
	sg.maxOrdersPerHour.Store(int32(maxOrdersPerHour))
	sg.minSendIntervalNS.Store(int64(DefaultMinSendIntervalMS) * int64(time.Millisecond))
	sg.circuitBreakerThreshold.Store(DefaultCircuitBreakerThreshold)
	return sg
}

func NewSafetyGuardFromConfig(cfg AppConfig) *SafetyGuard {
	sg := NewSafetyGuard(cfg.Mode, cfg.MaxOrdersPerHour)
	sg.Reload(cfg)
	return sg
}

func (s *SafetyGuard) Reload(cfg AppConfig) {
	s.maxOrdersPerHour.Store(int32(cfg.MaxOrdersPerHour))
	s.minSendIntervalNS.Store(int64(cfg.MinSendIntervalMS) * int64(time.Millisecond))
	if cfg.CircuitBreakerThreshold > 0 {
		s.circuitBreakerThreshold.Store(int32(cfg.CircuitBreakerThreshold))
	}
}

func (s *SafetyGuard) Kill()             { s.killed.Store(true) }
func (s *SafetyGuard) Resume()           { s.killed.Store(false); s.consecutiveFailures.Store(0) }
func (s *SafetyGuard) IsKilled() bool    { return s.killed.Load() }
func (s *SafetyGuard) SetMode(m RunMode) { s.mode.Store(int32(m)) }
func (s *SafetyGuard) GetMode() RunMode  { return RunMode(s.mode.Load()) }

func (s *SafetyGuard) AllowSend() (bool, string) {
	allowed, reason, _ := s.ReserveSend()
	return allowed, reason
}

// ReserveSend kiểm tra KillSwitch, DryRun, Cooldown và HourlyLimit hoàn toàn lock-free.
func (s *SafetyGuard) ReserveSend() (allowed bool, reason string, slotID uint64) {
	if s.killed.Load() {
		return false, "KILL_SWITCH_ACTIVE", 0
	}
	if s.GetMode() == ModeDryRun {
		return false, "DRY_RUN_MODE", 0
	}

	nowNS := time.Now().UnixNano()
	s.expireOldSlots(nowNS)

	minInterval := s.minSendIntervalNS.Load()
	if minInterval > 0 {
		for {
			prev := s.lastSendNS.Load()
			if prev > 0 && nowNS-prev < minInterval {
				return false, "COOLDOWN_ACTIVE", 0
			}
			if s.lastSendNS.CompareAndSwap(prev, nowNS) {
				break
			}
		}
	}

	limit := int64(s.maxOrdersPerHour.Load())
	if limit > 0 {
		if cur := s.activeCount.Add(1); cur > limit {
			s.activeCount.Add(-1)
			return false, "HOURLY_LIMIT_REACHED", 0
		}
	} else {
		s.activeCount.Add(1)
	}

	seq := s.head.Add(1) - 1
	s.ring[seq&rateRingMask].Store(nowNS)
	return true, "OK", seq + 1
}

func (s *SafetyGuard) expireOldSlots(nowNS int64) {
	cutoff := nowNS - int64(time.Hour)
	for {
		tail := s.tail.Load()
		head := s.head.Load()
		if tail >= head {
			return
		}
		idx := tail & rateRingMask
		ts := s.ring[idx].Load()
		if ts != 0 && ts > cutoff {
			return
		}
		if s.tail.CompareAndSwap(tail, tail+1) {
			if old := s.ring[idx].Swap(0); old != 0 {
				s.activeCount.Add(-1)
			}
		}
	}
}

// RollbackReservation hoàn trả slot nếu ghi socket thất bại.
func (s *SafetyGuard) RollbackReservation(slotID uint64) {
	if slotID == 0 {
		return
	}
	idx := (slotID - 1) & rateRingMask
	if old := s.ring[idx].Swap(0); old != 0 {
		s.activeCount.Add(-1)
	}
}

func (s *SafetyGuard) RecordSuccess() {
	s.consecutiveFailures.Store(0)
}

func (s *SafetyGuard) RecordFailure() (tripped bool, failures int) {
	n := int(s.consecutiveFailures.Add(1))
	threshold := int(s.circuitBreakerThreshold.Load())
	if threshold > 0 && n >= threshold {
		s.SetMode(ModeDryRun)
		return true, n
	}
	return false, n
}

func (s *SafetyGuard) Stats() (hourlyCount int, consecutiveFailures int) {
	s.expireOldSlots(time.Now().UnixNano())
	c := int(s.activeCount.Load())
	if c < 0 {
		c = 0
	}
	return c, int(s.consecutiveFailures.Load())
}
