package main

import (
	"sync"
	"sync/atomic"
	"time"
)

type sendSlot struct {
	id uint64
	ts time.Time
}

type SafetyGuard struct {
	killed                  atomic.Bool
	mode                    atomic.Int32
	consecutiveFailures     atomic.Int32
	nextSlotID              atomic.Uint64
	mu                      sync.Mutex
	maxOrdersPerHour        int
	minSendInterval         time.Duration
	circuitBreakerThreshold int
	lastSendAt              time.Time
	sentSlots               []sendSlot
}

func NewSafetyGuard(mode RunMode, maxOrdersPerHour int) *SafetyGuard {
	sg := &SafetyGuard{
		maxOrdersPerHour:        maxOrdersPerHour,
		minSendInterval:         time.Duration(DefaultMinSendIntervalMS) * time.Millisecond,
		circuitBreakerThreshold: DefaultCircuitBreakerThreshold,
		sentSlots:               make([]sendSlot, 0, max(0, maxOrdersPerHour)),
	}
	sg.mode.Store(int32(mode))
	return sg
}

func NewSafetyGuardFromConfig(cfg AppConfig) *SafetyGuard {
	sg := NewSafetyGuard(cfg.Mode, cfg.MaxOrdersPerHour)
	sg.Reload(cfg)
	return sg
}

// Reload cập nhật nóng giới hạn an toàn mà không cần restart bot.
func (s *SafetyGuard) Reload(cfg AppConfig) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.maxOrdersPerHour = cfg.MaxOrdersPerHour
	s.minSendInterval = time.Duration(cfg.MinSendIntervalMS) * time.Millisecond
	if cfg.CircuitBreakerThreshold > 0 {
		s.circuitBreakerThreshold = cfg.CircuitBreakerThreshold
	}
}

func (s *SafetyGuard) Kill()             { s.killed.Store(true) }
func (s *SafetyGuard) Resume()           { s.killed.Store(false); s.consecutiveFailures.Store(0) }
func (s *SafetyGuard) IsKilled() bool    { return s.killed.Load() }
func (s *SafetyGuard) SetMode(m RunMode) { s.mode.Store(int32(m)) }
func (s *SafetyGuard) GetMode() RunMode  { return RunMode(s.mode.Load()) }

// AllowSend giữ tương thích ngược cho caller đơn giản.
func (s *SafetyGuard) AllowSend() (bool, string) {
	allowed, reason, _ := s.ReserveSend()
	return allowed, reason
}

// ReserveSend kiểm tra điều kiện an toàn và giữ chỗ trước khi gửi.
// Nếu gửi thất bại, caller phải gọi RollbackReservation(slotID) để không mất quota.
func (s *SafetyGuard) ReserveSend() (allowed bool, reason string, slotID uint64) {
	if s.killed.Load() {
		return false, "KILL_SWITCH_ACTIVE", 0
	}
	if s.GetMode() == ModeDryRun {
		return false, "DRY_RUN_MODE", 0
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	now := time.Now()
	if s.minSendInterval > 0 && !s.lastSendAt.IsZero() && now.Sub(s.lastSendAt) < s.minSendInterval {
		return false, "COOLDOWN_ACTIVE", 0
	}

	cutoff := now.Add(-1 * time.Hour)
	validIdx := 0
	for _, slot := range s.sentSlots {
		if slot.ts.After(cutoff) {
			s.sentSlots[validIdx] = slot
			validIdx++
		}
	}
	s.sentSlots = s.sentSlots[:validIdx]

	if s.maxOrdersPerHour > 0 && len(s.sentSlots) >= s.maxOrdersPerHour {
		return false, "HOURLY_LIMIT_REACHED", 0
	}

	id := s.nextSlotID.Add(1)
	s.sentSlots = append(s.sentSlots, sendSlot{id: id, ts: now})
	s.lastSendAt = now
	return true, "OK", id
}

// RollbackReservation hoàn trả slot nếu gọi API gửi tin bị lỗi mạng/timeout.
func (s *SafetyGuard) RollbackReservation(slotID uint64) {
	if slotID == 0 {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	for i, slot := range s.sentSlots {
		if slot.id == slotID {
			s.sentSlots = append(s.sentSlots[:i], s.sentSlots[i+1:]...)
			break
		}
	}
}

// RecordSuccess reset bộ đếm lỗi liên tiếp sau khi gửi thành công.
func (s *SafetyGuard) RecordSuccess() {
	s.consecutiveFailures.Store(0)
}

// RecordFailure ghi nhận lỗi gửi và tự ngắt về DryRun nếu vượt ngưỡng Circuit Breaker.
func (s *SafetyGuard) RecordFailure() (tripped bool, failures int) {
	n := int(s.consecutiveFailures.Add(1))
	s.mu.Lock()
	threshold := s.circuitBreakerThreshold
	s.mu.Unlock()

	if threshold > 0 && n >= threshold {
		s.SetMode(ModeDryRun)
		return true, n
	}
	return false, n
}

func (s *SafetyGuard) Stats() (hourlyCount int, consecutiveFailures int) {
	s.mu.Lock()
	now := time.Now()
	cutoff := now.Add(-1 * time.Hour)
	validIdx := 0
	for _, slot := range s.sentSlots {
		if slot.ts.After(cutoff) {
			s.sentSlots[validIdx] = slot
			validIdx++
		}
	}
	s.sentSlots = s.sentSlots[:validIdx]
	hourlyCount = len(s.sentSlots)
	s.mu.Unlock()

	return hourlyCount, int(s.consecutiveFailures.Load())
}
