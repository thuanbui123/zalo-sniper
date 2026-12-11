package main

import (
	"context"
	"fmt"
	"log"
	"sync"
	"sync/atomic"
	"time"
)

type OrderTrigger struct {
	Msg            DecodedMessage
	DetectedAt     time.Time
	FilterDuration time.Duration
}

type SniperEngine struct {
	cfgMu     sync.RWMutex
	cfg       AppConfig
	adapter   ZaloAdapter
	filter    *OrderFilter
	safety    *SafetyGuard
	notifier  *AsyncNotifier
	triggerCh chan OrderTrigger
	seenMsgs  sync.Map // key: MsgID -> value: time.Time (expiresAt)
	scoutWins sync.Map // key: ScoutID -> value: *atomic.Int64
	workerWG  sync.WaitGroup
}

func NewSniperEngine(cfg AppConfig, adapter ZaloAdapter, filter *OrderFilter, safety *SafetyGuard, notifier *AsyncNotifier) *SniperEngine {
	return &SniperEngine{
		cfg:       cfg,
		adapter:   adapter,
		filter:    filter,
		safety:    safety,
		notifier:  notifier,
		triggerCh: make(chan OrderTrigger, DefaultChannelBuffer),
	}
}

// ReloadConfig cập nhật nóng các tham số thực thi của engine (ReplyPrefix, TargetThreadID).
func (e *SniperEngine) ReloadConfig(cfg AppConfig) {
	e.cfgMu.Lock()
	e.cfg.ReplyPrefix = cfg.ReplyPrefix
	e.cfg.TargetThreadID = cfg.TargetThreadID
	e.cfgMu.Unlock()
}

func (e *SniperEngine) getSendTarget() (threadID string, replyPrefix string) {
	e.cfgMu.RLock()
	threadID = e.cfg.TargetThreadID
	replyPrefix = e.cfg.ReplyPrefix
	e.cfgMu.RUnlock()
	return threadID, replyPrefix
}

func (e *SniperEngine) Start(ctx context.Context) error {
	e.cfgMu.RLock()
	workerAcc := e.cfg.Worker
	scouts := append([]AccountConfig(nil), e.cfg.Scouts...)
	concurrency := e.cfg.WorkerConcurrency
	e.cfgMu.RUnlock()

	if concurrency <= 0 {
		concurrency = DefaultWorkerConcurrency
	}

	// Đăng nhập sẵn Worker trước khi mở Scout
	if err := e.adapter.InitWorker(ctx, workerAcc); err != nil {
		return err
	}

	for i := 0; i < concurrency; i++ {
		e.workerWG.Add(1)
		go e.runWorker(ctx)
	}

	go e.janitorLoop(ctx)

	for _, scoutAcc := range scouts {
		acc := scoutAcc
		go e.runScoutWithBackoff(ctx, acc)
	}
	return nil
}

// WaitShutdown đợi các worker hoàn tất tác vụ đang gửi dở trong thời gian tối đa timeout.
func (e *SniperEngine) WaitShutdown(timeout time.Duration) {
	done := make(chan struct{})
	go func() {
		e.workerWG.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(timeout):
		log.Println("[Engine] Hết thời gian chờ Worker dừng gọn")
	}
}

func (e *SniperEngine) janitorLoop(ctx context.Context) {
	ticker := time.NewTicker(DefaultJanitorInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case now := <-ticker.C:
			e.seenMsgs.Range(func(key, value any) bool {
				expiresAt := value.(time.Time)
				if !now.Before(expiresAt) {
					e.seenMsgs.CompareAndDelete(key, value)
				}
				return true
			})
			e.filter.Cleanup(now)
		}
	}
}

func (e *SniperEngine) runScoutWithBackoff(ctx context.Context, acc AccountConfig) {
	backoff := InitialBackoff

	for {
		select {
		case <-ctx.Done():
			return
		default:
			start := time.Now()
			err := e.adapter.Listen(ctx, acc, e.handleDecodedMessage)
			if ctx.Err() != nil {
				return
			}

			if time.Since(start) > time.Minute {
				backoff = InitialBackoff
			}

			msg := fmt.Sprintf("[Scout %s] Mất kết nối (%v). Kết nối lại sau ~%v...", acc.ID, err, backoff)
			log.Println(msg)
			e.notifier.SendTelegram("⚠️ " + msg)

			if !sleepWithJitter(ctx, backoff) {
				return
			}

			backoff = nextBackoff(backoff)
		}
	}
}

func (e *SniperEngine) handleDecodedMessage(msg DecodedMessage) {
	detectedAt := time.Now()

	// VÒNG 1 (O(1)): Loại nhanh trước khi chạm vào sync.Map dedup
	if e.filter.QuickReject(msg) {
		return
	}

	// Dedup MsgID NGAY LẬP TỨC để Scout đến sau bị loại trong vài nanosecond
	if !e.claimMsgID(msg.MsgID, detectedAt) {
		return
	}

	filterStart := time.Now()
	matched := e.filter.Match(msg)
	filterDur := time.Since(filterStart)
	if !matched {
		return
	}

	select {
	case e.triggerCh <- OrderTrigger{
		Msg:            msg,
		DetectedAt:     detectedAt,
		FilterDuration: filterDur,
	}:
	default:
		log.Printf("[WARN] Channel đầy, bỏ qua MsgID=%s", msg.MsgID)
	}
}

func (e *SniperEngine) claimMsgID(msgID string, now time.Time) bool {
	if msgID == "" {
		return true
	}
	expiresAt := now.Add(DefaultCacheTTL)
	val, loaded := e.seenMsgs.LoadOrStore(msgID, expiresAt)
	if !loaded {
		return true
	}
	prevExp := val.(time.Time)
	if !now.Before(prevExp) {
		return e.seenMsgs.CompareAndSwap(msgID, val, expiresAt)
	}
	return false
}

func (e *SniperEngine) runWorker(ctx context.Context) {
	defer e.workerWG.Done()
	for {
		select {
		case <-ctx.Done():
			return
		case trigger := <-e.triggerCh:
			e.processTrigger(ctx, trigger)
		}
	}
}

func (e *SniperEngine) processTrigger(ctx context.Context, trigger OrderTrigger) {
	targetThreadID, replyPrefix := e.getSendTarget()
	replyText := replyPrefix + trigger.Msg.Content

	allowed, reason, slotID := e.safety.ReserveSend()
	if !allowed {
		log.Printf("[%s] Scout=%s | MsgID=%s | FilterUS=%d | WouldSend=%q",
			reason, trigger.Msg.ScoutID, trigger.Msg.MsgID, trigger.FilterDuration.Microseconds(), replyText)
		return
	}

	sendCtx, cancel := context.WithTimeout(ctx, DefaultRequestTimeout)
	defer cancel()

	// Bắn 1 lần duy nhất, không retry để tránh nhận đúp đơn
	sendStart := time.Now()
	res, err := e.adapter.SendMessage(sendCtx, targetThreadID, replyText)
	sendRTT := time.Since(sendStart)
	localLatency := time.Since(trigger.DetectedAt)

	if err != nil {
		e.safety.RollbackReservation(slotID)
		tripped, failures := e.safety.RecordFailure()

		errMsg := fmt.Sprintf("[Worker] Lỗi gửi MsgID=%s (failures=%d): %v", trigger.Msg.MsgID, failures, err)
		log.Println(errMsg)
		e.notifier.SendTelegram("❌ " + errMsg)

		if tripped {
			cbMsg := fmt.Sprintf("🚨 CIRCUIT BREAKER: Gửi lỗi %d lần liên tiếp, đã tự chuyển về DRY_RUN!", failures)
			log.Println(cbMsg)
			e.notifier.SendTelegram(cbMsg)
		}
		return
	}

	e.safety.RecordSuccess()
	e.recordScoutWin(trigger.Msg.ScoutID)

	deltaMS := res.ServerTS - trigger.Msg.ServerTS
	summary := fmt.Sprintf("[SENT] Scout=%s | MsgID=%s | Filter=%dµs | SendRTT=%v | Local=%v | Delta=%dms | Text=%q",
		trigger.Msg.ScoutID, res.SentMsgID, trigger.FilterDuration.Microseconds(), sendRTT, localLatency, deltaMS, replyText)

	log.Println(summary)
	e.notifier.SendTelegram("✅ " + summary)
	e.notifier.PushWebhook(map[string]any{
		"event":         "order_sent",
		"scout_id":      trigger.Msg.ScoutID,
		"order_msg_id":  trigger.Msg.MsgID,
		"sent_msg_id":   res.SentMsgID,
		"filter_us":     trigger.FilterDuration.Microseconds(),
		"send_rtt_ms":   sendRTT.Milliseconds(),
		"local_ms":      localLatency.Milliseconds(),
		"server_delta":  deltaMS,
		"reply_text":    replyText,
		"timestamp":     time.Now().UnixMilli(),
	})
}

func (e *SniperEngine) recordScoutWin(scoutID string) {
	if scoutID == "" {
		return
	}
	val, ok := e.scoutWins.Load(scoutID)
	if !ok {
		val, _ = e.scoutWins.LoadOrStore(scoutID, &atomic.Int64{})
	}
	val.(*atomic.Int64).Add(1)
}

func (e *SniperEngine) ScoutStats() map[string]int64 {
	stats := make(map[string]int64)
	e.scoutWins.Range(func(key, value any) bool {
		stats[key.(string)] = value.(*atomic.Int64).Load()
		return true
	})
	return stats
}
