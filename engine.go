package main

import (
	"context"
	"fmt"
	"log"
	"sync"
	"sync/atomic"
	"time"
)

type telemetryKind uint8

const (
	teleBlocked telemetryKind = iota + 1
	teleSent
	teleError
	teleReplyTS
)

type telemetryEvent struct {
	kind     telemetryKind
	reason   string
	order    MatchedOrder
	reply    WatchedReplyInfo
	res      SendResult
	err      error
	tripped  bool
	failures int
	totalUS  int64
	replyTag string
}

type SniperEngine struct {
	cfgMu        sync.RWMutex
	cfg          AppConfig
	adapter      ZaloAdapter
	filter       *OrderFilter
	safety       *SafetyGuard
	notifier     *AsyncNotifier
	msgDedup     *LockFreeMsgDedup
	watchDedup   *LockFreeMsgDedup
	telemetryCh  chan telemetryEvent
	scoutWins    sync.Map // key: ScoutID -> value: *atomic.Int64
	asyncWG      sync.WaitGroup
	uidNameCache map[string]string
}

func NewSniperEngine(cfg AppConfig, adapter ZaloAdapter, filter *OrderFilter, safety *SafetyGuard, notifier *AsyncNotifier) *SniperEngine {
	return &SniperEngine{
		cfg:         cfg,
		adapter:     adapter,
		filter:      filter,
		safety:      safety,
		notifier:    notifier,
		msgDedup:    NewLockFreeMsgDedup(DefaultCacheTTL),
		watchDedup:  NewLockFreeMsgDedup(DefaultCacheTTL),
		telemetryCh: make(chan telemetryEvent, DefaultTelemetryBuffer),
	}
}

// ReloadConfig cập nhật nóng tham số phản hồi & burst.
func (e *SniperEngine) ReloadConfig(cfg AppConfig) {
	e.cfgMu.Lock()
	e.cfg.TargetThreadID = cfg.TargetThreadID
	e.cfg.ReplySuffix = cfg.ReplySuffix
	e.cfg.BurstCount = cfg.BurstCount
	e.cfgMu.Unlock()
}

func (e *SniperEngine) getSendParams() (replySuffix string, burstCount int) {
	e.cfgMu.RLock()
	replySuffix = e.cfg.ReplySuffix
	burstCount = e.cfg.BurstCount
	e.cfgMu.RUnlock()
	if replySuffix == "" {
		replySuffix = "OK"
	}
	if burstCount <= 0 {
		burstCount = DefaultBurstCount
	}
	return replySuffix, burstCount
}

func (e *SniperEngine) Start(ctx context.Context) error {
	e.cfgMu.RLock()
	workerAcc := e.cfg.Worker
	targetThreadID := e.cfg.TargetThreadID
	poolSize := e.cfg.RawTLSPoolSize
	connMaxAge := time.Duration(e.cfg.PoolConnMaxAgeSec) * time.Second
	scouts := append([]AccountConfig(nil), e.cfg.Scouts...)
	e.cfgMu.RUnlock()

	if err := e.adapter.InitWorker(ctx, workerAcc, targetThreadID, poolSize, connMaxAge); err != nil {
		return err
	}

	if z, ok := e.adapter.(*ZcaGoAdapter); ok {
		e.uidNameCache = z.NameCacheMap()
	} else if m, ok := e.adapter.(*MockAdapter); ok {
		e.uidNameCache = m.uidNames
	}

	// Goroutine riêng chuyên lo log, Telegram và Webhook (tuyệt đối tách khỏi luồng nóng)
	e.asyncWG.Add(1)
	go e.asyncTelemetryLoop(ctx)

	// Mặc định 1 tài khoản: dùng chính Worker vừa nghe WS vừa bắn burst.
	// Nếu có khai báo Scouts, chạy thêm các Scout để A/B test.
	if len(scouts) == 0 {
		go e.runListenerWithBackoff(ctx, workerAcc)
	} else {
		for _, scoutAcc := range scouts {
			acc := scoutAcc
			go e.runListenerWithBackoff(ctx, acc)
		}
	}
	return nil
}

func (e *SniperEngine) WaitShutdown(timeout time.Duration) {
	done := make(chan struct{})
	go func() {
		e.asyncWG.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(timeout):
	}
}

func (e *SniperEngine) runListenerWithBackoff(ctx context.Context, acc AccountConfig) {
	backoff := InitialBackoff

	for {
		select {
		case <-ctx.Done():
			return
		default:
			start := time.Now()
			err := e.adapter.ListenRaw(ctx, acc, e.handleRawGroupEvent)
			if ctx.Err() != nil {
				return
			}

			if time.Since(start) > time.Minute {
				backoff = InitialBackoff
			}

			msg := fmt.Sprintf("[Listener %s] Mất kết nối (%v). Kết nối lại sau ~%v...", acc.ID, err, backoff)
			log.Println(msg)
			e.notifier.SendTelegram("⚠️ " + msg)

			if !sleepWithJitter(ctx, backoff) {
				return
			}
			backoff = nextBackoff(backoff)
		}
	}
}

// handleRawGroupEvent là LUỒNG NÓNG (Hot Path):
// Zero json.Unmarshal, Zero sync.Map, Zero Mutex, Zero log/fmt/I/O trước khi gọi conn.Write().
func (e *SniperEngine) handleRawGroupEvent(ev RawGroupEvent) {
	tFilter := time.Now()
	order, matched := e.filter.MatchRaw(ev.RawJSON, e.uidNameCache)
	if !matched {
		// Không khớp đơn đặt: kiểm tra xem có phải tin trả lời từ các nick đối thủ/cần theo dõi không
		if reply, ok := e.filter.MatchWatchedReply(ev.RawJSON, e.uidNameCache); ok {
			if e.watchDedup.Claim(reply.MsgID, time.Now().UnixNano()) {
				e.pushTelemetry(telemetryEvent{
					kind:  teleReplyTS,
					reply: reply,
				})
			}
		}
		return
	}
	filterUS := time.Since(tFilter).Microseconds()

	tDedup := time.Now()
	if !e.msgDedup.Claim(order.MsgID, tDedup.UnixNano()) {
		return
	}

	allowed, reason, slotID := e.safety.ReserveSend()
	dedupUS := time.Since(tDedup).Microseconds()

	order.ScoutID = ev.ScoutID
	order.DecodeUS = ev.DecodeUS
	order.FilterUS = filterUS
	order.DedupUS = dedupUS
	order.DetectedAt = ev.DetectedAt

	replySuffix, burstCount := e.getSendParams()
	tagPreview := replySuffix
	if order.DName != "" {
		tagPreview = "@" + order.DName + " " + replySuffix
	}

	if !allowed {
		e.pushTelemetry(telemetryEvent{
			kind:     teleBlocked,
			reason:   reason,
			order:    order,
			replyTag: tagPreview,
			totalUS:  time.Since(ev.DetectedAt).Microseconds(),
		})
		return
	}

	// Bắn ngay lập tức qua RawTLSPool (không hop goroutine, không chờ HTTP response)
	res, err := e.adapter.SendQuoteBurst(order, replySuffix, burstCount)
	totalUS := time.Since(ev.DetectedAt).Microseconds()

	if err != nil {
		e.safety.RollbackReservation(slotID)
		tripped, failures := e.safety.RecordFailure()
		e.pushTelemetry(telemetryEvent{
			kind:     teleError,
			order:    order,
			res:      res,
			err:      err,
			tripped:  tripped,
			failures: failures,
			totalUS:  totalUS,
			replyTag: tagPreview,
		})
		return
	}

	e.safety.RecordSuccess()
	e.recordScoutWin(order.ScoutID)
	e.pushTelemetry(telemetryEvent{
		kind:     teleSent,
		order:    order,
		res:      res,
		totalUS:  totalUS,
		replyTag: tagPreview,
	})
}

func (e *SniperEngine) pushTelemetry(ev telemetryEvent) {
	select {
	case e.telemetryCh <- ev:
	default:
	}
}

func (e *SniperEngine) asyncTelemetryLoop(ctx context.Context) {
	defer e.asyncWG.Done()
	for {
		select {
		case <-ctx.Done():
			for {
				select {
				case ev := <-e.telemetryCh:
					e.handleTelemetryEvent(ev)
				default:
					return
				}
			}
		case ev := <-e.telemetryCh:
			e.handleTelemetryEvent(ev)
		}
	}
}

func (e *SniperEngine) handleTelemetryEvent(ev telemetryEvent) {
	switch ev.kind {
	case teleBlocked:
		log.Printf("[ORIG_TS] MsgID=%s | From=%q | ts=%s | Content=%q",
			ev.order.MsgID, ev.order.DName, ev.order.TSRaw, ev.order.Content)
		log.Printf("[%s] Scout=%s | MsgID=%s | OrigTS=%s | Decode=%dµs | Filter=%dµs | Dedup=%dµs | Total=%dµs | WouldQuote=%q | Orig=%q",
			ev.reason, ev.order.ScoutID, ev.order.MsgID, ev.order.TSRaw,
			ev.order.DecodeUS, ev.order.FilterUS, ev.order.DedupUS, ev.totalUS,
			ev.replyTag, ev.order.Content)

	case teleError:
		log.Printf("[ORIG_TS] MsgID=%s | From=%q | ts=%s | Content=%q",
			ev.order.MsgID, ev.order.DName, ev.order.TSRaw, ev.order.Content)
		errMsg := fmt.Sprintf("[Worker] Lỗi QuoteBurst MsgID=%s | OrigTS=%s (failures=%d | Build=%dµs | Write1=%dµs): %v",
			ev.order.MsgID, ev.order.TSRaw, ev.failures, ev.res.BuildUS, ev.res.Write1US, ev.err)
		log.Println(errMsg)
		e.notifier.SendTelegram("❌ " + errMsg)
		if ev.tripped {
			cbMsg := fmt.Sprintf("🚨 CIRCUIT BREAKER: Lỗi %d lần liên tiếp, đã tự chuyển về DRY_RUN!", ev.failures)
			log.Println(cbMsg)
			e.notifier.SendTelegram(cbMsg)
		}

	case teleSent:
		var deltaMS int64
		if ev.order.ServerTS > 0 {
			deltaMS = ev.res.ServerTS - ev.order.ServerTS
		}
		log.Printf("[ORIG_TS] MsgID=%s | From=%q | ts=%s | Content=%q",
			ev.order.MsgID, ev.order.DName, ev.order.TSRaw, ev.order.Content)
		summary := fmt.Sprintf(
			"[SENT] Scout=%s | MsgID=%s | OrigTS=%s | CliID=%s | Reply=%q | Burst=%dx | Decode=%dµs | Filter=%dµs | Dedup=%dµs | Build=%dµs | Write1=%dµs | BurstWrite=%dµs | TotalInternal=%dµs | Delta=%dms",
			ev.order.ScoutID, ev.order.MsgID, ev.order.TSRaw, ev.res.SentMsgID, ev.replyTag, ev.res.BurstSent,
			ev.order.DecodeUS, ev.order.FilterUS, ev.order.DedupUS,
			ev.res.BuildUS, ev.res.Write1US, ev.res.BurstUS, ev.totalUS, deltaMS,
		)
		log.Println(summary)
		e.notifier.SendTelegram("✅ " + summary)
		e.notifier.PushWebhook(map[string]any{
			"event":          "order_quoted",
			"scout_id":       ev.order.ScoutID,
			"order_msg_id":   ev.order.MsgID,
			"orig_ts":        ev.order.TSRaw,
			"cli_msg_id":     ev.res.SentMsgID,
			"reply_text":     ev.replyTag,
			"burst_sent":     ev.res.BurstSent,
			"decode_us":      ev.order.DecodeUS,
			"filter_us":      ev.order.FilterUS,
			"dedup_us":       ev.order.DedupUS,
			"build_us":       ev.res.BuildUS,
			"write1_us":      ev.res.Write1US,
			"burst_us":       ev.res.BurstUS,
			"total_internal": ev.totalUS,
			"server_delta":   deltaMS,
			"timestamp":      time.Now().UnixMilli(),
		})

	case teleReplyTS:
		if ev.reply.HasQuote && ev.reply.QuoteTS > 0 {
			deltaMS := ev.reply.ServerTS - ev.reply.QuoteTS
			log.Printf("[REPLY_TS] Name=%q | ts=%s | OrigTS=%s | Delta=%dms | MsgID=%s | QuoteMsgID=%s | Content=%q",
				ev.reply.SenderName, ev.reply.TSRaw, ev.reply.QuoteTSRaw, deltaMS, ev.reply.MsgID, ev.reply.QuoteMsgID, ev.reply.Content)
		} else {
			log.Printf("[REPLY_TS] Name=%q | ts=%s | MsgID=%s | Content=%q",
				ev.reply.SenderName, ev.reply.TSRaw, ev.reply.MsgID, ev.reply.Content)
		}
	}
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
