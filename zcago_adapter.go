package main

import (
	"context"
	"fmt"
	"log"
	"math/rand"
	"net/http"
	"strconv"
	"sync"
	"time"

	"github.com/amrakk/zcago"
	"github.com/amrakk/zcago/api"
	"github.com/amrakk/zcago/model"
)

// ZcaGoAdapter kết nối trực tiếp tới Zalo Web thông qua github.com/amrakk/zcago.
type ZcaGoAdapter struct {
	workerMu     sync.RWMutex
	workerAcc    AccountConfig
	workerAPI    zcago.API
	reloginMu    sync.Mutex
	reloginCh    chan struct{}
	maintainOnce sync.Once
}

func NewZcaGoAdapter() *ZcaGoAdapter {
	return &ZcaGoAdapter{
		reloginCh: make(chan struct{}, 1),
	}
}

func buildCredentials(acc AccountConfig) zcago.Credentials {
	httpCookies := make([]*http.Cookie, 0, len(acc.Cookies))
	for _, c := range acc.Cookies {
		httpCookies = append(httpCookies, c.ToHTTPCookie())
	}
	cookieUnion := zcago.NewHTTPCookie(httpCookies)
	return zcago.NewCredentials(acc.IMEI, cookieUnion, acc.UserAgent, nil)
}

func (z *ZcaGoAdapter) loginWorker(ctx context.Context, acc AccountConfig) (zcago.API, error) {
	zalo := zcago.NewZalo()
	a, err := zalo.Login(ctx, buildCredentials(acc))
	if err != nil {
		return nil, fmt.Errorf("đăng nhập Worker %s thất bại: %w", acc.ID, err)
	}
	z.workerMu.Lock()
	z.workerAcc = acc
	z.workerAPI = a
	z.workerMu.Unlock()
	return a, nil
}

func (z *ZcaGoAdapter) getWorkerAPI() zcago.API {
	z.workerMu.RLock()
	defer z.workerMu.RUnlock()
	return z.workerAPI
}

func (z *ZcaGoAdapter) InitWorker(ctx context.Context, acc AccountConfig) error {
	if _, err := z.loginWorker(ctx, acc); err != nil {
		return err
	}
	log.Printf("[ZcaGo] Worker %s đăng nhập thành công", acc.ID)

	z.maintainOnce.Do(func() {
		go z.maintainWorkerLoop(ctx)
	})
	return nil
}

// maintainWorkerLoop giữ phiên WebSocket của Worker luôn ấm và tự động đăng nhập lại khi mất phiên.
func (z *ZcaGoAdapter) maintainWorkerLoop(ctx context.Context) {
	backoff := InitialBackoff

	for {
		if ctx.Err() != nil {
			return
		}

		a := z.getWorkerAPI()
		if a == nil {
			if err := z.reloginWorker(ctx); err != nil {
				log.Printf("[ZcaGo] Worker re-login thất bại: %v", err)
				if !sleepWithJitter(ctx, backoff) {
					return
				}
				backoff = nextBackoff(backoff)
				continue
			}
			backoff = InitialBackoff
			a = z.getWorkerAPI()
		}

		ln := a.Listener()
		start := time.Now()
		if err := ln.Start(ctx, false); err != nil {
			log.Printf("[ZcaGo] Worker keep-alive WebSocket lỗi: %v", err)
			if !sleepWithJitter(ctx, backoff) {
				return
			}
			backoff = nextBackoff(backoff)
			_ = z.reloginWorker(ctx)
			continue
		}

		log.Printf("[ZcaGo] Worker WebSocket keep-alive đã sẵn sàng")
		var drainErr error
	drainLoop:
		for {
			select {
			case <-ctx.Done():
				ln.Stop()
				return
			case <-z.reloginCh:
				drainErr = fmt.Errorf("nhận tín hiệu làm mới phiên Worker")
				break drainLoop
			case closeInfo, ok := <-ln.Closed():
				if !ok {
					drainErr = fmt.Errorf("kênh Closed Worker đã đóng")
				} else {
					drainErr = fmt.Errorf("WebSocket Worker đóng (%d: %s)", closeInfo.Code, closeInfo.Reason)
				}
				break drainLoop
			case _, ok := <-ln.Message():
				if !ok {
					drainErr = fmt.Errorf("kênh WebSocket Worker đã đóng")
					break drainLoop
				}
			}
		}
		ln.Stop()

		if drainErr != nil && ctx.Err() == nil {
			log.Printf("[ZcaGo] Worker mất kết nối (%v), đang khôi phục...", drainErr)
		}

		if time.Since(start) > time.Minute {
			backoff = InitialBackoff
		}
		if !sleepWithJitter(ctx, backoff) {
			return
		}
		backoff = nextBackoff(backoff)
		_ = z.reloginWorker(ctx)
	}
}

func (z *ZcaGoAdapter) reloginWorker(ctx context.Context) error {
	z.reloginMu.Lock()
	defer z.reloginMu.Unlock()

	z.workerMu.RLock()
	acc := z.workerAcc
	z.workerMu.RUnlock()

	loginCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()

	if _, err := z.loginWorker(loginCtx, acc); err != nil {
		return err
	}
	log.Printf("[ZcaGo] Worker %s đã làm mới phiên thành công", acc.ID)
	return nil
}

func (z *ZcaGoAdapter) triggerWorkerRelogin() {
	select {
	case z.reloginCh <- struct{}{}:
	default:
	}
}

func (z *ZcaGoAdapter) Listen(ctx context.Context, acc AccountConfig, onMessage func(DecodedMessage)) error {
	zalo := zcago.NewZalo()
	a, err := zalo.Login(ctx, buildCredentials(acc))
	if err != nil {
		return fmt.Errorf("đăng nhập Scout %s thất bại: %w", acc.ID, err)
	}

	ln := a.Listener()
	if err := ln.Start(ctx, true); err != nil {
		return fmt.Errorf("khởi động WebSocket Scout %s thất bại: %w", acc.ID, err)
	}
	defer ln.Stop()
	log.Printf("[ZcaGo] Scout %s đã kết nối WebSocket thành công", acc.ID)

	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case closeInfo, ok := <-ln.Closed():
			if !ok {
				return fmt.Errorf("kênh Closed của Scout %s đã đóng", acc.ID)
			}
			return fmt.Errorf("WebSocket Scout %s đã đóng (%d: %s)", acc.ID, closeInfo.Code, closeInfo.Reason)
		case m, ok := <-ln.Message():
			if !ok {
				return fmt.Errorf("kênh tin nhắn WebSocket của Scout %s đã đóng", acc.ID)
			}

			gm, isGroup := m.(model.GroupMessage)
			if !isGroup {
				continue
			}

			// Chỉ nhận tin nhắn văn bản thuần để tránh gửi nhầm nội dung struct/media
			if gm.Data.Content.String == nil || *gm.Data.Content.String == "" {
				continue
			}
			content := *gm.Data.Content.String

			serverTS, parseErr := strconv.ParseInt(gm.Data.TS, 10, 64)
			if parseErr != nil || serverTS <= 0 {
				serverTS = time.Now().UnixMilli()
			}

			onMessage(DecodedMessage{
				ScoutID:   acc.ID,
				ThreadID:  gm.ThreadID(),
				MsgID:     gm.Data.MsgID,
				SenderUID: gm.Data.UIDFrom,
				ServerTS:  serverTS,
				Content:   content,
				HasQuote:  gm.Data.Quote != nil,
			})
		}
	}
}

func (z *ZcaGoAdapter) SendMessage(ctx context.Context, threadID string, text string) (SendResult, error) {
	a := z.getWorkerAPI()
	if a == nil {
		return SendResult{}, fmt.Errorf("Worker chưa được đăng nhập")
	}

	msg := api.MessageContent{Msg: text}
	resp, err := a.SendMessage(ctx, threadID, model.ThreadTypeGroup, msg)
	if err != nil {
		if ctx.Err() == nil {
			z.triggerWorkerRelogin()
		}
		return SendResult{}, err
	}

	sentMsgID := ""
	if resp != nil && resp.Message != nil {
		sentMsgID = resp.Message.MsgID
	}

	return SendResult{
		SentMsgID: sentMsgID,
		ServerTS:  time.Now().UnixMilli(),
	}, nil
}

func sleepWithJitter(ctx context.Context, d time.Duration) bool {
	if d <= 0 {
		return true
	}
	// Jitter ±20% tránh nhiều nick reconnect trùng một thời điểm
	jitterRange := int64(d / 5)
	if jitterRange > 0 {
		d = d - time.Duration(jitterRange) + time.Duration(rand.Int63n(2*jitterRange))
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

func nextBackoff(current time.Duration) time.Duration {
	next := current * 2
	if next > MaxBackoff {
		return MaxBackoff
	}
	return next
}
