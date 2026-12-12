package main

import (
	"context"
	"fmt"
	"log"
	"math/rand"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"github.com/amrakk/zcago"
	"github.com/amrakk/zcago/model"
	"github.com/amrakk/zcago/session"
)

// ZcaGoAdapter chỉ dùng zcago lúc khởi động để lấy session (Cookies, IMEI, zpw_enk),
// nạp cache map[uid]name lên RAM, sau đó toàn bộ luồng nóng dùng RawWSListener + RawQuoteSender.
type ZcaGoAdapter struct {
	mu             sync.RWMutex
	workerAcc      AccountConfig
	workerSC       session.Context
	targetThreadID string
	poolSize       int
	connMaxAge     time.Duration
	workerListened atomic.Bool

	sender       atomic.Pointer[RawQuoteSender]
	uidNameCache atomic.Pointer[map[string]string]
}

func NewZcaGoAdapter() *ZcaGoAdapter {
	empty := make(map[string]string)
	z := &ZcaGoAdapter{}
	z.uidNameCache.Store(&empty)
	return z
}

func buildCredentials(acc AccountConfig) zcago.Credentials {
	httpCookies := make([]*http.Cookie, 0, len(acc.Cookies))
	for _, c := range acc.Cookies {
		httpCookies = append(httpCookies, c.ToHTTPCookie())
	}
	cookieUnion := zcago.NewHTTPCookie(httpCookies)
	return zcago.NewCredentials(acc.IMEI, cookieUnion, acc.UserAgent, nil)
}

func (z *ZcaGoAdapter) InitWorker(ctx context.Context, acc AccountConfig, targetThreadID string, poolSize int, connMaxAge time.Duration) error {
	if poolSize <= 0 {
		poolSize = DefaultRawTLSPoolSize
	}
	if connMaxAge <= 0 {
		connMaxAge = DefaultPoolConnMaxAge
	}

	zalo := zcago.NewZalo()
	a, err := zalo.Login(ctx, buildCredentials(acc))
	if err != nil {
		return fmt.Errorf("đăng nhập tài khoản %s thất bại: %w", acc.ID, err)
	}

	sc, err := a.GetContext()
	if err != nil {
		return fmt.Errorf("lấy session context thất bại: %w", err)
	}

	z.preloadUIDNames(ctx, a, targetThreadID)

	sender, err := NewRawQuoteSender(ctx, sc, poolSize, connMaxAge)
	if err != nil {
		return fmt.Errorf("khởi tạo RawTLSPool thất bại: %w", err)
	}

	z.mu.Lock()
	z.workerAcc = acc
	z.workerSC = sc
	z.targetThreadID = targetThreadID
	z.poolSize = poolSize
	z.connMaxAge = connMaxAge
	z.mu.Unlock()
	if oldSender := z.sender.Swap(sender); oldSender != nil {
		oldSender.Close()
	}

	log.Printf("[ZcaGo] Phiên %s đã sẵn sàng | RawTLSPool=%d kết nối | ConnMaxAge=%v | Cache=%d tên",
		acc.ID, poolSize, connMaxAge, len(*z.uidNameCache.Load()))
	return nil
}

func (z *ZcaGoAdapter) preloadUIDNames(ctx context.Context, a zcago.API, targetThreadID string) {
	names := make(map[string]string, 2048)

	loadCtx, cancel := context.WithTimeout(ctx, 8*time.Second)
	defer cancel()

	if friends, err := a.GetAllFriends(loadCtx, model.OffsetPaginationOptions{Count: 20000, Page: 1}); err == nil && friends != nil {
		for _, u := range *friends {
			name := u.DisplayName
			if name == "" {
				name = u.ZaloName
			}
			if u.UserId != "" && name != "" {
				names[u.UserId] = name
			}
		}
	}

	if targetThreadID != "" {
		if gi, err := a.GetGroupInfo(loadCtx, targetThreadID); err == nil && gi != nil {
			if info, ok := gi.GridInfoMap[targetThreadID]; ok {
				for _, m := range info.CurrentMembers {
					name := m.DName
					if name == "" {
						name = m.ZaloName
					}
					if m.ID != "" && name != "" {
						names[m.ID] = name
					}
				}
			}
		}
	}

	if sc, err := a.GetContext(); err == nil {
		ownUID := sc.UID()
		if ownName := names[ownUID]; ownName != "" {
			names["0"] = ownName
		} else if accInfo, err := a.GetAccountInfo(loadCtx); err == nil && accInfo != nil {
			ownName := accInfo.Profile.DisplayName
			if ownName == "" {
				ownName = accInfo.Profile.ZaloName
			}
			if ownName != "" {
				if ownUID != "" {
					names[ownUID] = ownName
				}
				names["0"] = ownName
			}
		}
	}

	z.uidNameCache.Store(&names)
}

func (z *ZcaGoAdapter) ListenRaw(ctx context.Context, acc AccountConfig, onRawEvent func(RawGroupEvent)) error {
	z.mu.RLock()
	workerAcc := z.workerAcc
	workerSC := z.workerSC
	targetThreadID := z.targetThreadID
	poolSize := z.poolSize
	connMaxAge := z.connMaxAge
	z.mu.RUnlock()

	var sc session.Context
	isWorkerAccount := acc.ID == workerAcc.ID || (acc.UID != "" && acc.UID == workerAcc.UID)

	if isWorkerAccount && workerSC != nil && !z.workerListened.Swap(true) {
		// Lần kết nối đầu tiên ở chế độ 1 tài khoản: dùng lại session vừa login
		sc = workerSC
	} else if isWorkerAccount {
		// Reconnect của chế độ 1 tài khoản: login lại để làm mới cả WS lẫn RawTLSPool
		if err := z.InitWorker(ctx, acc, targetThreadID, poolSize, connMaxAge); err != nil {
			return err
		}
		z.mu.RLock()
		sc = z.workerSC
		z.mu.RUnlock()
	} else {
		// Chế độ A/B nhiều Scout: mỗi Scout login 1 lần để lấy WS URL & Cookie
		zalo := zcago.NewZalo()
		a, err := zalo.Login(ctx, buildCredentials(acc))
		if err != nil {
			return fmt.Errorf("đăng nhập Scout %s thất bại: %w", acc.ID, err)
		}
		var ctxErr error
		sc, ctxErr = a.GetContext()
		if ctxErr != nil {
			return fmt.Errorf("lấy session context Scout %s thất bại: %w", acc.ID, ctxErr)
		}
	}

	wsListener, err := NewRawWSListener(acc.ID, sc)
	if err != nil {
		return err
	}
	log.Printf("[RawWS] %s đang kết nối WebSocket (zero-unmarshal mode)...", acc.ID)
	return wsListener.Run(ctx, onRawEvent)
}

func (z *ZcaGoAdapter) SendQuoteBurst(order MatchedOrder, replySuffix string, burstCount int) (SendResult, error) {
	sender := z.sender.Load()
	if sender == nil {
		return SendResult{}, fmt.Errorf("RawQuoteSender chưa sẵn sàng")
	}
	return sender.SendQuoteBurst(order, replySuffix, burstCount)
}

func (z *ZcaGoAdapter) LookupUserName(uid string) string {
	m := z.uidNameCache.Load()
	if m == nil {
		return ""
	}
	return (*m)[uid]
}

func (z *ZcaGoAdapter) NameCacheMap() map[string]string {
	m := z.uidNameCache.Load()
	if m == nil {
		return nil
	}
	return *m
}

func sleepWithJitter(ctx context.Context, d time.Duration) bool {
	if d <= 0 {
		return true
	}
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
