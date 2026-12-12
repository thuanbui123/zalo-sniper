package main

import (
	"context"
	"fmt"
	"log"
	"math/rand"
	"time"
)

// MockAdapter giả lập raw JSON frame 1_521_0 và RawTLSPool burst quote để test ngay.
type MockAdapter struct {
	targetThreadID string
	uidNames       map[string]string
}

func NewMockAdapter(targetThreadID string) *MockAdapter {
	return &MockAdapter{
		targetThreadID: targetThreadID,
		uidNames: map[string]string{
			"customer-001": "Lợi",
		},
	}
}

func (m *MockAdapter) InitWorker(ctx context.Context, acc AccountConfig, targetThreadID string, poolSize int, connMaxAge time.Duration) error {
	log.Printf("[MockAdapter] Session %s đã sẵn sàng (giả lập, pool=%d, maxAge=%v)", acc.ID, poolSize, connMaxAge)
	return nil
}

func (m *MockAdapter) ListenRaw(ctx context.Context, acc AccountConfig, onRawEvent func(RawGroupEvent)) error {
	log.Printf("[MockAdapter] Listener %s đã kết nối (giả lập)", acc.ID)
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()

	seq := 0
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
			seq++
			nowMS := time.Now().UnixMilli()

			var rawJSON []byte
			switch seq % 3 {
			case 1:
				// Đơn thật hợp lệ: "Mỹ đình đi Hạ Long 9h 1 ghế 1tr2"
				rawJSON = []byte(fmt.Sprintf(
					`{"msgId":"mock-msg-%d","cliMsgId":"%d","msgType":"webchat","uidFrom":"customer-001","idTo":"%s","dName":"Lợi","ts":"%d","ttl":0,"content":"Mỹ đình đi Hạ Long 9h 1 ghế 1tr2 #%d"}`,
					seq, nowMS, m.targetThreadID, nowMS, seq,
				))
			case 2:
				// Tin Reply/Quote phải bị chặn ngay ở bytes.Contains("quote":)
				rawJSON = []byte(fmt.Sprintf(
					`{"msgId":"mock-msg-%d","cliMsgId":"%d","msgType":"webchat","uidFrom":"driver-002","idTo":"%s","dName":"Nam","ts":"%d","ttl":0,"content":"Mỹ đình đi Hạ Long 9h 1 ghế 1tr2","quote":{"ownerId":123,"globalMsgId":999}}`,
					seq, nowMS, m.targetThreadID, nowMS,
				))
			case 0:
				// Tin đối thủ nhận đơn ("Ok ...") phải bị chặn
				rawJSON = []byte(fmt.Sprintf(
					`{"msgId":"mock-msg-%d","cliMsgId":"%d","msgType":"webchat","uidFrom":"driver-003","idTo":"%s","dName":"Hùng","ts":"%d","ttl":0,"content":"Ok Mỹ đình đi Hạ Long 9h 1 ghế 1tr2"}`,
					seq, nowMS, m.targetThreadID, nowMS,
				))
			}

			t0 := time.Now()
			onRawEvent(RawGroupEvent{
				ScoutID:    acc.ID,
				RawJSON:    rawJSON,
				DecodeUS:   12 + int64(rand.Intn(8)),
				DetectedAt: t0,
			})
		}
	}
}

func (m *MockAdapter) SendQuoteBurst(order MatchedOrder, replySuffix string, burstCount int) (SendResult, error) {
	if burstCount <= 0 {
		burstCount = DefaultBurstCount
	}
	return SendResult{
		SentMsgID: fmt.Sprintf("mock-quote-%d", time.Now().UnixNano()),
		ServerTS:  time.Now().UnixMilli(),
		BuildUS:   14,
		Write1US:  16,
		BurstUS:   18,
		BurstSent: burstCount,
	}, nil
}

func (m *MockAdapter) LookupUserName(uid string) string {
	return m.uidNames[uid]
}
