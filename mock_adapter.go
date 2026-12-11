package main

import (
	"context"
	"fmt"
	"log"
	"math/rand"
	"time"
)

// MockAdapter giả lập WebSocket fan-out và API gửi tin của Zalo để test ngay
type MockAdapter struct {
	targetThreadID string
}

func NewMockAdapter(targetThreadID string) *MockAdapter {
	return &MockAdapter{targetThreadID: targetThreadID}
}

func (m *MockAdapter) InitWorker(ctx context.Context, acc AccountConfig) error {
	log.Printf("[MockAdapter] Worker %s đã sẵn sàng (giả lập)", acc.ID)
	return nil
}

func (m *MockAdapter) Listen(ctx context.Context, acc AccountConfig, onMessage func(DecodedMessage)) error {
	log.Printf("[MockAdapter] Scout %s đã kết nối (giả lập)", acc.ID)
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()

	seq := 0
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
			seq++
			// Giả lập độ lệch fan-out giữa các Scout (0-35ms)
			time.Sleep(time.Duration(rand.Intn(35)) * time.Millisecond)

			nowMS := time.Now().UnixMilli()
			msgID := fmt.Sprintf("mock-msg-%d", seq)

			if seq%2 == 1 {
				onMessage(DecodedMessage{
					ScoutID:   acc.ID,
					ThreadID:  m.targetThreadID,
					MsgID:     msgID,
					SenderUID: "customer-001",
					ServerTS:  nowMS,
					Content:   fmt.Sprintf("Cần xe 4c đón Cầu Giấy -> Nội Bài đơn #%d giá 250k", seq),
					HasQuote:  false,
				})
			} else {
				onMessage(DecodedMessage{
					ScoutID:   acc.ID,
					ThreadID:  m.targetThreadID,
					MsgID:     msgID,
					SenderUID: "competitor-002",
					ServerTS:  nowMS,
					Content:   fmt.Sprintf("Ok Cần xe 4c đón Cầu Giấy -> Nội Bài đơn #%d giá 250k", seq-1),
					HasQuote:  false,
				})
			}
		}
	}
}

func (m *MockAdapter) SendMessage(ctx context.Context, threadID string, text string) (SendResult, error) {
	// Giả lập độ trễ mạng 12-25ms
	time.Sleep(time.Duration(12+rand.Intn(13)) * time.Millisecond)
	return SendResult{
		SentMsgID: fmt.Sprintf("sent-%d", time.Now().UnixNano()),
		ServerTS:  time.Now().UnixMilli(),
	}, nil
}
