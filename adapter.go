package main

import "context"

// DecodedMessage là tin nhắn đã được giải mã từ WebSocket
type DecodedMessage struct {
	ScoutID   string
	ThreadID  string
	MsgID     string
	SenderUID string
	ServerTS  int64 // Timestamp (ms) từ server Zalo
	Content   string
	HasQuote  bool
}

type SendResult struct {
	SentMsgID string
	ServerTS  int64
}

type ZaloAdapter interface {
	// InitWorker đăng nhập sẵn tài khoản Worker lúc khởi động để giữ nóng phiên
	InitWorker(ctx context.Context, acc AccountConfig) error

	// Listen mở WebSocket cho 1 nick Scout, giải mã và gọi onMessage
	Listen(ctx context.Context, acc AccountConfig, onMessage func(DecodedMessage)) error

	// SendMessage gửi tin nhắn thẳng vào nhóm bằng phiên Worker đã đăng nhập sẵn
	SendMessage(ctx context.Context, threadID string, text string) (SendResult, error)
}
