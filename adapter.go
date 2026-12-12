package main

import (
	"context"
	"time"
)

// RawGroupEvent mang slice JSON thô đã giải mã từ frame 1_521_0 (chỉ hợp lệ trong callback).
type RawGroupEvent struct {
	ScoutID    string
	RawJSON    []byte
	DecodeUS   int64
	DetectedAt time.Time
}

// MatchedOrder là dữ liệu đơn hàng được trích xuất chỉ khi bộ lọc đã khớp (byte-scan, không json.Unmarshal).
type MatchedOrder struct {
	ScoutID    string
	ThreadID   string
	MsgID      string
	CliMsgID   string
	MsgType    string
	UIDFrom    string
	DName      string
	TSRaw      string
	ServerTS   int64
	TTL        int
	Content    string
	DecodeUS   int64
	FilterUS   int64
	DedupUS    int64
	DetectedAt time.Time
}

// WatchedReplyInfo chứa thông tin timestamp của tin nhắn/trả lời từ các nick cần theo dõi.
type WatchedReplyInfo struct {
	SenderName string
	MsgID      string
	TSRaw      string
	ServerTS   int64
	QuoteTSRaw string
	QuoteTS    int64
	QuoteMsgID string
	HasQuote   bool
	Content    string
}

type SendResult struct {
	SentMsgID string
	ServerTS  int64
	BuildUS   int64
	Write1US  int64
	BurstUS   int64
	BurstSent int
}

type ZaloAdapter interface {
	// InitWorker đăng nhập 1 lần lúc khởi động bằng zcago, nạp cache uid->name và khởi tạo RawTLSPool.
	InitWorker(ctx context.Context, acc AccountConfig, targetThreadID string, poolSize int, connMaxAge time.Duration) error

	// ListenRaw mở raw WebSocket cho 1 tài khoản (Worker hoặc Scout) và gọi onRawEvent không qua json.Unmarshal.
	ListenRaw(ctx context.Context, acc AccountConfig, onRawEvent func(RawGroupEvent)) error

	// SendQuoteBurst dựng gói /api/group/quote và bắn burst qua RawTLSPool.
	SendQuoteBurst(order MatchedOrder, replySuffix string, burstCount int) (SendResult, error)

	// LookupUserName tra nhanh tên hiển thị từ cache RAM nạp sẵn lúc khởi động.
	LookupUserName(uid string) string
}
