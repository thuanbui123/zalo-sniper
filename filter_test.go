package main

import (
	"testing"
	"time"
)

func testFilterConfig(allowRepost bool) AppConfig {
	return AppConfig{
		TargetThreadID:        "group-1",
		Worker:                AccountConfig{UID: "worker-uid"},
		MinOrderChars:         10,
		AllowRepostSameSender: allowRepost,
		VehicleKeywords:       []string{"4c", "7c", "16c"},
		TripKeywords:          []string{"đón", "nội bài", "nb", "->"},
		ExcludeKeywords:       []string{"xe trống", "tìm khách", "quay đầu", "đã nhận", "hủy", "done", "?"},
		BlockedSenderUIDs:     []string{"spammer-99"},
	}
}

func TestOrderFilter(t *testing.T) {
	f := NewOrderFilter(testFilterConfig(false))

	tests := []struct {
		name string
		msg  DecodedMessage
		want bool
	}{
		{
			name: "Đơn thật hợp lệ",
			msg: DecodedMessage{
				ThreadID:  "group-1",
				SenderUID: "customer-1",
				Content:   "Cần xe 4c đón Mỹ Đình -> Nội Bài 15h 250k",
			},
			want: true,
		},
		{
			name: "Tin nhận đơn của đối thủ có chữ Ok ở đầu",
			msg: DecodedMessage{
				ThreadID:  "group-1",
				SenderUID: "driver-2",
				Content:   "Ok Cần xe 4c đón Mỹ Đình -> Nội Bài 15h 250k",
			},
			want: false,
		},
		{
			name: "Biến thể nhận đơn của đối thủ (Oke, emoji, ok1, xin đơn)",
			msg: DecodedMessage{
				ThreadID:  "group-1",
				SenderUID: "driver-2b",
				Content:   "✅ Oke, Cần xe 4c đón Mỹ Đình -> Nội Bài 15h 250k",
			},
			want: false,
		},
		{
			name: "Đối thủ nhắn xin đơn ở đầu",
			msg: DecodedMessage{
				ThreadID:  "group-1",
				SenderUID: "driver-2c",
				Content:   "Em xin đơn 4c đón Mỹ Đình -> Nội Bài nhé",
			},
			want: false,
		},
		{
			name: "Tin Reply/Quote phải bị chặn",
			msg: DecodedMessage{
				ThreadID:  "group-1",
				SenderUID: "driver-3",
				Content:   "Cần xe 4c đón Mỹ Đình -> Nội Bài 15h 250k",
				HasQuote:  true,
			},
			want: false,
		},
		{
			name: "Đối thủ copy y nguyên nội dung đơn gốc",
			msg: DecodedMessage{
				ThreadID:  "group-1",
				SenderUID: "driver-4",
				Content:   "Cần xe 4c đón Mỹ Đình -> Nội Bài 15h 250k",
			},
			want: false,
		},
		{
			name: "Đối thủ copy đơn và thêm dấu chấm + emoji cuối câu",
			msg: DecodedMessage{
				ThreadID:  "group-1",
				SenderUID: "driver-4b",
				Content:   "Cần xe 4c đón Mỹ Đình -> Nội Bài 15h 250k. 👍",
			},
			want: false,
		},
		{
			name: "Chính chủ đăng lại đơn gốc trong TTL bị chặn khi allow_repost_same_sender=false",
			msg: DecodedMessage{
				ThreadID:  "group-1",
				SenderUID: "customer-1",
				Content:   "Cần xe 4c đón Mỹ Đình -> Nội Bài 15h 250k",
			},
			want: false,
		},
		{
			name: "Tin rao xe trống quay đầu phải bị loại",
			msg: DecodedMessage{
				ThreadID:  "group-1",
				SenderUID: "driver-empty",
				Content:   "Xe trống 4c ở Nội Bài quay đầu Hà Nội tìm khách",
			},
			want: false,
		},
		{
			name: "Tin hỏi giá có dấu hỏi phải bị loại",
			msg: DecodedMessage{
				ThreadID:  "group-1",
				SenderUID: "customer-ask",
				Content:   "4c đón Cầu Giấy -> Nội Bài giá bao nhiêu ạ?",
			},
			want: false,
		},
		{
			name: "Từ khóa ngắn nb không được khớp nhầm trong từ bánh",
			msg: DecodedMessage{
				ThreadID:  "group-1",
				SenderUID: "customer-false",
				Content:   "Ship 4c hộp bánh kẹo ở Cầu Giấy ạ",
			},
			want: false,
		},
		{
			name: "Từ khóa ngắn nb phải khớp đúng khi đi nb hoặc nb->",
			msg: DecodedMessage{
				ThreadID:  "group-1",
				SenderUID: "customer-nb",
				Content:   "Cần xe 7c nb->Mỹ Đình 18h 300k",
			},
			want: true,
		},
		{
			name: "UID nằm trong danh sách chặn",
			msg: DecodedMessage{
				ThreadID:  "group-1",
				SenderUID: "spammer-99",
				Content:   "Cần xe 4c đón Giải Phóng -> Nội Bài 250k",
			},
			want: false,
		},
		{
			name: "Tin quá ngắn",
			msg: DecodedMessage{
				ThreadID:  "group-1",
				SenderUID: "driver-5",
				Content:   "ok nhận",
			},
			want: false,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := f.Match(tc.msg); got != tc.want {
				t.Errorf("Match() = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestOrderFilterAllowRepostSameSender(t *testing.T) {
	f := NewOrderFilter(testFilterConfig(true))
	msg := DecodedMessage{
		ThreadID:  "group-1",
		SenderUID: "customer-1",
		Content:   "Cần xe 4c đón Mỹ Đình -> Nội Bài 15h 250k",
	}
	if !f.Match(msg) {
		t.Fatal("Lần 1 phải khớp")
	}
	if !f.Match(msg) {
		t.Fatal("Lần 2 cùng chủ đơn phải khớp khi allow_repost_same_sender=true")
	}
	msg.SenderUID = "competitor-2"
	if f.Match(msg) {
		t.Fatal("Đối thủ copy vẫn phải bị chặn")
	}
}

func TestSafetyGuardReservationAndCircuitBreaker(t *testing.T) {
	cfg := AppConfig{
		Mode:                    ModeLive,
		MaxOrdersPerHour:        2,
		MinSendIntervalMS:       0,
		CircuitBreakerThreshold: 2,
	}
	sg := NewSafetyGuardFromConfig(cfg)

	ok, _, slot1 := sg.ReserveSend()
	if !ok {
		t.Fatal("Lần 1 phải được phép gửi")
	}
	sg.RollbackReservation(slot1)

	hourly, _ := sg.Stats()
	if hourly != 0 {
		t.Fatalf("Rollback thất bại, hourly = %d, want 0", hourly)
	}

	if tripped, _ := sg.RecordFailure(); tripped {
		t.Fatal("Lỗi lần 1 chưa được trip circuit breaker")
	}
	if tripped, _ := sg.RecordFailure(); !tripped {
		t.Fatal("Lỗi lần 2 phải trip circuit breaker")
	}
	if sg.GetMode() != ModeDryRun {
		t.Fatalf("Mode sau khi trip = %v, want ModeDryRun", sg.GetMode())
	}
}

func TestSafetyGuardCooldown(t *testing.T) {
	cfg := AppConfig{
		Mode:                    ModeLive,
		MaxOrdersPerHour:        10,
		MinSendIntervalMS:       200,
		CircuitBreakerThreshold: 3,
	}
	sg := NewSafetyGuardFromConfig(cfg)

	ok, _, _ := sg.ReserveSend()
	if !ok {
		t.Fatal("Lần 1 phải pass")
	}
	ok2, reason2, _ := sg.ReserveSend()
	if ok2 || reason2 != "COOLDOWN_ACTIVE" {
		t.Fatalf("Lần 2 trong cooldown phải bị chặn, got ok=%v reason=%s", ok2, reason2)
	}
	time.Sleep(210 * time.Millisecond)
	ok3, _, _ := sg.ReserveSend()
	if !ok3 {
		t.Fatal("Sau cooldown phải pass")
	}
}

func BenchmarkOrderFilter(b *testing.B) {
	f := NewOrderFilter(testFilterConfig(false))
	msg := DecodedMessage{
		ThreadID:  "group-1",
		SenderUID: "driver-2",
		Content:   "Ok Cần xe 4c đón Mỹ Đình -> Nội Bài 15h 250k",
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		f.Match(msg)
	}
}
