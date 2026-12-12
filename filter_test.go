package main

import (
	"bytes"
	"context"
	"crypto/aes"
	"crypto/cipher"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"log"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	klausgzip "github.com/klauspost/compress/gzip"
)

func testLowLatencyConfig() AppConfig {
	return AppConfig{
		Mode:                    ModeLive,
		TargetThreadID:          "group-1",
		Worker:                  AccountConfig{UID: "worker-uid"},
		MinOrderChars:           6,
		MaxOrdersPerHour:        100,
		MinSendIntervalMS:       0,
		CircuitBreakerThreshold: 3,
		BurstCount:              6,
		ReplySuffix:             "OK",
		Keywords:                []string{"my", "my dinh", "mdinh", "m dinh", "ha long", "halong", "hl"},
		ExcludeKeywords:         []string{"xe trong", "tim khach", "quay dau", "da nhan", "huy don", "?"},
		BlockedSenderUIDs:       []string{"spammer-99"},
		WatchReplyNames:         []string{"Hoàng Phong Car", "Minh Phạm", "Nguyễn Lợi"},
	}
}

func TestOrderFilterRawAndASCIIFolding(t *testing.T) {
	f := NewOrderFilter(testLowLatencyConfig())
	uidCache := map[string]string{
		"cust-noname": "Anh Tuấn",
	}

	t.Run("Đơn chuẩn NFC khớp từ khóa và trích metadata", func(t *testing.T) {
		raw := []byte(`{"msgId":"m-101","cliMsgId":"c-101","msgType":"webchat","uidFrom":"cust-1","idTo":"group-1","dName":"Lợi","ts":"1733900000123","ttl":0,"content":"Mỹ đình đi Hạ Long 9h 1 ghế 1tr2"}`)
		order, ok := f.MatchRaw(raw, uidCache)
		if !ok {
			t.Fatal("Đơn chuẩn phải khớp")
		}
		if order.MsgID != "m-101" || order.CliMsgID != "c-101" || order.DName != "Lợi" || order.UIDFrom != "cust-1" || order.TSRaw != "1733900000123" {
			t.Fatalf("Metadata trích sai: %+v", order)
		}
	})

	t.Run("Đơn gõ Unicode NFD có combining marks U+0300..U+036F phải khớp", func(t *testing.T) {
		// "Mỹ đình đi Hạ Long" dạng NFD (chữ cái + combining tilde/grave/dot below)
		raw := []byte("{\"msgId\":\"m-nfd\",\"cliMsgId\":\"c-nfd\",\"msgType\":\"webchat\",\"uidFrom\":\"cust-2\",\"idTo\":\"group-1\",\"dName\":\"Bình\",\"ts\":\"1733900000124\",\"ttl\":0,\"content\":\"My\u0303 \u0111i\u0300nh \u0111i Ha\u0323 Long 9h\"}")
		order, ok := f.MatchRaw(raw, uidCache)
		if !ok {
			t.Fatal("Đơn Unicode NFD phải khớp qua Single-Pass ASCII Folding")
		}
		if order.MsgID != "m-nfd" {
			t.Fatalf("MsgID = %q", order.MsgID)
		}
	})

	t.Run("Biến thể dính chữ mdinh, halong, hl có word boundary", func(t *testing.T) {
		cases := []struct {
			content string
			want    bool
		}{
			{"xe 4c mdinh 9h 1 ghe", true},
			{"m dinh di halong gap", true},
			{"don hl 10h 2 ghe 800k", true},
			{"khach san thanhlong tuyen dung", false}, // "hl" nằm trong "thanhlong" không được khớp
			{"don di army camp 9h", false},           // "my" nằm trong "army" không được khớp
			{"Ok Mỹ đình đi Hạ Long 9h", false},     // đối thủ nhận đơn
		}
		for _, tc := range cases {
			if got := f.MatchContent("group-1", "cust-3", false, []byte(tc.content)); got != tc.want {
				t.Errorf("content=%q -> got %v, want %v", tc.content, got, tc.want)
			}
		}
	})

	t.Run("Chặn 100% tin Reply/Quote có trường quote hợp lệ", func(t *testing.T) {
		raw := []byte(`{"msgId":"m-q","cliMsgId":"c-q","msgType":"webchat","uidFrom":"driver-1","idTo":"group-1","dName":"Nam","ts":"1733900000125","ttl":0,"content":"Mỹ đình đi Hạ Long 9h","quote":{"ownerId":123,"globalMsgId":456}}`)
		if _, ok := f.MatchRaw(raw, uidCache); ok {
			t.Fatal("Tin có quote phải bị chặn 100%")
		}
	})

	t.Run("quote:null không bị chặn nhầm", func(t *testing.T) {
		raw := []byte(`{"msgId":"m-qn","cliMsgId":"c-qn","msgType":"webchat","uidFrom":"cust-4","idTo":"group-1","dName":"Hải","ts":"1733900000126","ttl":0,"content":"Mỹ đình đi Hạ Long 9h","quote":null}`)
		if _, ok := f.MatchRaw(raw, uidCache); !ok {
			t.Fatal("quote:null là đơn hợp lệ, không được chặn")
		}
	})

	t.Run("Thiếu dName trong JSON phải tra cache RAM map[uid]name", func(t *testing.T) {
		raw := []byte(`{"msgId":"m-nn","cliMsgId":"c-nn","msgType":"webchat","uidFrom":"cust-noname","idTo":"group-1","ts":"1733900000127","ttl":0,"content":"Mỹ đình đi Hạ Long 9h"}`)
		order, ok := f.MatchRaw(raw, uidCache)
		if !ok {
			t.Fatal("Đơn phải khớp")
		}
		if order.DName != "Anh Tuấn" {
			t.Fatalf("DName = %q, want %q", order.DName, "Anh Tuấn")
		}
	})

	t.Run("Tin thoát JSON (\\n, \\u0111) trích xuất đúng", func(t *testing.T) {
		raw := []byte(`{"msgId":"m-esc","cliMsgId":"c-esc","msgType":"webchat","uidFrom":"cust-5","idTo":"group-1","dName":"Lợi","ts":"1733900000128","ttl":0,"content":"M\u1ef9 \u0111\u00ecnh\n\u0111i H\u1ea1 Long 9h"}`)
		order, ok := f.MatchRaw(raw, uidCache)
		if !ok {
			t.Fatal("Tin có \\uXXXX và \\n phải khớp")
		}
		if !strings.Contains(order.Content, "Mỹ đình") {
			t.Fatalf("Content unescape sai: %q", order.Content)
		}
	})
}

func makeEncryptedZaloGroupFrame(t testing.TB, innerJSON []byte, keyBytes []byte) (outerJSON []byte, aead cipher.AEAD) {
	t.Helper()
	var gzBuf bytes.Buffer
	zw := klausgzip.NewWriter(&gzBuf)
	if _, err := zw.Write(innerJSON); err != nil {
		t.Fatal(err)
	}
	if err := zw.Close(); err != nil {
		t.Fatal(err)
	}

	aead, err := newZaloAESGCM(keyBytes)
	if err != nil {
		t.Fatal(err)
	}
	iv := []byte("0123456789abcdef")
	aad := []byte("fedcba9876543210")
	ct := aead.Seal(nil, iv, gzBuf.Bytes(), aad)

	rawBin := make([]byte, 0, 32+len(ct))
	rawBin = append(rawBin, iv...)
	rawBin = append(rawBin, aad...)
	rawBin = append(rawBin, ct...)

	b64 := base64.StdEncoding.EncodeToString(rawBin)
	escaped := url.PathEscape(b64)

	outer := []byte(`{"key":null,"encrypt":2,"error_code":0,"error_message":"","data":"` + escaped + `"}`)
	return outer, aead
}

func TestDecoderAESGCMGunzip(t *testing.T) {
	key := []byte("0123456789abcdef0123456789abcdef")
	inner := []byte(`{"groupMsgs":[{"msgId":"m-dec-1","cliMsgId":"c-dec-1","msgType":"webchat","uidFrom":"cust-1","idTo":"group-1","dName":"Lợi","ts":"1733900000999","ttl":0,"content":"Mỹ đình đi Hạ Long 9h 1 ghế 1tr2"}]}`)
	outer, aead := makeEncryptedZaloGroupFrame(t, inner, key)

	plain, dctx, err := decodeGroupFramePayload(outer, aead)
	if err != nil {
		t.Fatalf("decodeGroupFramePayload lỗi: %v", err)
	}
	defer releaseWSDecodeCtx(dctx)

	if !bytes.Equal(plain, inner) {
		t.Fatalf("Giải mã không khớp:\ngot:  %s\nwant: %s", plain, inner)
	}

	count := 0
	forEachGroupMsgJSON(plain, func(msgObj []byte) {
		count++
		if !bytes.Contains(msgObj, []byte(`"m-dec-1"`)) {
			t.Fatalf("Object trích sai: %s", msgObj)
		}
	})
	if count != 1 {
		t.Fatalf("count = %d, want 1", count)
	}
}

func TestQuotePacketBuilderAndCryptoCompatibility(t *testing.T) {
	aesKey := []byte("1234567890123456") // 16-byte AES key giống zpw_enk
	sender, err := NewTestRawQuoteSender(
		aesKey,
		"tt-group-wpa.chat.zalo.me",
		"/api/group/quote?nretry=0&zpw_ver=665&zpw_type=30",
		"Mozilla/5.0",
		"zpw_sek=abc; session=xyz",
	)
	if err != nil {
		t.Fatal(err)
	}

	order := MatchedOrder{
		ThreadID: "group-1",
		MsgID:    "msg-999",
		CliMsgID: "cli-888",
		MsgType:  "webchat",
		UIDFrom:  "uid-loi",
		DName:    "Lợi",
		TSRaw:    "1733900000123",
		TTL:      0,
		Content:  "Mỹ đình đi Hạ Long 9h 1 ghế 1tr2",
	}

	pktPtr, pktLen, err := sender.BuildQuotePacket(order, "OK", 1733900000555)
	if err != nil {
		t.Fatal(err)
	}
	defer putPooledBuf(&senderPktBufPool, pktPtr)

	rawPkt := string((*pktPtr)[:pktLen])
	parts := strings.SplitN(rawPkt, "\r\n\r\n", 2)
	if len(parts) != 2 {
		t.Fatalf("HTTP packet sai định dạng: %q", rawPkt)
	}
	headers, body := parts[0], parts[1]
	if !strings.HasPrefix(headers, "POST /api/group/quote?nretry=0&zpw_ver=665&zpw_type=30 HTTP/1.1\r\n") {
		t.Fatalf("Header request line sai: %q", headers)
	}
	if !strings.Contains(headers, "Cookie: zpw_sek=abc; session=xyz\r\n") {
		t.Fatalf("Thiếu Cookie header: %q", headers)
	}

	vals, err := url.ParseQuery(body)
	if err != nil {
		t.Fatalf("Parse body query thất bại: %v", err)
	}
	ctB64 := vals.Get("params")
	if ctB64 == "" {
		t.Fatal("Thiếu params trong body")
	}

	ct, err := base64.StdEncoding.DecodeString(ctB64)
	if err != nil {
		t.Fatal(err)
	}
	block, _ := aes.NewCipher(aesKey)
	var zeroIV [aes.BlockSize]byte
	plainPadded := make([]byte, len(ct))
	cipher.NewCBCDecrypter(block, zeroIV[:]).CryptBlocks(plainPadded, ct)
	pad := int(plainPadded[len(plainPadded)-1])
	plainJSON := plainPadded[:len(plainPadded)-pad]

	var payload map[string]any
	if err := json.Unmarshal(plainJSON, &payload); err != nil {
		t.Fatalf("Giải mã JSON thất bại: %v | raw=%s", err, plainJSON)
	}

	if payload["message"] != "@Lợi OK" {
		t.Fatalf("message = %v, want '@Lợi OK'", payload["message"])
	}
	if payload["qmsgId"] != "msg-999" || payload["qmsgOwner"] != "uid-loi" || payload["grid"] != "group-1" {
		t.Fatalf("Quote fields sai: %v", payload)
	}

	mentionStr, _ := payload["mentionInfo"].(string)
	var mentions []map[string]any
	if err := json.Unmarshal([]byte(mentionStr), &mentions); err != nil || len(mentions) != 1 {
		t.Fatalf("mentionInfo sai: %q", mentionStr)
	}
	if mentions[0]["uid"] != "uid-loi" || mentions[0]["pos"].(float64) != 0 || mentions[0]["len"].(float64) != 4 {
		t.Fatalf("mention entry sai (UTF-16 len '@Lợi' phải = 4): %v", mentions[0])
	}

	// Test fallback không có tên -> gửi "OK"
	orderNoName := order
	orderNoName.DName = ""
	pktPtr2, pktLen2, err := sender.BuildQuotePacket(orderNoName, "OK", 1733900000556)
	if err != nil {
		t.Fatal(err)
	}
	defer putPooledBuf(&senderPktBufPool, pktPtr2)
	body2 := strings.SplitN(string((*pktPtr2)[:pktLen2]), "\r\n\r\n", 2)[1]
	vals2, _ := url.ParseQuery(body2)
	ct2, _ := base64.StdEncoding.DecodeString(vals2.Get("params"))
	p2 := make([]byte, len(ct2))
	cipher.NewCBCDecrypter(block, zeroIV[:]).CryptBlocks(p2, ct2)
	p2 = p2[:len(p2)-int(p2[len(p2)-1])]
	var payload2 map[string]any
	_ = json.Unmarshal(p2, &payload2)
	if payload2["message"] != "OK" || payload2["mentionInfo"] != "[]" {
		t.Fatalf("Fallback không tên sai: message=%v mentionInfo=%v", payload2["message"], payload2["mentionInfo"])
	}
}

func TestLockFreeMsgDedupConcurrent(t *testing.T) {
	dedup := NewLockFreeMsgDedup(3 * time.Minute)
	nowNS := time.Now().UnixNano()

	if !dedup.Claim("msg-1", nowNS) {
		t.Fatal("Lần 1 phải claim được")
	}
	if dedup.Claim("msg-1", nowNS+1000) {
		t.Fatal("Lần 2 trùng phải bị chặn")
	}

	// Stress test 8 goroutine tranh cùng 1 msgID
	var wins int32
	var mu sync.Mutex
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if dedup.Claim("race-msg", nowNS) {
				mu.Lock()
				wins++
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
	if wins != 1 {
		t.Fatalf("Chỉ được phép có đúng 1 goroutine claim thành công, got %d", wins)
	}
}

func TestSafetyGuardReservationAndCircuitBreaker(t *testing.T) {
	cfg := AppConfig{
		Mode:                    ModeLive,
		MaxOrdersPerHour:        2,
		MinSendIntervalMS:       -1, // 0ms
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
		MinSendIntervalMS:       150,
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
	time.Sleep(160 * time.Millisecond)
	ok3, _, _ := sg.ReserveSend()
	if !ok3 {
		t.Fatal("Sau cooldown phải pass")
	}
}

func TestRawTLSPoolProactiveRotation(t *testing.T) {
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"error_code":0,"data":""}`))
	}))
	defer srv.Close()

	u, _ := url.Parse(srv.URL)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	sender, err := NewTestRawQuoteSenderWithTLS(
		ctx,
		[]byte("1234567890123456"),
		u.Host,
		u.Hostname(),
		"/api/group/quote?nretry=0&zpw_ver=665&zpw_type=30",
		"Mozilla/5.0",
		"",
		4,
		100*time.Millisecond,
		25*time.Millisecond,
	)
	if err != nil {
		t.Fatal(err)
	}
	defer sender.Close()

	if got := len(sender.idleConns); got != 4 {
		t.Fatalf("Pool ban đầu phải có 4 kết nối, got %d", got)
	}

	firstConn := <-sender.idleConns
	firstCreated := firstConn.createdAt
	sender.idleConns <- firstConn

	// Đợi vượt quá connMaxAge để vòng lặp nền chủ động xoay vòng hết pool
	time.Sleep(240 * time.Millisecond)

	if got := len(sender.idleConns); got < 4 {
		t.Fatalf("Pool sau rotation không được rỗng/thiếu, got %d", got)
	}

	rotatedCount := 0
	for i := 0; i < 4; i++ {
		rc := sender.popIdleConn()
		if rc == nil {
			t.Fatal("Pool thiếu kết nối khi kiểm tra rotation")
		}
		if rc.createdAt.After(firstCreated.Add(50 * time.Millisecond)) {
			rotatedCount++
		}
		sender.idleConns <- rc
	}
	if rotatedCount < 3 {
		t.Fatalf("Các kết nối cũ phải được thay mới bởi Proactive Rotation, rotatedCount=%d", rotatedCount)
	}
}

func TestQuoteBurstRetryOnBrokenPipe(t *testing.T) {
	var serverHandled atomic.Int32
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		serverHandled.Add(1)
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"error_code":0,"data":""}`))
	}))
	defer srv.Close()

	u, _ := url.Parse(srv.URL)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	sender, err := NewTestRawQuoteSenderWithTLS(
		ctx,
		[]byte("1234567890123456"),
		u.Host,
		u.Hostname(),
		"/api/group/quote?nretry=0&zpw_ver=665&zpw_type=30",
		"Mozilla/5.0",
		"",
		4,
		30*time.Second,
		5*time.Second,
	)
	if err != nil {
		t.Fatal(err)
	}
	defer sender.Close()

	// Làm hỏng 2 kết nối đầu tiên trong pool để mô phỏng broken pipe / socket chết
	broken1 := <-sender.idleConns
	broken2 := <-sender.idleConns
	_ = broken1.conn.Close()
	_ = broken2.conn.Close()
	// Đưa lại lên đầu pool bằng cách rút hết 2 con sống ra, nhét 2 con chết vào trước, rồi nhét 2 con sống sau
	alive1 := <-sender.idleConns
	alive2 := <-sender.idleConns
	sender.idleConns <- broken1
	sender.idleConns <- broken2
	sender.idleConns <- alive1
	sender.idleConns <- alive2

	order := MatchedOrder{
		ThreadID: "group-1",
		MsgID:    "msg-retry-1",
		CliMsgID: "cli-retry-1",
		MsgType:  "webchat",
		UIDFrom:  "uid-loi",
		DName:    "Lợi",
		TSRaw:    "1733900000123",
		Content:  "Mỹ đình đi Hạ Long 9h",
	}

	res, err := sender.SendQuoteBurst(order, "OK", 2)
	if err != nil {
		t.Fatalf("SendQuoteBurst phải retry thành công thay vì lỗi: %v", err)
	}
	if res.BurstSent != 2 {
		t.Fatalf("BurstSent = %d, want 2 (sau khi loại 2 socket lỗi)", res.BurstSent)
	}

	// Đợi drainLoop xử lý ACK từ server
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) && serverHandled.Load() < 2 {
		time.Sleep(15 * time.Millisecond)
	}
	if serverHandled.Load() < 2 {
		t.Fatalf("Server phải nhận đủ 2 request sau retry, got %d", serverHandled.Load())
	}
}

func TestDrainAndInspectAckLogging(t *testing.T) {
	aesKey := []byte("1234567890123456")
	sender, err := NewTestRawQuoteSender(
		aesKey,
		"tt-group-wpa.chat.zalo.me",
		"/api/group/quote?nretry=0&zpw_ver=665&zpw_type=30",
		"Mozilla/5.0",
		"",
	)
	if err != nil {
		t.Fatal(err)
	}

	// Mã hóa payload thành công của Zalo: {"error_code":0,"error_message":"","data":{"msgId":"zalo-ok-777"}}
	innerPlain := []byte(`{"error_code":0,"error_message":"","data":{"msgId":"zalo-ok-777"}}`)
	pad := aes.BlockSize - (len(innerPlain) % aes.BlockSize)
	for i := 0; i < pad; i++ {
		innerPlain = append(innerPlain, byte(pad))
	}
	ct := make([]byte, len(innerPlain))
	var zeroIV [aes.BlockSize]byte
	cipher.NewCBCEncrypter(sender.aesBlock, zeroIV[:]).CryptBlocks(ct, innerPlain)
	encData := base64.StdEncoding.EncodeToString(ct)

	var logBuf bytes.Buffer
	oldOut := log.Writer()
	log.SetOutput(&logBuf)
	defer log.SetOutput(oldOut)

	sender.inspectZaloAckBody(drainJob{msgID: "m-1", cliID: "c-1", shotIdx: 0}, []byte(`{"error_code":0,"error_message":"","data":"`+encData+`"}`), 42)
	sender.inspectZaloAckBody(drainJob{msgID: "m-2", cliID: "c-2", shotIdx: 0}, []byte(`{"error_code":112,"error_message":"session expired"}`), 15)

	logged := logBuf.String()
	if !strings.Contains(logged, "[ACK_OK]") || !strings.Contains(logged, "AckMs=42") || !strings.Contains(logged, "ZaloMsgID=zalo-ok-777") {
		t.Fatalf("Thiếu log [ACK_OK] kèm AckMs=42 và ZaloMsgID: %s", logged)
	}
	if !strings.Contains(logged, "[ACK_ZALO_ERR]") || !strings.Contains(logged, "ErrorCode=112") {
		t.Fatalf("Thiếu log [ACK_ZALO_ERR] kèm ErrorCode=112: %s", logged)
	}
}

func TestMatchWatchedReplyAndOrigTS(t *testing.T) {
	f := NewOrderFilter(testLowLatencyConfig())
	uidCache := map[string]string{
		"0":            "Hoàng Phong Car",
		"uid-minhpham": "Minh Phạm",
	}

	t.Run("Tin trả lời của Hoàng Phong Car (self uid=0) có quote.ts", func(t *testing.T) {
		raw := []byte(`{"msgId":"m-hpc","cliMsgId":"c-hpc","msgType":"webchat","uidFrom":"0","idTo":"group-1","ts":"1733900000250","content":"@Khách OK","quote":{"ownerId":111,"globalMsgId":999001,"ts":1733900000100}}`)
		info, ok := f.MatchWatchedReply(raw, uidCache)
		if !ok {
			t.Fatal("Phải nhận diện tin của Hoàng Phong Car khi uidFrom=0")
		}
		if info.SenderName != "Hoàng Phong Car" || info.TSRaw != "1733900000250" || info.QuoteTSRaw != "1733900000100" || info.QuoteMsgID != "999001" {
			t.Fatalf("Thông tin trích sai: %+v", info)
		}
		if info.ServerTS-info.QuoteTS != 150 {
			t.Fatalf("Delta = %d, want 150", info.ServerTS-info.QuoteTS)
		}
	})

	t.Run("Tin trả lời của Minh Phạm và Nguyễn Lợi (NFD & thường)", func(t *testing.T) {
		rawMinh := []byte(`{"msgId":"m-mp","uidFrom":"uid-minhpham","idTo":"group-1","dName":"Minh Phạm","ts":"1733900000310","content":"Ok e nhận"}`)
		infoM, okM := f.MatchWatchedReply(rawMinh, uidCache)
		if !okM || infoM.TSRaw != "1733900000310" || infoM.SenderName != "Minh Phạm" {
			t.Fatalf("Minh Phạm không khớp: ok=%v info=%+v", okM, infoM)
		}

		rawLoi := []byte("{\"msgId\":\"m-nl\",\"uidFrom\":\"uid-loi\",\"idTo\":\"group-1\",\"dName\":\"Nguyê\u0303n Lơ\u0323i\",\"ts\":\"1733900000325\",\"content\":\"Ok\",\"quote\":{\"globalMsgId\":999001,\"ts\":1733900000100}}")
		infoL, okL := f.MatchWatchedReply(rawLoi, uidCache)
		if !okL || infoL.TSRaw != "1733900000325" || infoL.QuoteTS != 1733900000100 {
			t.Fatalf("Nguyễn Lợi không khớp: ok=%v info=%+v", okL, infoL)
		}
	})

	t.Run("Nick khác không nằm trong danh sách theo dõi phải bỏ qua", func(t *testing.T) {
		rawOther := []byte(`{"msgId":"m-oth","uidFrom":"uid-other","idTo":"group-1","dName":"Nhà Xe Khác","ts":"1733900000400","content":"Ok"}`)
		if _, ok := f.MatchWatchedReply(rawOther, uidCache); ok {
			t.Fatal("Nick ngoài danh sách không được khớp")
		}
	})
}

func TestParallelQuoteBurst5x(t *testing.T) {
	var serverHandled atomic.Int32
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		serverHandled.Add(1)
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"error_code":0,"data":""}`))
	}))
	defer srv.Close()

	u, _ := url.Parse(srv.URL)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	sender, err := NewTestRawQuoteSenderWithTLS(
		ctx,
		[]byte("1234567890123456"),
		u.Host,
		u.Hostname(),
		"/api/group/quote?nretry=0&zpw_ver=665&zpw_type=30",
		"Mozilla/5.0",
		"",
		12,
		30*time.Second,
		5*time.Second,
	)
	if err != nil {
		t.Fatal(err)
	}
	defer sender.Close()

	order := MatchedOrder{
		ThreadID: "group-1",
		MsgID:    "msg-burst-5x",
		CliMsgID: "cli-burst-5x",
		MsgType:  "webchat",
		UIDFrom:  "uid-loi",
		DName:    "Lợi",
		TSRaw:    "1733900000123",
		Content:  "Mỹ đình đi Hạ Long 9h",
	}

	res, err := sender.SendQuoteBurst(order, "OK", 5)
	if err != nil {
		t.Fatalf("SendQuoteBurst 5x lỗi: %v", err)
	}
	if res.BurstSent != 5 {
		t.Fatalf("BurstSent = %d, want 5", res.BurstSent)
	}

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) && serverHandled.Load() < 5 {
		time.Sleep(15 * time.Millisecond)
	}
	if serverHandled.Load() < 5 {
		t.Fatalf("Server chỉ nhận %d/5 request burst song song", serverHandled.Load())
	}
}

// -----------------------------------------------------------------------------
// BENCHMARKS TỪNG CHẶNG (Mục tiêu tổng luồng nóng < 80–100 µs)
// -----------------------------------------------------------------------------

func BenchmarkStage1_DecodeFrame(b *testing.B) {
	key := []byte("0123456789abcdef0123456789abcdef")
	inner := []byte(`{"groupMsgs":[{"msgId":"m-101","cliMsgId":"c-101","msgType":"webchat","uidFrom":"cust-1","idTo":"group-1","dName":"Lợi","ts":"1733900000123","ttl":0,"content":"Mỹ đình đi Hạ Long 9h 1 ghế 1tr2"}]}`)
	outer, aead := makeEncryptedZaloGroupFrame(b, inner, key)

	// Warm up sync.Pools
	for i := 0; i < 4; i++ {
		_, dctx, _ := decodeGroupFramePayload(outer, aead)
		releaseWSDecodeCtx(dctx)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		plain, dctx, err := decodeGroupFramePayload(outer, aead)
		if err != nil {
			b.Fatal(err)
		}
		forEachGroupMsgJSON(plain, func(obj []byte) {
			_ = obj
		})
		releaseWSDecodeCtx(dctx)
	}
}

func BenchmarkStage2_FoldASCIIOnly(b *testing.B) {
	src := []byte("Mỹ đình   đi\nHạ Long 9h 1 ghế 1tr2")
	var dst [512]byte
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		n := foldASCIISinglePass(&dst, src)
		if n == 0 {
			b.Fatal("unexpected empty")
		}
	}
}

func BenchmarkStage2_FilterDropQuote(b *testing.B) {
	f := NewOrderFilter(testLowLatencyConfig())
	raw := []byte(`{"msgId":"m-q","cliMsgId":"c-q","msgType":"webchat","uidFrom":"driver-1","idTo":"group-1","dName":"Nam","ts":"1733900000125","ttl":0,"content":"Mỹ đình đi Hạ Long 9h","quote":{"ownerId":123,"globalMsgId":456}}`)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, ok := f.MatchRaw(raw, nil); ok {
			b.Fatal("quote must drop")
		}
	}
}

func BenchmarkStage2_FilterMiss(b *testing.B) {
	f := NewOrderFilter(testLowLatencyConfig())
	raw := []byte(`{"msgId":"m-miss","cliMsgId":"c-miss","msgType":"webchat","uidFrom":"cust-1","idTo":"group-1","dName":"Nam","ts":"1733900000125","ttl":0,"content":"Xe trống quay đầu Cầu Giấy đi Nội Bài ai có khách bắn em nhé"}`)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, ok := f.MatchRaw(raw, nil); ok {
			b.Fatal("must miss")
		}
	}
}

func BenchmarkStage2_FilterHit(b *testing.B) {
	f := NewOrderFilter(testLowLatencyConfig())
	raw := []byte(`{"msgId":"m-101","cliMsgId":"c-101","msgType":"webchat","uidFrom":"cust-1","idTo":"group-1","dName":"Lợi","ts":"1733900000123","ttl":0,"content":"Mỹ đình đi Hạ Long 9h 1 ghế 1tr2"}`)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, ok := f.MatchRaw(raw, nil); !ok {
			b.Fatal("must hit")
		}
	}
}

func BenchmarkStage3_DedupAndRateLimit(b *testing.B) {
	dedup := NewLockFreeMsgDedup(3 * time.Minute)
	sg := NewSafetyGuardFromConfig(AppConfig{
		Mode:                    ModeLive,
		MaxOrdersPerHour:        1000,
		MinSendIntervalMS:       -1,
		CircuitBreakerThreshold: 3,
	})
	nowNS := time.Now().UnixNano()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = dedup.Claim("m-101", nowNS)
		ok, _, slot := sg.ReserveSend()
		if ok {
			sg.RollbackReservation(slot)
		}
	}
}

func BenchmarkStage4_BuildQuotePacket(b *testing.B) {
	sender, err := NewTestRawQuoteSender(
		[]byte("1234567890123456"),
		"tt-group-wpa.chat.zalo.me",
		"/api/group/quote?nretry=0&zpw_ver=665&zpw_type=30",
		"Mozilla/5.0",
		"zpw_sek=abc; session=xyz",
	)
	if err != nil {
		b.Fatal(err)
	}
	order := MatchedOrder{
		ThreadID: "group-1",
		MsgID:    "msg-999",
		CliMsgID: "cli-888",
		MsgType:  "webchat",
		UIDFrom:  "uid-loi",
		DName:    "Lợi",
		TSRaw:    "1733900000123",
		Content:  "Mỹ đình đi Hạ Long 9h 1 ghế 1tr2",
	}
	// Warm up pools
	for i := 0; i < 4; i++ {
		p, _, _ := sender.BuildQuotePacket(order, "OK", 1733900000555)
		putPooledBuf(&senderPktBufPool, p)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		p, n, err := sender.BuildQuotePacket(order, "OK", 1733900000555)
		if err != nil || n == 0 {
			b.Fatal(err)
		}
		putPooledBuf(&senderPktBufPool, p)
	}
}

func BenchmarkFullHotPath_EndToEndWithoutNetwork(b *testing.B) {
	key := []byte("0123456789abcdef0123456789abcdef")
	inner := []byte(`{"groupMsgs":[{"msgId":"m-101","cliMsgId":"c-101","msgType":"webchat","uidFrom":"cust-1","idTo":"group-1","dName":"Lợi","ts":"1733900000123","ttl":0,"content":"Mỹ đình đi Hạ Long 9h 1 ghế 1tr2"}]}`)
	outer, aead := makeEncryptedZaloGroupFrame(b, inner, key)

	f := NewOrderFilter(testLowLatencyConfig())
	dedup := NewLockFreeMsgDedup(3 * time.Minute)
	sg := NewSafetyGuardFromConfig(AppConfig{
		Mode:                    ModeLive,
		MaxOrdersPerHour:        1000,
		MinSendIntervalMS:       -1,
		CircuitBreakerThreshold: 3,
	})
	sender, _ := NewTestRawQuoteSender(
		[]byte("1234567890123456"),
		"tt-group-wpa.chat.zalo.me",
		"/api/group/quote?nretry=0&zpw_ver=665&zpw_type=30",
		"Mozilla/5.0",
		"zpw_sek=abc; session=xyz",
	)

	// Warm up pools
	for i := 0; i < 4; i++ {
		_, dctx, _ := decodeGroupFramePayload(outer, aead)
		releaseWSDecodeCtx(dctx)
		p, _, _ := sender.BuildQuotePacket(MatchedOrder{ThreadID: "group-1", DName: "Lợi", UIDFrom: "cust-1", Content: "x"}, "OK", 1)
		putPooledBuf(&senderPktBufPool, p)
	}

	// Mock socket writer (simulating kernel write copy)
	var sink net.Conn
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		b.Fatal(err)
	}
	defer ln.Close()
	go func() {
		c, err := ln.Accept()
		if err != nil {
			return
		}
		defer c.Close()
		buf := make([]byte, 32768)
		for {
			if _, err := c.Read(buf); err != nil {
				return
			}
		}
	}()
	sink, err = net.Dial("tcp", ln.Addr().String())
	if err != nil {
		b.Fatal(err)
	}
	defer sink.Close()
	if tc, ok := sink.(*net.TCPConn); ok {
		_ = tc.SetNoDelay(true)
	}

	var frameHeader [4]byte
	frameHeader[0] = 1
	binary.LittleEndian.PutUint16(frameHeader[1:3], 521)
	frameHeader[3] = 0
	_ = frameHeader

	nowNS := time.Now().UnixNano()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		plain, dctx, err := decodeGroupFramePayload(outer, aead)
		if err != nil {
			b.Fatal(err)
		}
		forEachGroupMsgJSON(plain, func(obj []byte) {
			order, ok := f.MatchRaw(obj, nil)
			if !ok {
				return
			}
			_ = dedup.Claim(order.MsgID, nowNS)
			allowed, _, slot := sg.ReserveSend()
			if allowed {
				pktPtr, pktLen, err := sender.BuildQuotePacket(order, "OK", 1733900000555)
				if err == nil {
					_ = writeFull(sink, (*pktPtr)[:pktLen])
					putPooledBuf(&senderPktBufPool, pktPtr)
				}
				sg.RollbackReservation(slot)
			}
		})
		releaseWSDecodeCtx(dctx)
	}
}
