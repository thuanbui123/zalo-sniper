package main

import (
	"bufio"
	"bytes"
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/tls"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf16"

	"github.com/amrakk/zcago/session"
)

const (
	maxDrainBodyBytes  = 8192
	maxBurstShots      = 16
	drainWorkerCount   = 4
	burstQueueCapacity = 64
	syncDialTimeout    = 2500 * time.Millisecond
	asyncDialTimeout   = 4 * time.Second
	tcpKeepAliveProbe  = 15 * time.Second
)

type burstBatch struct {
	wg        sync.WaitGroup
	packet    []byte
	msgID     string
	cliID     string
	sentCount atomic.Int32
	errPtr    atomic.Pointer[error]
}

type burstShotJob struct {
	batch   *burstBatch
	shotIdx int
}

var burstBatchPool = sync.Pool{
	New: func() any { return &burstBatch{} },
}

var (
	senderJSONBufPool = sync.Pool{New: func() any { b := make([]byte, 0, 4096); return &b }}
	senderCTBufPool   = sync.Pool{New: func() any { b := make([]byte, 0, 4096); return &b }}
	senderB64BufPool  = sync.Pool{New: func() any { b := make([]byte, 0, 6144); return &b }}
	senderBodyBufPool = sync.Pool{New: func() any { b := make([]byte, 0, 8192); return &b }}
	senderPktBufPool  = sync.Pool{New: func() any { b := make([]byte, 0, 10240); return &b }}
)

type rawTLSConn struct {
	conn      *tls.Conn
	br        *bufio.Reader
	createdAt time.Time
}

type drainJob struct {
	rc      *rawTLSConn
	msgID   string
	cliID   string
	shotIdx int
	sentAt  time.Time
}

// RawQuoteSender quản lý RawTLSPool (TCP_NODELAY + Keep-Alive + Proactive Rotation)
// và dựng gói /api/group/quote bằng AES-CBC + template header dựng sẵn trên RAM.
type RawQuoteSender struct {
	addr         string
	serverName   string
	headerPrefix []byte
	aesBlock     cipher.Block
	poolSize     int
	connMaxAge   time.Duration
	rotateTick   time.Duration
	tlsInsecure  bool

	idleConns chan *rawTLSConn
	drainCh   chan drainJob
	burstCh   chan burstShotJob
	dialSem   chan struct{}
	closed    atomic.Bool
	cancel    context.CancelFunc
}

func NewRawQuoteSender(ctx context.Context, sc session.Context, poolSize int, connMaxAge time.Duration) (*RawQuoteSender, error) {
	if poolSize <= 0 {
		poolSize = DefaultRawTLSPoolSize
	}
	if connMaxAge <= 0 {
		connMaxAge = DefaultPoolConnMaxAge
	}

	groupURLs := sc.GetZpwService("group")
	groupBase := ""
	for _, u := range groupURLs {
		if u != "" {
			groupBase = u
			break
		}
	}
	if groupBase == "" {
		return nil, fmt.Errorf("không tìm thấy ZpwService('group') trong session")
	}

	parsed, err := url.Parse(strings.TrimSuffix(groupBase, "/") + "/api/group/quote")
	if err != nil {
		return nil, fmt.Errorf("parse group quote URL thất bại: %w", err)
	}
	q := parsed.Query()
	q.Set("nretry", "0")
	q.Set("zpw_ver", strconv.FormatUint(uint64(sc.APIVersion()), 10))
	q.Set("zpw_type", strconv.FormatUint(uint64(sc.APIType()), 10))
	parsed.RawQuery = q.Encode()

	secretBytes := sc.SecretKey().Bytes()
	if len(secretBytes) == 0 {
		return nil, fmt.Errorf("SecretKey (zpw_enk) không hợp lệ")
	}
	aesBlock, err := aes.NewCipher(secretBytes)
	if err != nil {
		return nil, fmt.Errorf("tạo AES cipher thất bại: %w", err)
	}

	var cookieHeader string
	if jar := sc.CookieJar(); jar != nil {
		cookieHeader = formatHTTPCookies(jar.Cookies(parsed))
	}
	headerPrefix := buildHTTPHeaderPrefix(parsed, sc.UserAgent(), cookieHeader)

	addr := parsed.Host
	if parsed.Port() == "" {
		addr = net.JoinHostPort(parsed.Hostname(), "443")
	}

	return newRawQuoteSenderWithOpts(ctx, addr, parsed.Hostname(), headerPrefix, aesBlock, poolSize, connMaxAge, DefaultPoolRotateTick, false), nil
}

func newRawQuoteSenderWithOpts(
	ctx context.Context,
	addr string,
	serverName string,
	headerPrefix []byte,
	aesBlock cipher.Block,
	poolSize int,
	connMaxAge time.Duration,
	rotateTick time.Duration,
	tlsInsecure bool,
) *RawQuoteSender {
	if poolSize <= 0 {
		poolSize = DefaultRawTLSPoolSize
	}
	if connMaxAge <= 0 {
		connMaxAge = DefaultPoolConnMaxAge
	}
	if rotateTick <= 0 {
		rotateTick = DefaultPoolRotateTick
	}

	loopCtx, cancel := context.WithCancel(ctx)
	s := &RawQuoteSender{
		addr:         addr,
		serverName:   serverName,
		headerPrefix: headerPrefix,
		aesBlock:     aesBlock,
		poolSize:     poolSize,
		connMaxAge:   connMaxAge,
		rotateTick:   rotateTick,
		tlsInsecure:  tlsInsecure,
		idleConns:    make(chan *rawTLSConn, poolSize*2),
		drainCh:      make(chan drainJob, poolSize*4),
		burstCh:      make(chan burstShotJob, burstQueueCapacity),
		dialSem:      make(chan struct{}, poolSize*2),
		cancel:       cancel,
	}

	s.warmPool(loopCtx)

	workerCount := DefaultBurstWorkerCount
	if poolSize > workerCount {
		workerCount = poolSize
	}
	for i := 0; i < workerCount; i++ {
		go s.burstWorkerLoop(loopCtx)
	}
	for i := 0; i < drainWorkerCount; i++ {
		go s.drainLoop(loopCtx)
	}
	go s.maintainPoolLoop(loopCtx)

	return s
}

// NewTestRawQuoteSender khởi tạo RawQuoteSender không cần kết nối mạng (dùng cho unit test & benchmark).
func NewTestRawQuoteSender(aesKey []byte, host, pathAndQuery, ua, cookie string) (*RawQuoteSender, error) {
	block, err := aes.NewCipher(aesKey)
	if err != nil {
		return nil, err
	}
	u, err := url.Parse("https://" + host + pathAndQuery)
	if err != nil {
		return nil, err
	}
	return &RawQuoteSender{
		addr:         net.JoinHostPort(host, "443"),
		serverName:   host,
		headerPrefix: buildHTTPHeaderPrefix(u, ua, cookie),
		aesBlock:     block,
		poolSize:     DefaultRawTLSPoolSize,
		connMaxAge:   DefaultPoolConnMaxAge,
		rotateTick:   DefaultPoolRotateTick,
	}, nil
}

// NewTestRawQuoteSenderWithTLS khởi tạo RawQuoteSender kết nối thật tới TLS server nội bộ để test pool/retry/ACK.
func NewTestRawQuoteSenderWithTLS(ctx context.Context, aesKey []byte, addr, host, pathAndQuery, ua, cookie string, poolSize int, connMaxAge, rotateTick time.Duration) (*RawQuoteSender, error) {
	block, err := aes.NewCipher(aesKey)
	if err != nil {
		return nil, err
	}
	u, err := url.Parse("https://" + host + pathAndQuery)
	if err != nil {
		return nil, err
	}
	return newRawQuoteSenderWithOpts(
		ctx,
		addr,
		host,
		buildHTTPHeaderPrefix(u, ua, cookie),
		block,
		poolSize,
		connMaxAge,
		rotateTick,
		true,
	), nil
}

func (s *RawQuoteSender) Close() {
	if s.closed.Swap(true) {
		return
	}
	if s.cancel != nil {
		s.cancel()
	}
	for {
		select {
		case rc := <-s.idleConns:
			if rc != nil && rc.conn != nil {
				_ = rc.conn.Close()
			}
		default:
			return
		}
	}
}

func formatHTTPCookies(cookies []*http.Cookie) string {
	if len(cookies) == 0 {
		return ""
	}
	var b strings.Builder
	for i, c := range cookies {
		if i > 0 {
			b.WriteString("; ")
		}
		b.WriteString(c.Name)
		b.WriteByte('=')
		b.WriteString(c.Value)
	}
	return b.String()
}

func buildHTTPHeaderPrefix(u *url.URL, ua, cookieHeader string) []byte {
	var b bytes.Buffer
	b.Grow(512 + len(cookieHeader) + len(ua))
	b.WriteString("POST ")
	b.WriteString(u.RequestURI())
	b.WriteString(" HTTP/1.1\r\nHost: ")
	b.WriteString(u.Host)
	b.WriteString("\r\nAccept: application/json, text/plain, */*\r\nAccept-Language: en-US,en;q=0.9\r\nContent-Type: application/x-www-form-urlencoded\r\nOrigin: https://chat.zalo.me\r\nReferer: https://chat.zalo.me/\r\nUser-Agent: ")
	b.WriteString(ua)
	if cookieHeader != "" {
		b.WriteString("\r\nCookie: ")
		b.WriteString(cookieHeader)
	}
	b.WriteString("\r\nConnection: keep-alive\r\nContent-Length: ")
	return b.Bytes()
}

func (s *RawQuoteSender) dialConn(ctx context.Context) (*rawTLSConn, error) {
	dialer := &net.Dialer{
		Timeout:   asyncDialTimeout,
		KeepAlive: tcpKeepAliveProbe,
	}
	rawConn, err := dialer.DialContext(ctx, "tcp", s.addr)
	if err != nil {
		return nil, err
	}
	if tc, ok := rawConn.(*net.TCPConn); ok {
		_ = tc.SetNoDelay(true)
		_ = tc.SetKeepAlive(true)
		_ = tc.SetKeepAlivePeriod(tcpKeepAliveProbe)
	}
	tlsConn := tls.Client(rawConn, &tls.Config{
		ServerName:         s.serverName,
		NextProtos:         []string{"http/1.1"},
		InsecureSkipVerify: s.tlsInsecure,
	})
	if err := tlsConn.HandshakeContext(ctx); err != nil {
		_ = rawConn.Close()
		return nil, err
	}
	return &rawTLSConn{
		conn:      tlsConn,
		br:        bufio.NewReaderSize(tlsConn, 4096),
		createdAt: time.Now(),
	}, nil
}

func (s *RawQuoteSender) warmPool(ctx context.Context) {
	var wg sync.WaitGroup
	for i := 0; i < s.poolSize; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			dctx, cancel := context.WithTimeout(ctx, asyncDialTimeout)
			defer cancel()
			if rc, err := s.dialConn(dctx); err == nil {
				select {
				case s.idleConns <- rc:
				default:
					_ = rc.conn.Close()
				}
			}
		}()
	}
	wg.Wait()
}

// maintainPoolLoop vừa bù thiếu hụt kết nối, vừa chủ động xoay vòng kết nối cũ (Proactive Rotation)
// bằng cách pre-dial kết nối mới trước rồi mới swap & đóng kết nối cũ -> pool không bao giờ bị rỗng.
func (s *RawQuoteSender) maintainPoolLoop(ctx context.Context) {
	ticker := time.NewTicker(s.rotateTick)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			s.closed.Store(true)
			return
		case <-ticker.C:
			if s.closed.Load() {
				return
			}
			deficit := s.poolSize - len(s.idleConns)
			for i := 0; i < deficit; i++ {
				s.scheduleAsyncDial(ctx)
			}
			s.rotateAgedConnections(ctx)
		}
	}
}

func (s *RawQuoteSender) rotateAgedConnections(ctx context.Context) {
	idleCount := len(s.idleConns)
	if idleCount == 0 {
		return
	}

	// Xoay vòng lệch pha từ 50% tuổi thọ để tránh 8 socket hết hạn cùng 1 lúc,
	// và quét hết các socket đã chạm connMaxAge.
	staggerAge := s.connMaxAge / 2
	rotated := 0
	maxRotateThisTick := idleCount

	for rotated < maxRotateThisTick {
		if ctx.Err() != nil || s.closed.Load() || len(s.idleConns) == 0 {
			return
		}

		// Bước 1: Pre-dial + TLS handshake kết nối mới TRƯỚC khi chạm vào pool
		dctx, cancel := context.WithTimeout(ctx, asyncDialTimeout)
		fresh, err := s.dialConn(dctx)
		cancel()
		if err != nil {
			return
		}

		// Bước 2: Pop kết nối lâu nhất ở đầu FIFO pool
		var old *rawTLSConn
		select {
		case old = <-s.idleConns:
		default:
			// Hot-path vừa rút hết pool: giữ luôn fresh để bổ sung pool
			select {
			case s.idleConns <- fresh:
			default:
				_ = fresh.conn.Close()
			}
			return
		}

		age := time.Since(old.createdAt)
		if age >= s.connMaxAge || (rotated == 0 && age >= staggerAge) {
			// Swap an toàn: đưa kết nối mới vào pool trước rồi mới đóng kết nối cũ
			select {
			case s.idleConns <- fresh:
			default:
				_ = fresh.conn.Close()
			}
			_ = old.conn.Close()
			rotated++

			// Nếu đầu pool chỉ mới chạm staggerAge (chưa quá connMaxAge), chỉ xoay 1 kết nối mỗi tick
			if age < s.connMaxAge {
				return
			}
			continue
		}

		// Kết nối đầu FIFO vẫn còn mới: trả lại pool, giữ fresh nếu pool đang thiếu
		select {
		case s.idleConns <- old:
		default:
			_ = old.conn.Close()
		}
		if len(s.idleConns) < s.poolSize {
			select {
			case s.idleConns <- fresh:
			default:
				_ = fresh.conn.Close()
			}
		} else {
			_ = fresh.conn.Close()
		}
		return
	}
}

func (s *RawQuoteSender) scheduleAsyncDial(ctx context.Context) {
	if s.closed.Load() || ctx.Err() != nil {
		return
	}
	select {
	case s.dialSem <- struct{}{}:
		go func() {
			defer func() { <-s.dialSem }()
			dctx, cancel := context.WithTimeout(ctx, asyncDialTimeout)
			defer cancel()
			if rc, err := s.dialConn(dctx); err == nil {
				if s.closed.Load() {
					_ = rc.conn.Close()
					return
				}
				select {
				case s.idleConns <- rc:
				default:
					_ = rc.conn.Close()
				}
			}
		}()
	default:
	}
}

func (s *RawQuoteSender) drainLoop(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case job := <-s.drainCh:
			if job.rc == nil {
				continue
			}
			s.drainAndInspectAck(ctx, job)
		}
	}
}

func (s *RawQuoteSender) drainAndInspectAck(ctx context.Context, job drainJob) {
	rc := job.rc
	_ = rc.conn.SetReadDeadline(time.Now().Add(DefaultDrainReadTimeout))
	resp, err := http.ReadResponse(rc.br, nil)
	if err != nil {
		_ = rc.conn.Close()
		s.scheduleAsyncDial(ctx)
		log.Printf("[ACK_FAIL] Shot=%d | MsgID=%s | CliID=%s | ReadErr=%v",
			job.shotIdx, job.msgID, job.cliID, err)
		return
	}

	bodyBytes, readErr := io.ReadAll(io.LimitReader(resp.Body, maxDrainBodyBytes))
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()
	_ = rc.conn.SetReadDeadline(time.Time{})

	var ackMS int64
	if !job.sentAt.IsZero() {
		ackMS = time.Since(job.sentAt).Milliseconds()
	}

	if readErr != nil {
		_ = rc.conn.Close()
		s.scheduleAsyncDial(ctx)
		log.Printf("[ACK_FAIL] Shot=%d | MsgID=%s | CliID=%s | HTTPStatus=%d | AckMs=%d | BodyReadErr=%v",
			job.shotIdx, job.msgID, job.cliID, resp.StatusCode, ackMS, readErr)
		return
	}

	if resp.StatusCode != http.StatusOK {
		log.Printf("[ACK_HTTP_ERR] Shot=%d | MsgID=%s | CliID=%s | HTTPStatus=%d | AckMs=%d | Body=%q",
			job.shotIdx, job.msgID, job.cliID, resp.StatusCode, ackMS, string(bodyBytes))
	} else {
		s.inspectZaloAckBody(job, bodyBytes, ackMS)
	}

	if resp.Close || time.Since(rc.createdAt) >= s.connMaxAge || len(s.idleConns) >= s.poolSize*2 {
		_ = rc.conn.Close()
		s.scheduleAsyncDial(ctx)
		return
	}
	select {
	case s.idleConns <- rc:
	default:
		_ = rc.conn.Close()
	}
}

type zaloOuterResp struct {
	ErrorCode    int     `json:"error_code"`
	ErrorMessage string  `json:"error_message"`
	Data         *string `json:"data"`
}

type zaloInnerQuoteResp struct {
	ErrorCode    int    `json:"error_code"`
	ErrorMessage string `json:"error_message"`
	Data         struct {
		MsgID string `json:"msgId"`
	} `json:"data"`
}

func (s *RawQuoteSender) inspectZaloAckBody(job drainJob, bodyBytes []byte, ackMS int64) {
	if len(bodyBytes) == 0 {
		if job.shotIdx == 0 {
			log.Printf("[ACK_OK] MsgID=%s | CliID=%s | HTTPStatus=200 | AckMs=%d (empty body)", job.msgID, job.cliID, ackMS)
		}
		return
	}

	var outer zaloOuterResp
	if err := json.Unmarshal(bodyBytes, &outer); err != nil {
		log.Printf("[ACK_PARSE_WARN] Shot=%d | MsgID=%s | CliID=%s | HTTPStatus=200 | AckMs=%d | Err=%v | Body=%q",
			job.shotIdx, job.msgID, job.cliID, ackMS, err, string(bodyBytes))
		return
	}
	if outer.ErrorCode != 0 {
		log.Printf("[ACK_ZALO_ERR] Shot=%d | MsgID=%s | CliID=%s | HTTPStatus=200 | AckMs=%d | ErrorCode=%d | Error=%q",
			job.shotIdx, job.msgID, job.cliID, ackMS, outer.ErrorCode, outer.ErrorMessage)
		return
	}

	if outer.Data == nil || *outer.Data == "" {
		if job.shotIdx == 0 {
			log.Printf("[ACK_OK] MsgID=%s | CliID=%s | HTTPStatus=200 | AckMs=%d", job.msgID, job.cliID, ackMS)
		}
		return
	}

	plain, err := s.decryptAESCBCBase64(*outer.Data)
	if err != nil {
		if job.shotIdx == 0 {
			log.Printf("[ACK_OK] MsgID=%s | CliID=%s | HTTPStatus=200 | AckMs=%d (raw data)", job.msgID, job.cliID, ackMS)
		}
		return
	}

	var inner zaloInnerQuoteResp
	if err := json.Unmarshal(plain, &inner); err != nil {
		log.Printf("[ACK_PARSE_WARN] Shot=%d | MsgID=%s | CliID=%s | HTTPStatus=200 | AckMs=%d | InnerErr=%v | Plain=%q",
			job.shotIdx, job.msgID, job.cliID, ackMS, err, string(plain))
		return
	}
	if inner.ErrorCode != 0 {
		log.Printf("[ACK_ZALO_ERR] Shot=%d | MsgID=%s | CliID=%s | HTTPStatus=200 | AckMs=%d | ErrorCode=%d | Error=%q",
			job.shotIdx, job.msgID, job.cliID, ackMS, inner.ErrorCode, inner.ErrorMessage)
		return
	}
	if job.shotIdx == 0 {
		log.Printf("[ACK_OK] MsgID=%s | CliID=%s | HTTPStatus=200 | AckMs=%d | ZaloMsgID=%s",
			job.msgID, job.cliID, ackMS, inner.Data.MsgID)
	}
}

func (s *RawQuoteSender) decryptAESCBCBase64(b64 string) ([]byte, error) {
	ct, err := base64.StdEncoding.DecodeString(b64)
	if err != nil || len(ct) == 0 || len(ct)%aes.BlockSize != 0 {
		return nil, fmt.Errorf("invalid ciphertext")
	}
	var zeroIV [aes.BlockSize]byte
	plain := make([]byte, len(ct))
	cipher.NewCBCDecrypter(s.aesBlock, zeroIV[:]).CryptBlocks(plain, ct)
	pad := int(plain[len(plain)-1])
	if pad <= 0 || pad > aes.BlockSize || pad > len(plain) {
		return nil, fmt.Errorf("invalid padding")
	}
	return plain[:len(plain)-pad], nil
}

// popIdleConn lấy 1 kết nối ấm từ pool (không block). Trả về nil nếu pool trống.
func (s *RawQuoteSender) popIdleConn() *rawTLSConn {
	select {
	case rc := <-s.idleConns:
		return rc
	default:
		return nil
	}
}

func (s *RawQuoteSender) acquireConn(allowSyncDial bool) (*rawTLSConn, error) {
	if rc := s.popIdleConn(); rc != nil {
		return rc, nil
	}
	if !allowSyncDial {
		return nil, fmt.Errorf("pool rỗng")
	}
	dctx, cancel := context.WithTimeout(context.Background(), syncDialTimeout)
	defer cancel()
	return s.dialConn(dctx)
}

func (s *RawQuoteSender) burstWorkerLoop(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case job := <-s.burstCh:
			if job.batch == nil {
				continue
			}
			_ = s.execBurstShot(job.batch, job.shotIdx)
			job.batch.wg.Done()
		}
	}
}

func (s *RawQuoteSender) execBurstShot(batch *burstBatch, shotIdx int) int64 {
	var firstElapsed int64
	for attempt := 0; attempt <= MaxWriteRetries; attempt++ {
		// Ở lần retry cuối cùng của phát chính, ép dial kết nối mới hoàn toàn để tránh rút nhầm socket cũ còn sót.
		var rc *rawTLSConn
		var aerr error
		if shotIdx == 0 && batch.sentCount.Load() == 0 && attempt == MaxWriteRetries {
			dctx, cancel := context.WithTimeout(context.Background(), syncDialTimeout)
			rc, aerr = s.dialConn(dctx)
			cancel()
		} else {
			allowDial := shotIdx == 0 || batch.sentCount.Load() == 0 || attempt > 0
			rc, aerr = s.acquireConn(allowDial)
		}
		if aerr != nil {
			errCopy := aerr
			batch.errPtr.Store(&errCopy)
			return firstElapsed
		}

		tW := time.Now()
		werr := writeFull(rc.conn, batch.packet)
		elapsed := time.Since(tW).Microseconds()
		if attempt == 0 {
			firstElapsed = elapsed
		}

		if werr == nil {
			batch.sentCount.Add(1)
			s.enqueueDrain(drainJob{
				rc:      rc,
				msgID:   batch.msgID,
				cliID:   batch.cliID,
				shotIdx: shotIdx,
				sentAt:  tW,
			})
			return elapsed
		}

		// Socket lỗi (broken pipe, EOF, reset...): đóng bỏ ngay, nạp bù nền và retry tức thì
		errCopy := werr
		batch.errPtr.Store(&errCopy)
		_ = rc.conn.Close()
		s.scheduleAsyncDial(context.Background())
	}
	return firstElapsed
}

// SendQuoteBurst dựng gói /api/group/quote và bắn ĐỒNG THỜI (song song thực sự) qua worker pool + RawTLSPool,
// tự động retry tức thì tối đa MaxWriteRetries lần nếu socket gặp broken pipe/EOF/reset.
func (s *RawQuoteSender) SendQuoteBurst(order MatchedOrder, replySuffix string, burstCount int) (SendResult, error) {
	if burstCount <= 0 {
		burstCount = DefaultBurstCount
	}
	if burstCount > maxBurstShots {
		burstCount = maxBurstShots
	}

	tBuild := time.Now()
	clientID := tBuild.UnixMilli()
	cliIDStr := strconv.FormatInt(clientID, 10)
	pktPtr, pktLen, err := s.BuildQuotePacket(order, replySuffix, clientID)
	buildUS := time.Since(tBuild).Microseconds()
	if err != nil {
		if pktPtr != nil {
			putPooledBuf(&senderPktBufPool, pktPtr)
		}
		return SendResult{BuildUS: buildUS}, err
	}
	packet := (*pktPtr)[:pktLen]
	defer putPooledBuf(&senderPktBufPool, pktPtr)

	batch := burstBatchPool.Get().(*burstBatch)
	batch.packet = packet
	batch.msgID = order.MsgID
	batch.cliID = cliIDStr
	batch.sentCount.Store(0)
	batch.errPtr.Store(nil)

	// Đẩy ngay các phát bồi (1..burstCount-1) sang worker pool để chạy song song đồng thời với phát chính (0)
	var inlineShots [maxBurstShots]int
	inlineCount := 0
	if burstCount > 1 {
		batch.wg.Add(burstCount - 1)
		for shotIdx := 1; shotIdx < burstCount; shotIdx++ {
			if s.burstCh != nil {
				select {
				case s.burstCh <- burstShotJob{batch: batch, shotIdx: shotIdx}:
					continue
				default:
				}
			}
			inlineShots[inlineCount] = shotIdx
			inlineCount++
		}
	}

	// Thực thi phát #0 ngay trên goroutine hiện tại song song với các worker
	write1US := s.execBurstShot(batch, 0)

	var burstUS int64
	if burstCount > 1 {
		tWait := time.Now()
		for i := 0; i < inlineCount; i++ {
			_ = s.execBurstShot(batch, inlineShots[i])
			batch.wg.Done()
		}
		batch.wg.Wait()
		burstUS = time.Since(tWait).Microseconds()
	}

	sentCount := int(batch.sentCount.Load())
	errPtr := batch.errPtr.Load()
	batch.packet = nil
	batch.msgID = ""
	batch.cliID = ""
	burstBatchPool.Put(batch)

	if sentCount == 0 {
		var lastErr error
		if errPtr != nil {
			lastErr = *errPtr
		}
		return SendResult{
			BuildUS:  buildUS,
			Write1US: write1US,
			BurstUS:  burstUS,
		}, lastErr
	}

	return SendResult{
		SentMsgID: cliIDStr,
		ServerTS:  time.Now().UnixMilli(),
		BuildUS:   buildUS,
		Write1US:  write1US,
		BurstUS:   burstUS,
		BurstSent: sentCount,
	}, nil
}

func (s *RawQuoteSender) enqueueDrain(job drainJob) {
	select {
	case s.drainCh <- job:
	default:
		_ = job.rc.conn.Close()
	}
}

func writeFull(c net.Conn, b []byte) error {
	for len(b) > 0 {
		n, err := c.Write(b)
		if err != nil {
			return err
		}
		b = b[n:]
	}
	return nil
}

// BuildQuotePacket dựng đầy đủ HTTP/1.1 packet (Headers + params=URLEncode(Base64(AES-CBC(payload))))
// sử dụng hoàn toàn pooled buffers, không dùng json.Marshal hay net/http.
func (s *RawQuoteSender) BuildQuotePacket(order MatchedOrder, replySuffix string, clientID int64) (*[]byte, int, error) {
	jsonBufPtr := senderJSONBufPool.Get().(*[]byte)
	jsonBuf := (*jsonBufPtr)[:0]
	jsonBuf = appendQuotePayloadJSON(jsonBuf, order, replySuffix, clientID)

	// PKCS7 padding trực tiếp vào jsonBuf
	padLen := aes.BlockSize - (len(jsonBuf) % aes.BlockSize)
	for i := 0; i < padLen; i++ {
		jsonBuf = append(jsonBuf, byte(padLen))
	}
	*jsonBufPtr = jsonBuf

	ctBufPtr := senderCTBufPool.Get().(*[]byte)
	ctBuf := *ctBufPtr
	if cap(ctBuf) < len(jsonBuf) {
		ctBuf = make([]byte, len(jsonBuf))
	} else {
		ctBuf = ctBuf[:len(jsonBuf)]
	}
	var zeroIV [aes.BlockSize]byte
	cipher.NewCBCEncrypter(s.aesBlock, zeroIV[:]).CryptBlocks(ctBuf, jsonBuf)
	*ctBufPtr = ctBuf
	putPooledBuf(&senderJSONBufPool, jsonBufPtr)

	b64BufPtr := senderB64BufPool.Get().(*[]byte)
	b64Len := base64.StdEncoding.EncodedLen(len(ctBuf))
	b64Buf := *b64BufPtr
	if cap(b64Buf) < b64Len {
		b64Buf = make([]byte, b64Len)
	} else {
		b64Buf = b64Buf[:b64Len]
	}
	base64.StdEncoding.Encode(b64Buf, ctBuf)
	*b64BufPtr = b64Buf
	putPooledBuf(&senderCTBufPool, ctBufPtr)

	bodyBufPtr := senderBodyBufPool.Get().(*[]byte)
	bodyBuf := append((*bodyBufPtr)[:0], "params="...)
	bodyBuf = appendFormEscapedBase64(bodyBuf, b64Buf)
	*bodyBufPtr = bodyBuf
	putPooledBuf(&senderB64BufPool, b64BufPtr)

	pktBufPtr := senderPktBufPool.Get().(*[]byte)
	pkt := append((*pktBufPtr)[:0], s.headerPrefix...)
	pkt = strconv.AppendInt(pkt, int64(len(bodyBuf)), 10)
	pkt = append(pkt, "\r\n\r\n"...)
	pkt = append(pkt, bodyBuf...)
	*pktBufPtr = pkt
	putPooledBuf(&senderBodyBufPool, bodyBufPtr)

	return pktBufPtr, len(pkt), nil
}

func appendQuotePayloadJSON(dst []byte, order MatchedOrder, replySuffix string, clientID int64) []byte {
	if replySuffix == "" {
		replySuffix = "OK"
	}

	dst = append(dst, `{"clientId":`...)
	dst = strconv.AppendInt(dst, clientID, 10)

	dst = append(dst, `,"grid":`...)
	dst = appendJSONString(dst, order.ThreadID)

	// mentionInfo là chuỗi JSON lồng bên trong payload (/api/group/quote)
	if order.DName != "" && order.UIDFrom != "" {
		mentionLen := 1 + utf16Len(order.DName)
		var mentionBuf [192]byte
		mb := append(mentionBuf[:0], `[{"uid":`...)
		mb = appendJSONString(mb, order.UIDFrom)
		mb = append(mb, `,"pos":0,"len":`...)
		mb = strconv.AppendInt(mb, int64(mentionLen), 10)
		mb = append(mb, `,"type":0}]`...)

		dst = append(dst, `,"mentionInfo":`...)
		dst = appendJSONBytesAsString(dst, mb)

		dst = append(dst, `,"message":`...)
		dst = appendJSONMentionMessage(dst, order.DName, replySuffix)
	} else {
		dst = append(dst, `,"mentionInfo":"[]","message":`...)
		dst = appendJSONString(dst, replySuffix)
	}

	dst = append(dst, `,"qmsg":`...)
	dst = appendJSONString(dst, order.Content)

	dst = append(dst, `,"qmsgAttach":"null","qmsgCliId":`...)
	dst = appendJSONString(dst, order.CliMsgID)

	dst = append(dst, `,"qmsgId":`...)
	dst = appendJSONString(dst, order.MsgID)

	dst = append(dst, `,"qmsgOwner":`...)
	dst = appendJSONString(dst, order.UIDFrom)

	dst = append(dst, `,"qmsgTTL":`...)
	dst = strconv.AppendInt(dst, int64(order.TTL), 10)

	dst = append(dst, `,"qmsgTs":`...)
	dst = appendJSONString(dst, order.TSRaw)

	dst = append(dst, `,"qmsgType":`...)
	dst = strconv.AppendInt(dst, int64(mapQuoteMsgType(order.MsgType)), 10)

	dst = append(dst, `,"ttl":0,"visibility":0}`...)
	return dst
}

func mapQuoteMsgType(msgType string) int {
	switch msgType {
	case "webchat", "":
		return 1
	case "chat.voice":
		return 31
	case "chat.photo":
		return 32
	case "chat.sticker":
		return 36
	case "chat.doodle":
		return 37
	case "chat.recommended":
		return 38
	case "chat.gif":
		return 49
	default:
		return 1
	}
}

// utf16Len tính độ dài chuỗi theo UTF-16 code units (chuẩn Zalo mentions cho tên có tiếng Việt / emoji).
func utf16Len(s string) int {
	n := 0
	for _, r := range s {
		n += utf16.RuneLen(r)
	}
	return n
}

func appendJSONMentionMessage(dst []byte, dName, suffix string) []byte {
	dst = append(dst, '"', '@')
	dst = appendJSONEscapedContent(dst, dName)
	dst = append(dst, ' ')
	dst = appendJSONEscapedContent(dst, suffix)
	dst = append(dst, '"')
	return dst
}

func appendJSONString(dst []byte, s string) []byte {
	dst = append(dst, '"')
	dst = appendJSONEscapedContent(dst, s)
	dst = append(dst, '"')
	return dst
}

func appendJSONBytesAsString(dst, src []byte) []byte {
	dst = append(dst, '"')
	for _, b := range src {
		switch b {
		case '"':
			dst = append(dst, `\"`...)
		case '\\':
			dst = append(dst, `\\`...)
		case '\n':
			dst = append(dst, `\n`...)
		case '\r':
			dst = append(dst, `\r`...)
		case '\t':
			dst = append(dst, `\t`...)
		default:
			if b < 0x20 {
				dst = appendHexEscape(dst, b)
			} else {
				dst = append(dst, b)
			}
		}
	}
	dst = append(dst, '"')
	return dst
}

func appendJSONEscapedContent(dst []byte, s string) []byte {
	for i := 0; i < len(s); i++ {
		b := s[i]
		switch b {
		case '"':
			dst = append(dst, `\"`...)
		case '\\':
			dst = append(dst, `\\`...)
		case '\n':
			dst = append(dst, `\n`...)
		case '\r':
			dst = append(dst, `\r`...)
		case '\t':
			dst = append(dst, `\t`...)
		default:
			if b < 0x20 {
				dst = appendHexEscape(dst, b)
			} else {
				dst = append(dst, b)
			}
		}
	}
	return dst
}

const hexDigits = "0123456789abcdef"

func appendHexEscape(dst []byte, b byte) []byte {
	return append(dst, '\\', 'u', '0', '0', hexDigits[b>>4], hexDigits[b&0x0f])
}

func appendFormEscapedBase64(dst, b64 []byte) []byte {
	for _, c := range b64 {
		switch c {
		case '+':
			dst = append(dst, '%', '2', 'B')
		case '/':
			dst = append(dst, '%', '2', 'F')
		case '=':
			dst = append(dst, '%', '3', 'D')
		default:
			dst = append(dst, c)
		}
	}
	return dst
}
