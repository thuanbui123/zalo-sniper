package main

import (
	"bytes"
	"context"
	"crypto/aes"
	"crypto/cipher"
	"encoding/base64"
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/amrakk/zcago/session"
	"github.com/coder/websocket"
	klausgzip "github.com/klauspost/compress/gzip"
)

const (
	wsEncNone      = 0
	wsEncBase64    = 1
	wsEncAESGCM    = 2
	wsEncAESGCMRaw = 3

	wsDialTimeout    = 10 * time.Second
	wsPingTimeout    = 3 * time.Second
	wsMaxReadLimit   = 4 * 1024 * 1024
	wsMinGCMDataLen  = 48
	maxPooledBufCap  = 256 * 1024
	wsDefaultBufCap  = 8192
	wsDefaultGzipCap = 16384
)

var (
	keyKeyBytes      = []byte("key")
	outerEncryptMark = []byte(`"encrypt":`)
	outerDataMark    = []byte(`"data":"`)
	groupMsgsMarker  = []byte(`"groupMsgs":[`)
)

// wsDecodeCtx gom toàn bộ buffer giải mã + klauspost gzip.Reader + bytes.Reader
// vào 1 object duy nhất trong sync.Pool để giảm từ 5 lần Get/Put + closure alloc xuống còn đúng 1 lần (0 alloc).
type wsDecodeCtx struct {
	urlBuf    []byte
	b64Buf    []byte
	plainBuf  []byte
	gunzipBuf []byte
	br        bytes.Reader
	zr        *klausgzip.Reader
}

var wsDecodePool = sync.Pool{
	New: func() any {
		return &wsDecodeCtx{
			urlBuf:    make([]byte, 0, wsDefaultBufCap),
			b64Buf:    make([]byte, 0, wsDefaultBufCap),
			plainBuf:  make([]byte, 0, wsDefaultBufCap),
			gunzipBuf: make([]byte, 0, wsDefaultGzipCap),
			zr:        new(klausgzip.Reader),
		}
	},
}

func releaseWSDecodeCtx(c *wsDecodeCtx) {
	if c == nil {
		return
	}
	if cap(c.urlBuf) > maxPooledBufCap {
		c.urlBuf = make([]byte, 0, wsDefaultBufCap)
	} else {
		c.urlBuf = c.urlBuf[:0]
	}
	if cap(c.b64Buf) > maxPooledBufCap {
		c.b64Buf = make([]byte, 0, wsDefaultBufCap)
	} else {
		c.b64Buf = c.b64Buf[:0]
	}
	if cap(c.plainBuf) > maxPooledBufCap {
		c.plainBuf = make([]byte, 0, wsDefaultBufCap)
	} else {
		c.plainBuf = c.plainBuf[:0]
	}
	if cap(c.gunzipBuf) > maxPooledBufCap {
		c.gunzipBuf = make([]byte, 0, wsDefaultGzipCap)
	} else {
		c.gunzipBuf = c.gunzipBuf[:0]
	}
	wsDecodePool.Put(c)
}

type RawWSListener struct {
	scoutID string
	sc      session.Context
	wsURL   string
	aeadPtr atomic.Pointer[cipher.AEAD]
}

func NewRawWSListener(scoutID string, sc session.Context) (*RawWSListener, error) {
	urls := sc.ZPWWebsocket()
	if len(urls) == 0 || urls[0] == "" {
		return nil, fmt.Errorf("không có ZPWWebsocket URL cho %s", scoutID)
	}
	return &RawWSListener{
		scoutID: scoutID,
		sc:      sc,
		wsURL:   urls[0],
	}, nil
}

func buildNoDelayWSHTTPClient(sc session.Context) *http.Client {
	dialer := &net.Dialer{
		Timeout:   wsDialTimeout,
		KeepAlive: tcpKeepAliveProbe,
	}
	noDelayDial := func(ctx context.Context, network, addr string) (net.Conn, error) {
		conn, err := dialer.DialContext(ctx, network, addr)
		if err != nil {
			return nil, err
		}
		if tc, ok := conn.(*net.TCPConn); ok {
			_ = tc.SetNoDelay(true)
			_ = tc.SetKeepAlive(true)
			_ = tc.SetKeepAlivePeriod(tcpKeepAliveProbe)
		}
		return conn, nil
	}

	var baseTransport *http.Transport
	if mc, ok := sc.(session.MutableContext); ok && mc.Client() != nil {
		if tr, ok := mc.Client().Transport.(*http.Transport); ok && tr != nil {
			baseTransport = tr.Clone()
		}
	}
	if baseTransport == nil {
		baseTransport = &http.Transport{
			ForceAttemptHTTP2: false,
		}
	}
	// Giữ Proxy từ session nếu có, nhưng luôn ép DialContext bật TCP_NODELAY
	if baseTransport.Proxy == nil {
		if mc, ok := sc.(session.MutableContext); ok {
			baseTransport.Proxy = mc.Proxy()
		}
	}
	baseTransport.DialContext = noDelayDial

	return &http.Client{
		Jar:       sc.CookieJar(),
		Transport: baseTransport,
	}
}

func (r *RawWSListener) Run(ctx context.Context, onRawEvent func(RawGroupEvent)) error {
	dialURL, host, err := buildZaloWSURL(r.sc, r.wsURL)
	if err != nil {
		return err
	}

	h := make(http.Header, 8)
	h.Set("Accept-Encoding", "gzip, deflate, br, zstd")
	h.Set("Accept-Language", "en-US,en;q=0.9")
	h.Set("Cache-Control", "no-cache")
	h.Set("Host", host)
	h.Set("Origin", "https://chat.zalo.me")
	h.Set("Pragma", "no-cache")
	h.Set("User-Agent", r.sc.UserAgent())

	httpClient := buildNoDelayWSHTTPClient(r.sc)

	dialCtx, cancelDial := context.WithTimeout(ctx, wsDialTimeout)
	conn, _, err := websocket.Dial(dialCtx, dialURL, &websocket.DialOptions{
		HTTPHeader: h,
		HTTPClient: httpClient,
	})
	cancelDial()
	if err != nil {
		return fmt.Errorf("websocket dial thất bại: %w", err)
	}
	conn.SetReadLimit(wsMaxReadLimit)

	connCtx, cancelConn := context.WithCancel(ctx)
	defer cancelConn()
	defer conn.CloseNow()

	var pingOnce sync.Once
	for {
		typ, frame, err := conn.Read(connCtx)
		if err != nil {
			return err
		}
		if typ != websocket.MessageBinary || len(frame) < 4 {
			continue
		}

		// Kiểm tra ngay 4-byte header TRƯỚC KHI giải mã bất kỳ thứ gì
		ver := frame[0]
		cmd := binary.LittleEndian.Uint16(frame[1:3])
		sub := frame[3]

		// Hot path: chỉ 1_521_0 (tin nhắn nhóm) mới đi qua đường giải mã tốc độ cao
		if ver == 1 && cmd == 521 && sub == 0 {
			t0 := time.Now()
			r.handleRawGroupFrame(frame[4:], t0, onRawEvent)
			continue
		}

		// Handshake lấy CipherKey (1_1_1) và bật ping giữ kết nối (1_2_1)
		if ver == 1 && cmd == 1 && sub == 1 {
			if err := r.installCipherKey(frame[4:]); err == nil {
				pingOnce.Do(func() {
					interval := r.sc.WSPingInterval()
					if interval > 0 {
						go runWSPingLoop(connCtx, conn, interval)
					}
				})
			}
			continue
		}

		// Phiên bị mở ở nơi khác (1_3000_0)
		if ver == 1 && cmd == 3000 && sub == 0 {
			return fmt.Errorf("kết nối trùng (Zalo 1_3000_0)")
		}
	}
}

func (r *RawWSListener) installCipherKey(outerJSON []byte) error {
	var keyB64 []byte
	scanTopLevelJSONObject(outerJSON, func(k, v []byte, isStr bool) bool {
		if isStr && bytes.Equal(k, keyKeyBytes) {
			keyB64 = v
			return false
		}
		return true
	})
	if len(keyB64) == 0 {
		return fmt.Errorf("thiếu cipher key")
	}
	keyBytes, err := base64.StdEncoding.DecodeString(string(keyB64))
	if err != nil {
		return err
	}
	aead, err := newZaloAESGCM(keyBytes)
	if err != nil {
		return err
	}
	r.aeadPtr.Store(&aead)
	return nil
}

func newZaloAESGCM(keyBytes []byte) (cipher.AEAD, error) {
	block, err := aes.NewCipher(keyBytes)
	if err != nil {
		return nil, err
	}
	return cipher.NewGCMWithNonceSize(block, 16)
}

func (r *RawWSListener) handleRawGroupFrame(outerJSON []byte, t0 time.Time, onRawEvent func(RawGroupEvent)) {
	aeadPtr := r.aeadPtr.Load()
	var aead cipher.AEAD
	if aeadPtr != nil {
		aead = *aeadPtr
	}

	jsonBytes, dctx, err := decodeGroupFramePayload(outerJSON, aead)
	if err != nil || len(jsonBytes) == 0 {
		releaseWSDecodeCtx(dctx)
		return
	}

	decodeUS := time.Since(t0).Microseconds()

	forEachGroupMsgJSON(jsonBytes, func(msgObj []byte) {
		onRawEvent(RawGroupEvent{
			ScoutID:    r.scoutID,
			RawJSON:    msgObj,
			DecodeUS:   decodeUS,
			DetectedAt: t0,
		})
	})

	releaseWSDecodeCtx(dctx)
}

// extractOuterWSFields dùng SIMD bytes.Index / bytes.IndexByte để rút "encrypt" và "data"
// thay cho vòng lặp từng byte qua hàng KB chuỗi Base64.
func extractOuterWSFields(outerJSON []byte) (encType uint, rawData []byte) {
	if idx := bytes.Index(outerJSON, outerEncryptMark); idx >= 0 {
		pos := idx + len(outerEncryptMark)
		for pos < len(outerJSON) && outerJSON[pos] == ' ' {
			pos++
		}
		if pos < len(outerJSON) && outerJSON[pos] >= '0' && outerJSON[pos] <= '3' {
			encType = uint(outerJSON[pos] - '0')
		}
	}

	if dIdx := bytes.Index(outerJSON, outerDataMark); dIdx >= 0 {
		start := dIdx + len(outerDataMark)
		end := findClosingQuoteSIMD(outerJSON, start)
		if end > start {
			rawData = outerJSON[start:end]
		}
		return encType, rawData
	}

	// Fallback nếu server format JSON có khoảng trắng sau dấu ':'
	scanTopLevelJSONObject(outerJSON, func(k, v []byte, isStr bool) bool {
		if !isStr && bytes.Equal(k, []byte("encrypt")) {
			if len(v) == 1 && v[0] >= '0' && v[0] <= '3' {
				encType = uint(v[0] - '0')
			}
			return true
		}
		if isStr && bytes.Equal(k, []byte("data")) {
			rawData = v
			return true
		}
		return true
	})
	return encType, rawData
}

// decodeGroupFramePayload giải mã Outer JSON -> (URL unescape) -> Base64 -> AES-GCM -> klauspost Gunzip
// hoàn toàn không dùng encoding/json.Unmarshal, chỉ lấy đúng 1 object từ sync.Pool (không closure alloc).
func decodeGroupFramePayload(outerJSON []byte, aead cipher.AEAD) (plainJSON []byte, dctx *wsDecodeCtx, err error) {
	encType, rawData := extractOuterWSFields(outerJSON)
	if len(rawData) == 0 {
		return nil, nil, fmt.Errorf("empty data")
	}

	if encType == wsEncNone {
		if bytes.IndexByte(rawData, '\\') >= 0 {
			dctx = wsDecodePool.Get().(*wsDecodeCtx)
			dctx.plainBuf = unescapeJSONBytes(dctx.plainBuf[:0], rawData)
			return dctx.plainBuf, dctx, nil
		}
		return rawData, nil, nil
	}

	dctx = wsDecodePool.Get().(*wsDecodeCtx)

	b64Src := rawData
	if encType != wsEncBase64 && bytes.IndexByte(rawData, '%') >= 0 {
		dctx.urlBuf = unescapeURLPathInto(dctx.urlBuf[:0], rawData)
		b64Src = dctx.urlBuf
	}

	needB64 := base64.StdEncoding.DecodedLen(len(b64Src))
	if cap(dctx.b64Buf) < needB64 {
		dctx.b64Buf = make([]byte, needB64)
	} else {
		dctx.b64Buf = dctx.b64Buf[:needB64]
	}

	nB64, err := base64.StdEncoding.Decode(dctx.b64Buf, b64Src)
	if err != nil {
		releaseWSDecodeCtx(dctx)
		return nil, nil, err
	}
	decoded := dctx.b64Buf[:nB64]

	if encType == wsEncBase64 {
		return decoded, dctx, nil
	}

	if aead == nil || len(decoded) < wsMinGCMDataLen {
		releaseWSDecodeCtx(dctx)
		return nil, nil, fmt.Errorf("cipher key chưa sẵn sàng hoặc dữ liệu quá ngắn")
	}

	iv := decoded[0:16]
	aad := decoded[16:32]
	ct := decoded[32:]
	plain, err := aead.Open(dctx.plainBuf[:0], iv, ct, aad)
	if err != nil {
		releaseWSDecodeCtx(dctx)
		return nil, nil, err
	}
	dctx.plainBuf = plain

	if encType == wsEncAESGCMRaw {
		return plain, dctx, nil
	}

	dctx.br.Reset(plain)
	if err := dctx.zr.Reset(&dctx.br); err != nil {
		releaseWSDecodeCtx(dctx)
		return nil, nil, err
	}
	dctx.zr.Multistream(false)

	outBuf, readErr := readAllIntoPool(dctx.gunzipBuf[:0], dctx.zr)
	_ = dctx.zr.Close()
	dctx.gunzipBuf = outBuf
	if readErr != nil {
		releaseWSDecodeCtx(dctx)
		return nil, nil, readErr
	}

	return outBuf, dctx, nil
}

func readAllIntoPool(dst []byte, r io.Reader) ([]byte, error) {
	for {
		if len(dst) == cap(dst) {
			newCap := cap(dst) * 2
			if newCap == 0 {
				newCap = wsDefaultGzipCap
			}
			grown := make([]byte, len(dst), newCap)
			copy(grown, dst)
			dst = grown
		}
		n, err := r.Read(dst[len(dst):cap(dst)])
		dst = dst[:len(dst)+n]
		if err != nil {
			if err == io.EOF {
				return dst, nil
			}
			return dst, err
		}
	}
}

func putPooledBuf(pool *sync.Pool, ptr *[]byte) {
	if cap(*ptr) <= maxPooledBufCap {
		*ptr = (*ptr)[:0]
		pool.Put(ptr)
	}
}

func unescapeURLPathInto(dst, src []byte) []byte {
	i := 0
	n := len(src)
	for i < n {
		rel := bytes.IndexByte(src[i:], '%')
		if rel < 0 {
			return append(dst, src[i:]...)
		}
		if rel > 0 {
			dst = append(dst, src[i:i+rel]...)
			i += rel
		}
		if i+2 < n {
			hi, ok1 := hexVal(src[i+1])
			lo, ok2 := hexVal(src[i+2])
			if ok1 && ok2 {
				dst = append(dst, (hi<<4)|lo)
				i += 3
				continue
			}
		}
		dst = append(dst, src[i])
		i++
	}
	return dst
}

func unescapeJSONBytes(dst, raw []byte) []byte {
	var tmp [1024]byte
	for i := 0; i < len(raw); {
		end := i + len(tmp)
		if end > len(raw) {
			end = len(raw)
		}
		chunk := unescapeJSONStringStack(&tmp, raw[i:end])
		dst = append(dst, chunk...)
		i = end
	}
	return dst
}

func hexVal(c byte) (byte, bool) {
	switch {
	case c >= '0' && c <= '9':
		return c - '0', true
	case c >= 'a' && c <= 'f':
		return c - 'a' + 10, true
	case c >= 'A' && c <= 'F':
		return c - 'A' + 10, true
	default:
		return 0, false
	}
}

// forEachGroupMsgJSON duyệt từng object trong mảng "groupMsgs":[{...}, ...] dùng SIMD nhảy qua chuỗi.
func forEachGroupMsgJSON(data []byte, fn func(msgObj []byte)) {
	idx := bytes.Index(data, groupMsgsMarker)
	if idx < 0 {
		if len(data) > 0 && data[0] == '{' {
			fn(data)
		}
		return
	}

	i := idx + len(groupMsgsMarker)
	n := len(data)

	for i < n {
		for i < n && (data[i] == ' ' || data[i] == '\t' || data[i] == '\r' || data[i] == '\n' || data[i] == ',') {
			i++
		}
		if i >= n || data[i] == ']' {
			return
		}
		if data[i] != '{' {
			i++
			continue
		}

		objStart := i
		depth := 1
		i++
		for i < n && depth > 0 {
			switch data[i] {
			case '"':
				end := findClosingQuoteSIMD(data, i+1)
				if end < 0 {
					return
				}
				i = end + 1
			case '{':
				depth++
				i++
			case '}':
				depth--
				i++
			default:
				i++
			}
		}
		if depth == 0 {
			fn(data[objStart:i])
		}
	}
}

func findClosingQuoteSIMD(b []byte, start int) int {
	i := start
	for i < len(b) {
		rel := bytes.IndexByte(b[i:], '"')
		if rel < 0 {
			return -1
		}
		end := i + rel
		bs := 0
		for k := end - 1; k >= start && b[k] == '\\'; k-- {
			bs++
		}
		if bs%2 == 0 {
			return end
		}
		i = end + 1
	}
	return -1
}

func buildZaloWSURL(sc session.Context, baseWS string) (string, string, error) {
	u, err := url.Parse(baseWS)
	if err != nil {
		return "", "", err
	}
	q := u.Query()
	q.Set("t", strconv.FormatInt(time.Now().UnixMilli(), 10))
	if !q.Has("zpw_ver") {
		q.Set("zpw_ver", strconv.FormatUint(uint64(sc.APIVersion()), 10))
	}
	if !q.Has("zpw_type") {
		q.Set("zpw_type", strconv.FormatUint(uint64(sc.APIType()), 10))
	}
	u.RawQuery = q.Encode()
	return u.String(), u.Host, nil
}

func runWSPingLoop(ctx context.Context, conn *websocket.Conn, interval time.Duration) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	sendPing := func() {
		var buf [64]byte
		buf[0] = 1
		binary.LittleEndian.PutUint16(buf[1:3], 2)
		buf[3] = 1
		body := append(buf[:4], `{"eventId":`...)
		body = strconv.AppendInt(body, time.Now().UnixMilli(), 10)
		body = append(body, '}')

		wctx, cancel := context.WithTimeout(ctx, wsPingTimeout)
		_ = conn.Write(wctx, websocket.MessageBinary, body)
		cancel()
	}

	sendPing()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			sendPing()
		}
	}
}
