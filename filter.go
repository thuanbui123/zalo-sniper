package main

import (
	"bytes"
	"strconv"
	"strings"
	"sync/atomic"
	"unicode"
	"unicode/utf8"
)

var (
	quoteKeyBytes    = []byte(`"quote":`)
	undoTypeBytes    = []byte(`"chat.undo"`)
	selfUIDBytes     = []byte("0")
	keyQuoteField    = []byte("quote")
	keyIDToField     = []byte("idTo")
	keyUIDFromField  = []byte("uidFrom")
	keyContentField  = []byte("content")
	keyMsgIDField    = []byte("msgId")
	keyCliMsgIDField = []byte("cliMsgId")
	keyMsgTypeField  = []byte("msgType")
	keyDNameField    = []byte("dName")
	keyTSField          = []byte("ts")
	keyTTLField         = []byte("ttl")
	keyGlobalMsgIDField = []byte("globalMsgId")
	chatUndoBytes       = []byte("chat.undo")
)

// asciiFoldTable ánh xạ nhanh 128 byte ASCII (chữ hoa -> thường, whitespace -> ' ').
var asciiFoldTable [128]byte

func init() {
	for i := 0; i < 128; i++ {
		asciiFoldTable[i] = byte(i)
	}
	for b := byte('A'); b <= 'Z'; b++ {
		asciiFoldTable[b] = b + 32
	}
	asciiFoldTable[' '] = ' '
	asciiFoldTable['\t'] = ' '
	asciiFoldTable['\n'] = ' '
	asciiFoldTable['\r'] = ' '
}

var acceptancePrefixesASCII = [][]byte{
	[]byte("ok "),
	[]byte("ok,"),
	[]byte("ok."),
	[]byte("ok:"),
	[]byte("oke "),
	[]byte("oke,"),
	[]byte("okie "),
	[]byte("okay "),
	[]byte("nhan "),
	[]byte("chot "),
	[]byte("lay "),
	[]byte("e nhan "),
	[]byte("em nhan "),
	[]byte("e xin "),
	[]byte("em xin "),
	[]byte("xin don"),
	[]byte("da nhan "),
	[]byte("da chot "),
}

type compiledASCIIKeyword struct {
	text         []byte
	needBoundary bool
}

type filterSnapshot struct {
	targetThreadID    []byte
	workerUID         []byte
	minOrderChars     int
	keywords          []compiledASCIIKeyword
	vehicleKeywords   []compiledASCIIKeyword
	tripKeywords      []compiledASCIIKeyword
	excludeKeywords   []compiledASCIIKeyword
	blockedSenderUIDs map[string]struct{}
	watchReplyNames   [][]byte
}

type OrderFilter struct {
	snap atomic.Pointer[filterSnapshot]
}

func NewOrderFilter(cfg AppConfig) *OrderFilter {
	f := &OrderFilter{}
	f.Reload(cfg)
	return f
}

// Reload biên dịch sẵn toàn bộ từ khóa về ASCII không dấu, lock-free cho luồng nóng.
func (f *OrderFilter) Reload(cfg AppConfig) {
	minChars := cfg.MinOrderChars
	if minChars <= 0 {
		minChars = DefaultMinOrderChars
	}

	blocked := make(map[string]struct{}, len(cfg.BlockedSenderUIDs))
	for _, uid := range cfg.BlockedSenderUIDs {
		uid = strings.TrimSpace(uid)
		if uid != "" {
			blocked[uid] = struct{}{}
		}
	}

	snap := &filterSnapshot{
		targetThreadID:    []byte(strings.TrimSpace(cfg.TargetThreadID)),
		workerUID:         []byte(strings.TrimSpace(cfg.Worker.UID)),
		minOrderChars:     minChars,
		keywords:          compileASCIIKeywords(cfg.Keywords),
		vehicleKeywords:   compileASCIIKeywords(cfg.VehicleKeywords),
		tripKeywords:      compileASCIIKeywords(cfg.TripKeywords),
		excludeKeywords:   compileASCIIKeywords(cfg.ExcludeKeywords),
		blockedSenderUIDs: blocked,
		watchReplyNames:   compilePlainASCIINames(cfg.WatchReplyNames),
	}
	f.snap.Store(snap)
}

func compilePlainASCIINames(items []string) [][]byte {
	out := make([][]byte, 0, len(items))
	var stackBuf [512]byte
	for _, raw := range items {
		n := foldASCIISinglePass(&stackBuf, []byte(raw))
		if n == 0 {
			continue
		}
		name := make([]byte, n)
		copy(name, stackBuf[:n])
		out = append(out, name)
	}
	return out
}

func compileASCIIKeywords(items []string) []compiledASCIIKeyword {
	out := make([]compiledASCIIKeyword, 0, len(items))
	var stackBuf [512]byte
	for _, raw := range items {
		n := foldASCIISinglePass(&stackBuf, []byte(raw))
		if n == 0 {
			continue
		}
		kw := make([]byte, n)
		copy(kw, stackBuf[:n])
		out = append(out, compiledASCIIKeyword{
			text:         kw,
			needBoundary: n <= 3,
		})
	}
	return out
}

// MatchRaw thực hiện toàn bộ Chặng 2 (0 heap alloc khi drop):
// 1. Quét nhanh bytes.Contains("quote":) trước khi trích content
// 2. Quét 1 lượt duy nhất (SIMD bytes.IndexByte) lấy cả trường nóng + metadata slice (không json.Unmarshal)
// 3. Single-pass ASCII folding vào stack buffer [512]byte
// 4. Chỉ khi khớp đơn mới cấp phát string cho metadata và tra map[uid]name.
func (f *OrderFilter) MatchRaw(rawObj []byte, uidNameCache map[string]string) (MatchedOrder, bool) {
	s := f.snap.Load()
	if s == nil || len(rawObj) == 0 {
		return MatchedOrder{}, false
	}

	// 1. Quét nhanh bytes.Contains trên raw JSON xem có trường "quote" hợp lệ không -> có là drop ngay
	if bytes.Contains(rawObj, quoteKeyBytes) && hasTopLevelQuote(rawObj) {
		return MatchedOrder{}, false
	}

	// 2. Quét 1 lượt duy nhất bằng SIMD string-skipping (không quét lại lần 2 khi khớp)
	fields, ok := scanGroupMsgOnce(rawObj)
	if !ok || !fields.contentIsStr || len(fields.rawContent) == 0 {
		return MatchedOrder{}, false
	}
	if len(s.targetThreadID) > 0 && !bytes.Equal(fields.idTo, s.targetThreadID) {
		return MatchedOrder{}, false
	}
	if bytes.Equal(fields.uidFrom, selfUIDBytes) || (len(s.workerUID) > 0 && bytes.Equal(fields.uidFrom, s.workerUID)) {
		return MatchedOrder{}, false
	}
	if len(s.blockedSenderUIDs) > 0 {
		if _, blocked := s.blockedSenderUIDs[string(fields.uidFrom)]; blocked {
			return MatchedOrder{}, false
		}
	}

	// 3. Unescape (nếu có '\') + Single-Pass ASCII Folding vào stack buffer [512]byte (0 heap alloc)
	var unescBuf [1024]byte
	contentBytes := fields.rawContent
	if bytes.IndexByte(fields.rawContent, '\\') >= 0 {
		contentBytes = unescapeJSONStringStack(&unescBuf, fields.rawContent)
	}

	var foldedBuf [512]byte
	n := foldASCIISinglePass(&foldedBuf, contentBytes)
	if !matchFoldedWithSnap(s, foldedBuf[:n]) {
		return MatchedOrder{}, false
	}

	// 4. Chỉ khi KHỚP ĐƠN mới chuyển các slice đã bắt được sang string + tra cache map[uid]name
	return buildMatchedOrderFromFields(fields, contentBytes, uidNameCache), true
}

// MatchWatchedReply kiểm tra xem tin nhắn trong nhóm có phải từ các nick cần theo dõi
// (Hoàng Phong Car, Minh Phạm, Nguyễn Lợi) hay không để ghi nhận ts (ms) phục vụ đối chiếu độ trễ.
func (f *OrderFilter) MatchWatchedReply(rawObj []byte, uidNameCache map[string]string) (WatchedReplyInfo, bool) {
	s := f.snap.Load()
	if s == nil || len(s.watchReplyNames) == 0 || len(rawObj) == 0 {
		return WatchedReplyInfo{}, false
	}
	if bytes.Contains(rawObj, undoTypeBytes) {
		return WatchedReplyInfo{}, false
	}

	var idTo, uidFrom, dNameRaw, tsRaw, msgIDRaw, contentRaw, quoteRaw []byte
	var contentIsStr bool

	scanTopLevelJSONObject(rawObj, func(key, val []byte, isStr bool) bool {
		switch len(key) {
		case 2:
			if bytes.Equal(key, keyTSField) {
				tsRaw = val
			}
		case 4:
			if bytes.Equal(key, keyIDToField) && isStr {
				idTo = val
			}
		case 5:
			if bytes.Equal(key, keyMsgIDField) && isStr {
				msgIDRaw = val
			} else if bytes.Equal(key, keyDNameField) && isStr {
				dNameRaw = val
			} else if bytes.Equal(key, keyQuoteField) && !isStr && len(val) > 0 && val[0] == '{' {
				quoteRaw = val
			}
		case 7:
			if bytes.Equal(key, keyUIDFromField) && isStr {
				uidFrom = val
			} else if bytes.Equal(key, keyContentField) {
				contentRaw = val
				contentIsStr = isStr
			}
		}
		return true
	})

	if len(s.targetThreadID) > 0 && !bytes.Equal(idTo, s.targetThreadID) {
		return WatchedReplyInfo{}, false
	}

	var nameBuf [512]byte
	var senderNameBytes []byte
	var dNameUnesc [1024]byte
	if len(dNameRaw) > 0 {
		if bytes.IndexByte(dNameRaw, '\\') >= 0 {
			senderNameBytes = unescapeJSONStringStack(&dNameUnesc, dNameRaw)
		} else {
			senderNameBytes = dNameRaw
		}
	} else if uidNameCache != nil && len(uidFrom) > 0 {
		if cached := uidNameCache[string(uidFrom)]; cached != "" {
			senderNameBytes = []byte(cached)
		}
	}
	if len(senderNameBytes) == 0 {
		return WatchedReplyInfo{}, false
	}

	foldedLen := foldASCIISinglePass(&nameBuf, senderNameBytes)
	foldedName := nameBuf[:foldedLen]
	matchedWatch := false
	for _, target := range s.watchReplyNames {
		if bytes.Contains(foldedName, target) {
			matchedWatch = true
			break
		}
	}
	if !matchedWatch {
		return WatchedReplyInfo{}, false
	}

	tsStr := string(tsRaw)
	serverTS, _ := strconv.ParseInt(tsStr, 10, 64)

	var contentStr string
	if contentIsStr {
		contentStr = decodeJSONStringValue(contentRaw)
	}

	info := WatchedReplyInfo{
		SenderName: string(senderNameBytes),
		MsgID:      string(msgIDRaw),
		TSRaw:      tsStr,
		ServerTS:   serverTS,
		HasQuote:   len(quoteRaw) > 0,
		Content:    contentStr,
	}

	if len(quoteRaw) > 0 {
		var qTSRaw, qMsgIDRaw []byte
		scanTopLevelJSONObject(quoteRaw, func(key, val []byte, isStr bool) bool {
			if bytes.Equal(key, keyTSField) {
				qTSRaw = val
			} else if bytes.Equal(key, keyGlobalMsgIDField) {
				qMsgIDRaw = val
			}
			return true
		})
		info.QuoteTSRaw = string(qTSRaw)
		info.QuoteTS, _ = strconv.ParseInt(info.QuoteTSRaw, 10, 64)
		info.QuoteMsgID = string(qMsgIDRaw)
	}

	return info, true
}

// MatchContent kiểm tra trực tiếp trên nội dung thô (dùng cho test & MockAdapter, 0 heap alloc).
func (f *OrderFilter) MatchContent(threadID, uidFrom string, hasQuote bool, rawContent []byte) bool {
	s := f.snap.Load()
	if s == nil || hasQuote || len(rawContent) == 0 {
		return false
	}
	if len(s.targetThreadID) > 0 && threadID != string(s.targetThreadID) {
		return false
	}
	if uidFrom == "0" || (len(s.workerUID) > 0 && uidFrom == string(s.workerUID)) {
		return false
	}
	if _, blocked := s.blockedSenderUIDs[uidFrom]; blocked {
		return false
	}

	var foldedBuf [512]byte
	n := foldASCIISinglePass(&foldedBuf, rawContent)
	return matchFoldedWithSnap(s, foldedBuf[:n])
}

func matchFoldedWithSnap(s *filterSnapshot, folded []byte) bool {
	if len(folded) < s.minOrderChars {
		return false
	}
	if isCompetitorAcceptanceASCII(folded) {
		return false
	}
	if len(s.excludeKeywords) > 0 && containsAnyASCII(folded, s.excludeKeywords) {
		return false
	}
	if len(s.keywords) > 0 {
		return containsAnyASCII(folded, s.keywords)
	}
	return containsAnyASCII(folded, s.vehicleKeywords) && containsAnyASCII(folded, s.tripKeywords)
}

func isCompetitorAcceptanceASCII(folded []byte) bool {
	// Lọc nhanh ký tự không phải chữ/số ở đầu câu
	start := 0
	for start < len(folded) && !isASCIIWordChar(folded[start]) {
		start++
	}
	if start >= len(folded) {
		return false
	}
	trimmed := folded[start:]
	for _, p := range acceptancePrefixesASCII {
		if bytes.HasPrefix(trimmed, p) {
			return true
		}
	}
	return false
}

func containsAnyASCII(haystack []byte, keywords []compiledASCIIKeyword) bool {
	for i := range keywords {
		kw := keywords[i]
		if !kw.needBoundary {
			if bytes.Contains(haystack, kw.text) {
				return true
			}
			continue
		}
		if containsWithASCIIWordBoundary(haystack, kw.text) {
			return true
		}
	}
	return false
}

func containsWithASCIIWordBoundary(haystack, kw []byte) bool {
	offset := 0
	kwLen := len(kw)
	for {
		idx := bytes.Index(haystack[offset:], kw)
		if idx < 0 {
			return false
		}
		start := offset + idx
		end := start + kwLen

		leftOK := start == 0 || !isASCIIWordChar(haystack[start-1])
		rightOK := end == len(haystack) || !isASCIIWordChar(haystack[end])
		if leftOK && rightOK {
			return true
		}
		offset = start + 1
	}
}

func isASCIIWordChar(b byte) bool {
	return (b >= 'a' && b <= 'z') || (b >= '0' && b <= '9')
}

// foldASCIISinglePass chuyển toàn bộ tiếng Việt (cả NFC & NFD U+0300..U+036F) + hoa -> thường
// và gộp khoảng trắng thành 1 dấu cách, ghi thẳng vào stack buffer cố định [512]byte (0-alloc).
func foldASCIISinglePass(dst *[512]byte, src []byte) int {
	out := 0
	n := len(src)
	i := 0
	lastSpace := true // true lúc đầu để tự động bỏ khoảng trắng đầu

	for i < n && out < len(dst) {
		b := src[i]
		if b < 0x80 {
			i++
			mapped := asciiFoldTable[b]
			if mapped == ' ' {
				if !lastSpace {
					dst[out] = ' '
					out++
					lastSpace = true
				}
				continue
			}
			dst[out] = mapped
			out++
			lastSpace = false
			continue
		}

		r, size := utf8.DecodeRune(src[i:])
		i += size

		// Bỏ qua combining diacritical marks (Unicode NFD) mà không cần package norm
		if r >= 0x0300 && r <= 0x036F {
			continue
		}

		if folded, ok := foldVietnameseRune(r); ok {
			dst[out] = folded
			out++
			lastSpace = false
			continue
		}

		if unicode.IsSpace(r) {
			if !lastSpace {
				dst[out] = ' '
				out++
				lastSpace = true
			}
			continue
		}

		lr := unicode.ToLower(r)
		if lr < 0x80 {
			dst[out] = byte(lr)
			out++
			lastSpace = false
		} else if out+utf8.RuneLen(lr) <= len(dst) {
			out += utf8.EncodeRune(dst[out:], lr)
			lastSpace = false
		}
	}

	if out > 0 && dst[out-1] == ' ' {
		out--
	}
	return out
}

func foldVietnameseRune(r rune) (byte, bool) {
	switch r {
	case 'à', 'á', 'ả', 'ã', 'ạ', 'ă', 'ằ', 'ắ', 'ẳ', 'ẵ', 'ặ', 'â', 'ầ', 'ấ', 'ẩ', 'ẫ', 'ậ',
		'À', 'Á', 'Ả', 'Ã', 'Ạ', 'Ă', 'Ằ', 'Ắ', 'Ẳ', 'Ẵ', 'Ặ', 'Â', 'Ầ', 'Ấ', 'Ẩ', 'Ẫ', 'Ậ':
		return 'a', true
	case 'đ', 'Đ':
		return 'd', true
	case 'è', 'é', 'ẻ', 'ẽ', 'ẹ', 'ê', 'ề', 'ế', 'ể', 'ễ', 'ệ',
		'È', 'É', 'Ẻ', 'Ẽ', 'Ẹ', 'Ê', 'Ề', 'Ế', 'Ể', 'Ễ', 'Ệ':
		return 'e', true
	case 'ì', 'í', 'ỉ', 'ĩ', 'ị',
		'Ì', 'Í', 'Ỉ', 'Ĩ', 'Ị':
		return 'i', true
	case 'ò', 'ó', 'ỏ', 'õ', 'ọ', 'ô', 'ồ', 'ố', 'ổ', 'ỗ', 'ộ', 'ơ', 'ờ', 'ớ', 'ở', 'ỡ', 'ợ',
		'Ò', 'Ó', 'Ỏ', 'Õ', 'Ọ', 'Ô', 'Ồ', 'Ố', 'Ổ', 'Ỗ', 'Ộ', 'Ơ', 'Ờ', 'Ớ', 'Ở', 'Ỡ', 'Ợ':
		return 'o', true
	case 'ù', 'ú', 'ủ', 'ũ', 'ụ', 'ư', 'ừ', 'ứ', 'ử', 'ữ', 'ự',
		'Ù', 'Ú', 'Ủ', 'Ũ', 'Ụ', 'Ư', 'Ừ', 'Ứ', 'Ử', 'Ữ', 'Ự':
		return 'u', true
	case 'ỳ', 'ý', 'ỷ', 'ỹ', 'ỵ',
		'Ỳ', 'Ý', 'Ỷ', 'Ỹ', 'Ỵ':
		return 'y', true
	default:
		return 0, false
	}
}

// -----------------------------------------------------------------------------
// Zero-Alloc Raw JSON Byte Scanners (Không dùng encoding/json.Unmarshal)
// -----------------------------------------------------------------------------

// hasTopLevelQuote kiểm tra chắc chắn "quote" là key cấp 1 có giá trị hợp lệ (không phải null).
func hasTopLevelQuote(rawObj []byte) bool {
	found := false
	scanTopLevelJSONObject(rawObj, func(key, val []byte, isStr bool) bool {
		if bytes.Equal(key, keyQuoteField) {
			if !isStr && len(val) > 0 && val[0] == '{' {
				found = true
			}
			return false
		}
		return true
	})
	return found
}

type rawGroupFields struct {
	idTo         []byte
	uidFrom      []byte
	rawContent   []byte
	contentIsStr bool
	msgIDRaw     []byte
	cliMsgIDRaw  []byte
	msgTypeRaw   []byte
	dNameRaw     []byte
	tsRaw        []byte
	ttlRaw       []byte
}

// scanGroupMsgOnce quét 1 lượt duy nhất toàn bộ trường nóng và metadata (0 heap alloc),
// thoát ngay lập tức nếu gặp chat.undo.
func scanGroupMsgOnce(rawObj []byte) (rawGroupFields, bool) {
	var f rawGroupFields
	aborted := false

	scanTopLevelJSONObject(rawObj, func(key, val []byte, isStr bool) bool {
		switch len(key) {
		case 2:
			if bytes.Equal(key, keyTSField) {
				f.tsRaw = val
			}
		case 3:
			if bytes.Equal(key, keyTTLField) {
				f.ttlRaw = val
			}
		case 4:
			if bytes.Equal(key, keyIDToField) && isStr {
				f.idTo = val
			}
		case 5:
			if bytes.Equal(key, keyMsgIDField) && isStr {
				f.msgIDRaw = val
			} else if bytes.Equal(key, keyDNameField) && isStr {
				f.dNameRaw = val
			}
		case 7:
			if bytes.Equal(key, keyUIDFromField) && isStr {
				f.uidFrom = val
			} else if bytes.Equal(key, keyContentField) {
				f.rawContent = val
				f.contentIsStr = isStr
			} else if bytes.Equal(key, keyMsgTypeField) && isStr {
				if bytes.Equal(val, chatUndoBytes) {
					aborted = true
					return false
				}
				f.msgTypeRaw = val
			}
		case 8:
			if bytes.Equal(key, keyCliMsgIDField) && isStr {
				f.cliMsgIDRaw = val
			}
		}
		return true
	})

	return f, !aborted
}

func buildMatchedOrderFromFields(f rawGroupFields, contentBytes []byte, uidNameCache map[string]string) MatchedOrder {
	uidStr := string(f.uidFrom)
	dName := decodeJSONStringValue(f.dNameRaw)
	if dName == "" && uidNameCache != nil {
		dName = uidNameCache[uidStr]
	}

	tsStr := string(f.tsRaw)
	serverTS, _ := strconv.ParseInt(tsStr, 10, 64)
	ttl, _ := strconv.Atoi(string(f.ttlRaw))

	return MatchedOrder{
		ThreadID: string(f.idTo),
		MsgID:    string(f.msgIDRaw),
		CliMsgID: string(f.cliMsgIDRaw),
		MsgType:  string(f.msgTypeRaw),
		UIDFrom:  uidStr,
		DName:    dName,
		TSRaw:    tsStr,
		ServerTS: serverTS,
		TTL:      ttl,
		Content:  string(contentBytes),
	}
}

func decodeJSONStringValue(raw []byte) string {
	if len(raw) == 0 {
		return ""
	}
	if bytes.IndexByte(raw, '\\') < 0 {
		return string(raw)
	}
	var buf [1024]byte
	return string(unescapeJSONStringStack(&buf, raw))
}

// scanTopLevelJSONObject duyệt các cặp key-value cấp 1 của 1 JSON object không cấp phát bộ nhớ.
func scanTopLevelJSONObject(obj []byte, fn func(key, val []byte, isStr bool) bool) {
	n := len(obj)
	i := 0
	for i < n && obj[i] != '{' {
		i++
	}
	if i >= n {
		return
	}
	i++ // qua '{'

	for i < n {
		for i < n && (obj[i] == ' ' || obj[i] == '\t' || obj[i] == '\r' || obj[i] == '\n' || obj[i] == ',') {
			i++
		}
		if i >= n || obj[i] == '}' {
			return
		}
		if obj[i] != '"' {
			return
		}
		i++
		keyStart := i
		keyEnd := findClosingQuoteSIMD(obj, keyStart)
		if keyEnd < 0 {
			return
		}
		key := obj[keyStart:keyEnd]
		i = keyEnd + 1

		for i < n && (obj[i] == ' ' || obj[i] == '\t' || obj[i] == '\r' || obj[i] == '\n') {
			i++
		}
		if i >= n || obj[i] != ':' {
			return
		}
		i++ // qua ':'
		for i < n && (obj[i] == ' ' || obj[i] == '\t' || obj[i] == '\r' || obj[i] == '\n') {
			i++
		}
		if i >= n {
			return
		}

		var val []byte
		isStr := false

		switch obj[i] {
		case '"':
			isStr = true
			i++
			valStart := i
			valEnd := findClosingQuoteSIMD(obj, valStart)
			if valEnd < 0 {
				return
			}
			val = obj[valStart:valEnd]
			i = valEnd + 1
		case '{', '[':
			openCh := obj[i]
			closeCh := byte('}')
			if openCh == '[' {
				closeCh = ']'
			}
			valStart := i
			depth := 1
			i++
			for i < n && depth > 0 {
				ch := obj[i]
				switch ch {
				case '"':
					end := findClosingQuoteSIMD(obj, i+1)
					if end < 0 {
						return
					}
					i = end + 1
				case openCh:
					depth++
					i++
				case closeCh:
					depth--
					i++
				default:
					i++
				}
			}
			val = obj[valStart:i]
		default:
			valStart := i
			for i < n && obj[i] != ',' && obj[i] != '}' && obj[i] != ' ' && obj[i] != '\t' && obj[i] != '\r' && obj[i] != '\n' {
				i++
			}
			val = obj[valStart:i]
		}

		if !fn(key, val, isStr) {
			return
		}
	}
}

func unescapeJSONStringStack(dst *[1024]byte, raw []byte) []byte {
	out := 0
	n := len(raw)
	for i := 0; i < n && out < len(dst); {
		b := raw[i]
		if b != '\\' {
			dst[out] = b
			out++
			i++
			continue
		}
		if i+1 >= n {
			break
		}
		esc := raw[i+1]
		switch esc {
		case '"', '\\', '/':
			dst[out] = esc
			out++
			i += 2
		case 'n':
			dst[out] = '\n'
			out++
			i += 2
		case 'r':
			dst[out] = '\r'
			out++
			i += 2
		case 't':
			dst[out] = '\t'
			out++
			i += 2
		case 'b':
			dst[out] = '\b'
			out++
			i += 2
		case 'f':
			dst[out] = '\f'
			out++
			i += 2
		case 'u':
			if i+6 <= n {
				if r1, ok := parseHex4(raw[i+2 : i+6]); ok {
					i += 6
					// Surrogate pair (\uD800..\uDBFF followed by \uDC00..\uDFFF)
					if r1 >= 0xD800 && r1 <= 0xDBFF && i+6 <= n && raw[i] == '\\' && raw[i+1] == 'u' {
						if r2, ok2 := parseHex4(raw[i+2 : i+6]); ok2 && r2 >= 0xDC00 && r2 <= 0xDFFF {
							combined := 0x10000 + ((r1 - 0xD800) << 10) + (r2 - 0xDC00)
							i += 6
							if out+utf8.RuneLen(combined) <= len(dst) {
								out += utf8.EncodeRune(dst[out:], combined)
							}
							continue
						}
					}
					if out+utf8.RuneLen(r1) <= len(dst) {
						out += utf8.EncodeRune(dst[out:], r1)
					}
					continue
				}
			}
			dst[out] = 'u'
			out++
			i += 2
		default:
			dst[out] = esc
			out++
			i += 2
		}
	}
	return dst[:out]
}

func parseHex4(b []byte) (rune, bool) {
	if len(b) < 4 {
		return 0, false
	}
	var val rune
	for i := 0; i < 4; i++ {
		c := b[i]
		var d rune
		switch {
		case c >= '0' && c <= '9':
			d = rune(c - '0')
		case c >= 'a' && c <= 'f':
			d = rune(c - 'a' + 10)
		case c >= 'A' && c <= 'F':
			d = rune(c - 'A' + 10)
		default:
			return 0, false
		}
		val = (val << 4) | d
	}
	return val, true
}
