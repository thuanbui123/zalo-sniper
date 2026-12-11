package main

import (
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode"
	"unicode/utf8"

	"golang.org/x/text/unicode/norm"
)

// singleTokenAcceptances là các từ đứng đầu câu thể hiện nhà xe đang nhận/chốt/hủy đơn.
var singleTokenAcceptances = map[string]struct{}{
	"ok":    {},
	"oke":   {},
	"okie":  {},
	"okay":  {},
	"okela": {},
	"okê":   {},
	"nhận":  {},
	"nhan":  {},
	"chốt":  {},
	"chot":  {},
	"lấy":   {},
	"lay":   {},
	"done":  {},
	"xong":  {},
	"full":  {},
	"hủy":   {},
	"huy":   {},
}

var phraseAcceptancePrefixes = []string{
	"e nhận", "em nhận", "e nhan", "em nhan",
	"e xin", "em xin", "xin đơn", "xin don", "xin nhận", "xin nhan", "xin ạ", "xin nhé", "xin nhe",
	"e lấy", "em lấy", "e lay", "em lay",
	"e chốt", "em chốt", "e chot", "em chot",
	"e chạy", "em chạy", "e chay", "em chay",
	"đã nhận", "da nhan", "đã chốt", "da chot", "đã lấy", "da lay",
}

type compiledKeyword struct {
	text              string
	needAlphaBoundary bool
}

type filterSnapshot struct {
	targetThreadID        string
	workerUID             string
	minOrderChars         int
	allowRepostSameSender bool
	vehicleKeywords       []compiledKeyword
	tripKeywords          []compiledKeyword
	excludeKeywords       []compiledKeyword
	blockedSenderUIDs     map[string]struct{}
}

type seenContentEntry struct {
	senderUID string
	expiresAt time.Time
}

type OrderFilter struct {
	snap         atomic.Pointer[filterSnapshot]
	seenContents sync.Map // key: fingerprint -> value: *seenContentEntry
}

func NewOrderFilter(cfg AppConfig) *OrderFilter {
	f := &OrderFilter{}
	f.Reload(cfg)
	return f
}

// Reload cập nhật cấu hình lọc nóng trên RAM (lock-free cho luồng Match).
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
		targetThreadID:        cfg.TargetThreadID,
		workerUID:             cfg.Worker.UID,
		minOrderChars:         minChars,
		allowRepostSameSender: cfg.AllowRepostSameSender,
		vehicleKeywords:       compileKeywords(cfg.VehicleKeywords),
		tripKeywords:          compileKeywords(cfg.TripKeywords),
		excludeKeywords:       compileKeywords(cfg.ExcludeKeywords),
		blockedSenderUIDs:     blocked,
	}
	f.snap.Store(snap)
}

func compileKeywords(items []string) []compiledKeyword {
	out := make([]compiledKeyword, 0, len(items))
	for _, raw := range items {
		normed := strings.ToLower(norm.NFC.String(strings.TrimSpace(raw)))
		if normed == "" {
			continue
		}
		out = append(out, compiledKeyword{
			text:              normed,
			needAlphaBoundary: isShortPureAlpha(normed),
		})
	}
	return out
}

func isShortPureAlpha(s string) bool {
	runeCount := 0
	for _, r := range s {
		if !unicode.IsLetter(r) {
			return false
		}
		runeCount++
	}
	return runeCount > 0 && runeCount <= 3
}

// QuickReject lọc siêu nhanh O(1) các tin chắc chắn không hợp lệ trước khi dedup MsgID.
func (f *OrderFilter) QuickReject(msg DecodedMessage) bool {
	s := f.snap.Load()
	return quickRejectWithSnap(s, msg)
}

func quickRejectWithSnap(s *filterSnapshot, msg DecodedMessage) bool {
	if s == nil {
		return true
	}
	if msg.ThreadID != s.targetThreadID {
		return true
	}
	if msg.HasQuote || (s.workerUID != "" && msg.SenderUID == s.workerUID) {
		return true
	}
	if _, blocked := s.blockedSenderUIDs[msg.SenderUID]; blocked {
		return true
	}
	if utf8.RuneCountInString(strings.TrimSpace(msg.Content)) < s.minOrderChars {
		return true
	}
	return false
}

func (f *OrderFilter) Match(msg DecodedMessage) bool {
	s := f.snap.Load()
	if quickRejectWithSnap(s, msg) {
		return false
	}

	// Chuẩn hóa Unicode NFC + chữ thường một lần duy nhất
	normalized := strings.ToLower(norm.NFC.String(strings.TrimSpace(msg.Content)))

	if isCompetitorAcceptance(normalized) {
		return false
	}

	if containsAnyCompiled(normalized, s.excludeKeywords) {
		return false
	}

	if !containsAnyCompiled(normalized, s.vehicleKeywords) || !containsAnyCompiled(normalized, s.tripKeywords) {
		return false
	}

	fingerprint := buildContentFingerprint(normalized)
	if fingerprint == "" {
		return false
	}

	return f.checkAndStoreContent(fingerprint, msg.SenderUID, s.allowRepostSameSender)
}

func (f *OrderFilter) checkAndStoreContent(fingerprint, senderUID string, allowRepostSameSender bool) bool {
	now := time.Now()
	newEntry := &seenContentEntry{
		senderUID: senderUID,
		expiresAt: now.Add(DefaultCacheTTL),
	}

	val, loaded := f.seenContents.LoadOrStore(fingerprint, newEntry)
	if !loaded {
		return true
	}

	existing := val.(*seenContentEntry)
	if !now.Before(existing.expiresAt) {
		// Entry cũ đã hết hạn, cố gắng thay thế atomic
		if f.seenContents.CompareAndSwap(fingerprint, val, newEntry) {
			return true
		}
		// Goroutine khác vừa cập nhật xong ngay trước đó
		val, ok := f.seenContents.Load(fingerprint)
		if !ok {
			return true
		}
		existing = val.(*seenContentEntry)
	}

	if !allowRepostSameSender {
		return false
	}
	return existing.senderUID == senderUID
}

// Cleanup xóa các fingerprint đã hết TTL (được gọi định kỳ bởi janitor của engine).
func (f *OrderFilter) Cleanup(now time.Time) {
	f.seenContents.Range(func(key, value any) bool {
		entry := value.(*seenContentEntry)
		if !now.Before(entry.expiresAt) {
			f.seenContents.CompareAndDelete(key, value)
		}
		return true
	})
}

func isCompetitorAcceptance(normalized string) bool {
	// Bỏ emoji/ký tự đặc biệt ở đầu tin nhắn (VD: "✅ Ok Cần xe...", "👍ok...")
	trimmed := strings.TrimLeftFunc(normalized, func(r rune) bool {
		return !unicode.IsLetter(r) && !unicode.IsDigit(r)
	})
	if trimmed == "" {
		return false
	}

	for _, phrase := range phraseAcceptancePrefixes {
		if hasPhrasePrefix(trimmed, phrase) {
			return true
		}
	}

	// Lấy token chữ/số đầu tiên
	end := len(trimmed)
	for i, r := range trimmed {
		if !unicode.IsLetter(r) && !unicode.IsDigit(r) {
			end = i
			break
		}
	}
	firstToken := trimmed[:end]
	if _, ok := singleTokenAcceptances[firstToken]; ok {
		return true
	}
	// Chặn các biến thể dạng "ok1", "ok2", "ok+"...
	if strings.HasPrefix(firstToken, "ok") && len(firstToken) > 2 {
		rest := firstToken[2:]
		allDigits := true
		for _, r := range rest {
			if !unicode.IsDigit(r) {
				allDigits = false
				break
			}
		}
		if allDigits {
			return true
		}
	}
	return false
}

func hasPhrasePrefix(text, phrase string) bool {
	if !strings.HasPrefix(text, phrase) {
		return false
	}
	if len(text) == len(phrase) {
		return true
	}
	nextRune, _ := utf8.DecodeRuneInString(text[len(phrase):])
	return !unicode.IsLetter(nextRune) && !unicode.IsDigit(nextRune)
}

func containsAnyCompiled(text string, keywords []compiledKeyword) bool {
	for _, kw := range keywords {
		if !kw.needAlphaBoundary {
			if strings.Contains(text, kw.text) {
				return true
			}
			continue
		}
		if containsWithAlphaBoundary(text, kw.text) {
			return true
		}
	}
	return false
}

func containsWithAlphaBoundary(text, kw string) bool {
	offset := 0
	for {
		idx := strings.Index(text[offset:], kw)
		if idx < 0 {
			return false
		}
		start := offset + idx
		end := start + len(kw)

		leftOK := true
		if start > 0 {
			prevRune, _ := utf8.DecodeLastRuneInString(text[:start])
			leftOK = !unicode.IsLetter(prevRune)
		}
		rightOK := true
		if end < len(text) {
			nextRune, _ := utf8.DecodeRuneInString(text[end:])
			rightOK = !unicode.IsLetter(nextRune)
		}
		if leftOK && rightOK {
			return true
		}
		offset = start + 1
	}
}

func buildContentFingerprint(normalized string) string {
	var b strings.Builder
	b.Grow(len(normalized))
	lastSpace := true
	for _, r := range normalized {
		if unicode.IsLetter(r) || unicode.IsDigit(r) {
			b.WriteRune(r)
			lastSpace = false
		} else if !lastSpace {
			b.WriteByte(' ')
			lastSpace = true
		}
	}
	return strings.TrimSpace(b.String())
}
