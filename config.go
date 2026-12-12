package main

import (
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"strings"
	"time"
)

type RunMode int

const (
	ModeDryRun RunMode = iota // Chỉ nghe & log, tuyệt đối không gửi thật
	ModeLive                  // Chạy thật có kiểm soát
)

func (m RunMode) String() string {
	if m == ModeLive {
		return "live"
	}
	return "dry_run"
}

const (
	DefaultChannelBuffer           = 256
	DefaultTelemetryBuffer         = 1024
	DefaultCacheTTL                = 3 * time.Minute
	DefaultRequestTimeout          = 3 * time.Second
	MinOrderTextLength             = 12
	DefaultMinOrderChars           = 8
	DefaultMinSendIntervalMS       = 500
	DefaultBurstCount              = 6
	DefaultRawTLSPoolSize          = 12
	MinPoolToBurstMultiplier       = 2
	DefaultBurstWorkerCount        = 16
	DefaultPoolConnMaxAge          = 30 * time.Second
	DefaultPoolRotateTick          = 3 * time.Second
	DefaultDrainReadTimeout        = 4 * time.Second
	MaxWriteRetries                = 2
	DefaultWorkerConcurrency       = 1
	DefaultWorkerKeepAliveSec      = 25
	DefaultCircuitBreakerThreshold = 3
	DefaultJanitorInterval         = 30 * time.Second
	InitialBackoff                 = 2 * time.Second
	MaxBackoff                     = 60 * time.Second
)

type CookieItem struct {
	Name   string `json:"name"`
	Value  string `json:"value"`
	Domain string `json:"domain"`
	Path   string `json:"path"`
}

func (c CookieItem) ToHTTPCookie() *http.Cookie {
	return &http.Cookie{
		Name:   c.Name,
		Value:  c.Value,
		Domain: c.Domain,
		Path:   c.Path,
	}
}

type AccountConfig struct {
	ID        string       `json:"id"`
	UID       string       `json:"uid"`
	IMEI      string       `json:"imei"`
	UserAgent string       `json:"user_agent"`
	Cookies   []CookieItem `json:"cookies"`
}

type NotifierConfig struct {
	TelegramBotToken string `json:"telegram_bot_token"`
	TelegramChatID   string `json:"telegram_chat_id"`
	WebWebhookURL    string `json:"web_webhook_url"`
}

type AppConfig struct {
	AdapterMode             string          `json:"adapter_mode"` // "mock" hoặc "zcago"
	RunModeStr              string          `json:"run_mode"`     // "dryrun" hoặc "live"
	Mode                    RunMode         `json:"-"`
	ControlListenAddr       string          `json:"control_listen_addr"`
	ControlAPIToken         string          `json:"control_api_token"`
	TargetThreadID          string          `json:"target_thread_id"`
	MaxOrdersPerHour        int             `json:"max_orders_per_hour"`
	MinSendIntervalMS       int             `json:"min_send_interval_ms"`
	BurstCount              int             `json:"burst_count"`
	RawTLSPoolSize          int             `json:"raw_tls_pool_size"`
	PoolConnMaxAgeSec       int             `json:"pool_conn_max_age_sec"`
	WorkerConcurrency       int             `json:"worker_concurrency"`
	WorkerKeepAliveSec      int             `json:"worker_keep_alive_sec"`
	CircuitBreakerThreshold int             `json:"circuit_breaker_threshold"`
	ReplyPrefix             string          `json:"reply_prefix"`
	ReplySuffix             string          `json:"reply_suffix"`
	MinOrderChars           int             `json:"min_order_chars"`
	AllowRepostSameSender   bool            `json:"allow_repost_same_sender"`
	Keywords                []string        `json:"keywords"`
	VehicleKeywords         []string        `json:"vehicle_keywords"`
	TripKeywords            []string        `json:"trip_keywords"`
	ExcludeKeywords         []string        `json:"exclude_keywords"`
	BlockedSenderUIDs       []string        `json:"blocked_sender_uids"`
	WatchReplyNames         []string        `json:"watch_reply_names"`
	Worker                  AccountConfig   `json:"worker"`
	Scouts                  []AccountConfig `json:"scouts"`
	Notifier                NotifierConfig  `json:"notifier"`
}

func LoadConfig(path string) (AppConfig, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return AppConfig{}, fmt.Errorf("không đọc được file cấu hình %s: %w", path, err)
	}

	var cfg AppConfig
	if err := json.Unmarshal(data, &cfg); err != nil {
		return AppConfig{}, fmt.Errorf("lỗi parse JSON cấu hình: %w", err)
	}

	if strings.EqualFold(cfg.RunModeStr, "live") {
		cfg.Mode = ModeLive
	} else {
		cfg.Mode = ModeDryRun
	}

	if cfg.ControlListenAddr == "" {
		cfg.ControlListenAddr = "127.0.0.1:8081"
	}
	if cfg.AdapterMode == "" {
		cfg.AdapterMode = "mock"
	}
	if cfg.MinOrderChars <= 0 {
		cfg.MinOrderChars = DefaultMinOrderChars
	}
	if cfg.MinSendIntervalMS < 0 {
		cfg.MinSendIntervalMS = 0
	} else if cfg.MinSendIntervalMS == 0 {
		cfg.MinSendIntervalMS = DefaultMinSendIntervalMS
	}
	if cfg.BurstCount <= 0 {
		cfg.BurstCount = DefaultBurstCount
	}
	if cfg.RawTLSPoolSize <= 0 {
		cfg.RawTLSPoolSize = DefaultRawTLSPoolSize
	}
	if minPool := cfg.BurstCount * MinPoolToBurstMultiplier; cfg.RawTLSPoolSize < minPool {
		cfg.RawTLSPoolSize = minPool
	}
	if cfg.PoolConnMaxAgeSec <= 0 {
		cfg.PoolConnMaxAgeSec = int(DefaultPoolConnMaxAge / time.Second)
	}
	if cfg.WorkerConcurrency <= 0 {
		cfg.WorkerConcurrency = DefaultWorkerConcurrency
	}
	if cfg.WorkerKeepAliveSec <= 0 {
		cfg.WorkerKeepAliveSec = DefaultWorkerKeepAliveSec
	}
	if cfg.CircuitBreakerThreshold <= 0 {
		cfg.CircuitBreakerThreshold = DefaultCircuitBreakerThreshold
	}
	if strings.TrimSpace(cfg.ReplySuffix) == "" {
		cfg.ReplySuffix = "OK"
	}
	if cfg.WatchReplyNames == nil {
		cfg.WatchReplyNames = []string{"Hoàng Phong Car", "Minh Phạm", "Nguyễn Lợi"}
	}

	return cfg, nil
}
