package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"sync"
	"time"
)

// AsyncNotifier đẩy log/cảnh báo sang Telegram và Server Web quản lý mà không chặn luồng bắn tin.
type AsyncNotifier struct {
	cfg    NotifierConfig
	client *http.Client
	wg     sync.WaitGroup
}

func NewAsyncNotifier(cfg NotifierConfig) *AsyncNotifier {
	return &AsyncNotifier{
		cfg:    cfg,
		client: &http.Client{Timeout: 3 * time.Second},
	}
}

func (n *AsyncNotifier) SendTelegram(text string) {
	if n.cfg.TelegramBotToken == "" || n.cfg.TelegramChatID == "" {
		return
	}
	n.wg.Add(1)
	go func() {
		defer n.wg.Done()
		url := fmt.Sprintf("https://api.telegram.org/bot%s/sendMessage", n.cfg.TelegramBotToken)
		payload, _ := json.Marshal(map[string]string{
			"chat_id": n.cfg.TelegramChatID,
			"text":    text,
		})
		resp, err := n.client.Post(url, "application/json", bytes.NewReader(payload))
		if err == nil {
			resp.Body.Close()
		}
	}()
}

func (n *AsyncNotifier) PushWebhook(event map[string]any) {
	if n.cfg.WebWebhookURL == "" {
		return
	}
	n.wg.Add(1)
	go func() {
		defer n.wg.Done()
		payload, _ := json.Marshal(event)
		resp, err := n.client.Post(n.cfg.WebWebhookURL, "application/json", bytes.NewReader(payload))
		if err == nil {
			resp.Body.Close()
		}
	}()
}

// Wait chờ các thông báo đang gửi hoàn tất tối đa timeout.
func (n *AsyncNotifier) Wait(timeout time.Duration) {
	done := make(chan struct{})
	go func() {
		n.wg.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(timeout):
	}
}
