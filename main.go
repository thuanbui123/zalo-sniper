package main

import (
	"context"
	"flag"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"
)

func main() {
	configPath := flag.String("config", "config.json", "Đường dẫn tới file cấu hình JSON")
	flag.Parse()

	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()

	cfg, err := LoadConfig(*configPath)
	if err != nil {
		log.Fatalf("Lỗi cấu hình: %v", err)
	}

	if cfg.Worker.UID != "" {
		for _, s := range cfg.Scouts {
			if s.UID == cfg.Worker.UID {
				log.Printf("[WARN] Worker UID (%s) đang trùng Scout UID (%s) - hãy tách nick riêng khi chạy nhiều Scout!", cfg.Worker.UID, s.ID)
			}
		}
	}

	safety := NewSafetyGuardFromConfig(cfg)
	filter := NewOrderFilter(cfg)
	notifier := NewAsyncNotifier(cfg.Notifier)

	var adapter ZaloAdapter
	if cfg.AdapterMode == "zcago" {
		adapter = NewZcaGoAdapter()
	} else {
		adapter = NewMockAdapter(cfg.TargetThreadID)
	}

	engine := NewSniperEngine(cfg, adapter, filter, safety, notifier)
	StartControlAPI(ctx, cfg.ControlListenAddr, *configPath, cfg.ControlAPIToken, safety, filter, engine)

	if err := engine.Start(ctx); err != nil {
		log.Fatalf("Khởi động thất bại: %v", err)
	}

	listenerCount := len(cfg.Scouts)
	if listenerCount == 0 {
		listenerCount = 1
	}

	log.Printf("Hệ thống Low-Latency đã sẵn sàng | Adapter=%s | Mode=%s | Listeners=%d | Pool=%d | Burst=%dx",
		cfg.AdapterMode, cfg.Mode.String(), listenerCount, cfg.RawTLSPoolSize, cfg.BurstCount)
	notifier.SendTelegram("🚀 Zalo Sniper Low-Latency đã khởi động (Mode: " + cfg.Mode.String() + ")")

	<-ctx.Done()
	log.Println("Đang dừng hệ thống an toàn...")
	engine.WaitShutdown(3 * time.Second)
	notifier.Wait(2 * time.Second)
	log.Println("Hệ thống đã dừng.")
}
