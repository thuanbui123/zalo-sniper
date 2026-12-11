package main

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"log"
	"net/http"
	"strings"
	"sync"
	"time"
)

func StartControlAPI(
	ctx context.Context,
	addr string,
	configPath string,
	apiToken string,
	safety *SafetyGuard,
	filter *OrderFilter,
	engine *SniperEngine,
) {
	var tokenMu sync.RWMutex
	currentToken := strings.TrimSpace(apiToken)

	requireAuth := func(next http.HandlerFunc) http.HandlerFunc {
		return func(w http.ResponseWriter, r *http.Request) {
			tokenMu.RLock()
			tok := currentToken
			tokenMu.RUnlock()

			if tok != "" {
				provided := r.Header.Get("X-API-Key")
				if provided == "" {
					auth := r.Header.Get("Authorization")
					if strings.HasPrefix(auth, "Bearer ") {
						provided = strings.TrimSpace(strings.TrimPrefix(auth, "Bearer "))
					}
				}
				if subtle.ConstantTimeCompare([]byte(provided), []byte(tok)) != 1 {
					w.WriteHeader(http.StatusUnauthorized)
					writeJSON(w, map[string]any{"error": "unauthorized"})
					return
				}
			}
			next(w, r)
		}
	}

	requireMethod := func(method string, next http.HandlerFunc) http.HandlerFunc {
		return requireAuth(func(w http.ResponseWriter, r *http.Request) {
			if r.Method != method {
				w.WriteHeader(http.StatusMethodNotAllowed)
				writeJSON(w, map[string]any{"error": "method not allowed, require " + method})
				return
			}
			next(w, r)
		})
	}

	mux := http.NewServeMux()

	mux.HandleFunc("/api/kill", requireMethod(http.MethodPost, func(w http.ResponseWriter, r *http.Request) {
		safety.Kill()
		writeJSON(w, map[string]any{"status": "killed"})
	}))

	mux.HandleFunc("/api/resume", requireMethod(http.MethodPost, func(w http.ResponseWriter, r *http.Request) {
		safety.Resume()
		writeJSON(w, map[string]any{"status": "running"})
	}))

	mux.HandleFunc("/api/mode/dryrun", requireMethod(http.MethodPost, func(w http.ResponseWriter, r *http.Request) {
		safety.SetMode(ModeDryRun)
		writeJSON(w, map[string]any{"mode": "dry_run"})
	}))

	mux.HandleFunc("/api/mode/live", requireMethod(http.MethodPost, func(w http.ResponseWriter, r *http.Request) {
		safety.SetMode(ModeLive)
		writeJSON(w, map[string]any{"mode": "live"})
	}))

	mux.HandleFunc("/api/reload", requireMethod(http.MethodPost, func(w http.ResponseWriter, r *http.Request) {
		newCfg, err := LoadConfig(configPath)
		if err != nil {
			w.WriteHeader(http.StatusInternalServerError)
			writeJSON(w, map[string]any{"error": err.Error()})
			return
		}
		filter.Reload(newCfg)
		safety.Reload(newCfg)
		engine.ReloadConfig(newCfg)

		tokenMu.Lock()
		currentToken = strings.TrimSpace(newCfg.ControlAPIToken)
		tokenMu.Unlock()

		writeJSON(w, map[string]any{"status": "reloaded_all_runtime_configs"})
	}))

	mux.HandleFunc("/api/status", requireMethod(http.MethodGet, func(w http.ResponseWriter, r *http.Request) {
		hourlyCount, failures := safety.Stats()
		writeJSON(w, map[string]any{
			"killed":               safety.IsKilled(),
			"mode":                 safety.GetMode().String(),
			"hourly_sent":          hourlyCount,
			"consecutive_failures": failures,
			"scout_wins":           engine.ScoutStats(),
		})
	}))

	srv := &http.Server{
		Addr:              addr,
		Handler:           mux,
		ReadHeaderTimeout: 3 * time.Second,
		ReadTimeout:       5 * time.Second,
		WriteTimeout:      5 * time.Second,
	}

	go func() {
		log.Printf("[ControlAPI] Đang lắng nghe tại http://%s", addr)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Printf("[ControlAPI] Lỗi: %v", err)
		}
	}()

	go func() {
		<-ctx.Done()
		shutCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutCtx)
	}()
}

func writeJSON(w http.ResponseWriter, data any) {
	w.Header().Set("Content-Type", "application/json")
	if err := json.NewEncoder(w).Encode(data); err != nil {
		log.Printf("[ControlAPI] Lỗi encode JSON: %v", err)
	}
}
