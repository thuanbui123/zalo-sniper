# Zalo Sniper (Bản chạy thật với `zcago`)

## 1. Cài thư viện và chạy test ngay (Chế độ giả lập)
```bash
cd zalo-sniper
make deps
make test
make run
```

## 2. Chuyển sang chạy thật với Zalo (Chỉ sửa đúng file `config.json`)
1. Dùng extension **ZaloDataExtractor** trên Zalo Web để lấy `imei`, `user_agent` và mảng `cookies` của nick Worker và nick Scout (dùng nick riêng cho Worker và từng Scout).
2. Mở file `config.json` và sửa:
   - `"adapter_mode": "zcago"`
   - `"run_mode": "dryrun"` *(luôn chạy dryrun trước để đối chiếu bộ lọc trên nhóm thật)*
   - `"target_thread_id"`: ID nhóm đội xe.
   - Điền `worker`, `scouts`, `vehicle_keywords`, `trip_keywords`, `exclude_keywords`, và `telegram_bot_token` (nếu muốn nhận thông báo).
3. Chạy `make build && ./zalo-sniper -config config.json`.

## 3. Điều khiển nóng (không cần restart)
```bash
curl http://127.0.0.1:8081/api/status            # Xem trạng thái & thống kê Scout
curl -X POST http://127.0.0.1:8081/api/reload    # Nạp lại từ khóa, prefix & giới hạn từ config.json
curl -X POST http://127.0.0.1:8081/api/mode/live # Bật chế độ bắn thật
curl -X POST http://127.0.0.1:8081/api/mode/dryrun # Quay về chế độ chỉ nghe
curl -X POST http://127.0.0.1:8081/api/kill      # Tắt khẩn cấp
```
*(Nếu đặt `control_api_token` trong `config.json`, truyền thêm header `-H "X-API-Key: <token>"`.)*

## 4. Triển khai chạy 24/7 trên VPS Ubuntu (VNG Cloud)
```bash
sudo mkdir -p /opt/zalo-sniper
sudo cp zalo-sniper config.json /opt/zalo-sniper/
sudo cp zalo-sniper.service /etc/systemd/system/
sudo systemctl daemon-reload
sudo systemctl enable --now zalo-sniper
sudo journalctl -u zalo-sniper -f
```
